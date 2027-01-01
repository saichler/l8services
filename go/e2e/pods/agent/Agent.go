// Package agent runs the Layer 8 endpoints of a test pod (a vnet, or a vnic)
// and serves an HTTP API, so tests outside the cluster can drive them.
package agent

import (
	"errors"
	"os"
	"sync"
	"time"

	"github.com/saichler/l8bus/go/overlay/protocol"
	"github.com/saichler/l8bus/go/overlay/vnet"
	"github.com/saichler/l8bus/go/overlay/vnic"
	"github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
	"github.com/saichler/l8utils/go/utils/shared"
)

const (
	serviceGroup = "Tests"
	connectLimit = 60 * time.Second
)

// Counter is the part of the l8test service handlers that the tests read.
type Counter interface {
	PostN() int
	PutN() int
	PatchN() int
	GetN() int
	DeleteN() int
	FailedN() int
	Reset()
}

// endpoint is one vnic, or the internal vnic of a vnet.
type endpoint struct {
	nic      ifs.IVNic
	vnet     *vnet.VNet // nil for a vnic
	handlers map[string]Counter
	spec     VnicSpec
}

// VnicSpec describes a vnic to create.
type VnicSpec struct {
	Name       string `json:"name"`
	Uuid       string `json:"uuid,omitempty"`
	VnetPort   uint32 `json:"vnetPort,omitempty"`
	RemoteVnet string `json:"remoteVnet,omitempty"`
	Replica    string `json:"replica,omitempty"`
	// Services activates the l8test services, as on a service node
	Services bool `json:"services,omitempty"`
}

// Agent holds the endpoints of this process.
type Agent struct {
	mtx       sync.RWMutex
	endpoints map[string]*endpoint
	vnetPort  uint32
	// Host names the pod's node, to make aliases unique in the cluster
	host string
}

// New prepares an agent of a pod connected to the vnets on vnetPort.
func New(vnetPort uint32) *Agent {
	ifs.SetNetworkMode(ifs.NETWORK_K8s)
	// Vnets find each other through DNS: a broadcast would also reach the vnets
	// of other KIND clusters on the same docker network.
	protocol.Discovery_Enabled = false
	protocol.MessageLog = true
	host := os.Getenv("NODE_NAME")
	if host == "" {
		host, _ = os.Hostname()
	}
	return &Agent{endpoints: make(map[string]*endpoint), vnetPort: vnetPort, host: host}
}

func (this *Agent) resources(name string, port uint32) ifs.IResources {
	res := shared.ResourcesOf(this.host+"-"+name, port, 0)
	res.Logger().SetLogLevel(ifs.Info_Level)
	res.Introspector().Decorators().AddPrimaryKeyDecorator(&testtypes.TestProto{}, "MyString")
	res.Registry().Register(&testtypes.TestProtoList{})
	return res
}

// StartVnet starts a vnet and registers its internal vnic under name.
func (this *Agent) StartVnet(name string, port uint32, secondary bool, discoveryDns string) error {
	this.mtx.Lock()
	defer this.mtx.Unlock()
	if _, ok := this.endpoints[name]; ok {
		return errors.New(name + " already exists")
	}
	res := this.resources(name, port)
	res.SysConfig().DiscoveryDnsName = discoveryDns
	net := vnet.NewVNet(res, secondary)
	if err := net.Start(); err != nil {
		return err
	}
	this.endpoints[name] = &endpoint{nic: net.VnetVnic(), vnet: net, handlers: make(map[string]Counter)}
	return nil
}

// StartVnic creates a vnic, connects it and registers it under its name.
func (this *Agent) StartVnic(spec VnicSpec) error {
	if this.get(spec.Name) != nil {
		return errors.New(spec.Name + " already exists")
	}
	port := spec.VnetPort
	if port == 0 {
		port = this.vnetPort
	}
	res := this.resources(spec.Name, port)
	res.SysConfig().LocalUuid = spec.Uuid
	res.SysConfig().RemoteVnet = spec.RemoteVnet
	res.SysConfig().Replica = spec.Replica
	if spec.Services {
		res.Registry().Register(&testtypes.TestProto{})
	}

	nic := vnic.NewVirtualNetworkInterface(res, nil)
	nic.Resources().SysConfig().KeepAliveIntervalSeconds = 30
	connected := make(chan struct{})
	go func() {
		nic.Start()
		nic.WaitForConnection()
		close(connected)
	}()
	select {
	case <-connected:
	case <-time.After(connectLimit):
		nic.Shutdown()
		return errors.New(spec.Name + " did not connect to its vnet")
	}

	ep := &endpoint{nic: nic, handlers: make(map[string]Counter), spec: spec}
	if spec.Services {
		for _, handler := range []struct {
			sample ifs.IServiceHandler
			area   byte
		}{
			{&t_service.TestServiceHandler{}, 0},
			{&t_service.TestServiceTransactionHandler{}, 1},
			{&t_service.TestServiceReplicationHandler{}, 2},
			{&t_service.TestServiceRouterHandler{}, t_service.ServiceRouterArea},
		} {
			sla := ifs.NewServiceLevelAgreement(handler.sample, t_service.ServiceName, handler.area, true, nil)
			sla.SetServiceGroup(serviceGroup)
			if err := ep.activate(sla, res.SysConfig().LocalAlias); err != nil {
				nic.Shutdown()
				return err
			}
		}
	}

	this.mtx.Lock()
	defer this.mtx.Unlock()
	this.endpoints[spec.Name] = ep
	return nil
}

func (this *endpoint) activate(sla *ifs.ServiceLevelAgreement, alias string) error {
	sla.SetArgs(alias)
	h, err := this.nic.Resources().Services().Activate(sla, this.nic)
	if err != nil {
		return err
	}
	if counter, ok := h.(Counter); ok {
		this.handlers[handlerKey(sla.ServiceName(), sla.ServiceArea())] = counter
	}
	return nil
}

func (this *Agent) get(name string) *endpoint {
	this.mtx.RLock()
	defer this.mtx.RUnlock()
	return this.endpoints[name]
}

// remove shuts an extra endpoint down and forgets it.
func (this *Agent) remove(name string) {
	this.mtx.Lock()
	ep := this.endpoints[name]
	delete(this.endpoints, name)
	this.mtx.Unlock()
	if ep == nil {
		return
	}
	if ep.vnet != nil {
		ep.vnet.Shutdown()
	} else {
		ep.nic.Shutdown()
	}
}

// renew replaces a vnic with a new one of the same spec.
func (this *Agent) renew(name string) error {
	ep := this.get(name)
	if ep == nil || ep.vnet != nil {
		return errors.New("no vnic " + name)
	}
	this.remove(name)
	return this.StartVnic(ep.spec)
}
