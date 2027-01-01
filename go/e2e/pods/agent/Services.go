package agent

// The services and settings of single tests.

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/saichler/l8services/go/services/base"
	"github.com/saichler/l8services/go/services/manager"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
	"github.com/saichler/l8types/go/types/l8reflect"
)

// mapRHandler is a map-reduce service that answers a GET with the uuid of its
// node, and remembers who sent each GET.
type mapRHandler struct {
	t_service.TestServiceHandler
	mtx     sync.Mutex
	sources []string
}

func (this *mapRHandler) WebService() ifs.IWebService { return nil }

func (this *mapRHandler) PostMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Post(pb, nic)
}

func (this *mapRHandler) PutMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Put(pb, nic)
}

func (this *mapRHandler) PatchMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Patch(pb, nic)
}

func (this *mapRHandler) DeleteMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Delete(pb, nic)
}

func (this *mapRHandler) GetMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	this.mtx.Lock()
	this.sources = append(this.sources, msg.Source())
	this.mtx.Unlock()
	return object.New(nil, &testtypes.TestProto{MyString: nic.Resources().SysConfig().LocalUuid})
}

// noLeaderHandler is a service router that never has a leader, because it has no
// service group and its nodes cannot vote.
type noLeaderHandler struct {
	t_service.TestServiceRouterHandler
}

func (this *noLeaderHandler) TransactionConfig() ifs.ITransactionConfig { return this }

func (this *noLeaderHandler) Voter() bool { return false }

type activateSpec struct {
	// Kind is base, mapr or noleader
	Kind    string `json:"kind"`
	Service string `json:"service"`
	Area    byte   `json:"area"`
	// Of a base service
	Item          string   `json:"item"`
	Keys          []string `json:"keys"`
	Unique        []string `json:"unique"`
	Voter         bool     `json:"voter"`
	Transactional bool     `json:"transactional"`
}

func items(name string) (any, any) {
	switch name {
	case "TestSecret":
		return &testtypes.TestSecret{}, nil
	case "TestDecorated":
		return &testtypes.TestDecorated{}, &testtypes.TestDecoratedList{}
	case "TestDecoratedSub":
		return &testtypes.TestDecoratedSub{}, nil
	}
	return &testtypes.TestProto{}, &testtypes.TestProtoList{}
}

func (this *endpoint) start(spec activateSpec) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	switch spec.Kind {
	case "base":
		sla := ifs.NewServiceLevelAgreement(&base.BaseService{}, spec.Service, spec.Area, true, nil)
		item, list := items(spec.Item)
		sla.SetServiceItem(item)
		if list != nil {
			sla.SetServiceItemList(list)
		}
		if len(spec.Keys) > 0 {
			sla.SetPrimaryKeys(spec.Keys...)
		}
		if len(spec.Unique) > 0 {
			sla.SetUniqueKeys(spec.Unique...)
		}
		sla.SetVoter(spec.Voter)
		sla.SetTransactional(spec.Transactional)
		_, err = base.Activate(sla, this.nic)
		return err
	case "mapr":
		sla := ifs.NewServiceLevelAgreement(&mapRHandler{}, spec.Service, spec.Area, true, nil)
		return this.activate(sla, spec.Service)
	case "noleader":
		sla := ifs.NewServiceLevelAgreement(&noLeaderHandler{}, spec.Service, spec.Area, true, nil)
		return this.activate(sla, this.nic.Resources().SysConfig().LocalAlias)
	}
	return errors.New("unknown kind " + spec.Kind)
}

// activate replies with the error of the activation, or an empty string.
func activate(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	spec := activateSpec{}
	if !body(w, r, &spec) {
		return
	}
	if err := ep.start(spec); err != nil {
		reply(w, err.Error())
		return
	}
	reply(w, "")
}

// sources replies with who sent the GETs of a map-reduce service, and forgets them.
func sources(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	h, err := ep.handler(r.URL.Query().Get("service"), areaOf(r))
	if err != nil {
		fail(w, http.StatusNotFound, err)
		return
	}
	handler := h.(*mapRHandler)
	handler.mtx.Lock()
	defer handler.mtx.Unlock()
	result := handler.sources
	handler.sources = nil
	reply(w, result)
}

// decorators describes the keys of a type.
func decorators(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	introspector := ep.nic.Resources().Introspector()
	node, ok := introspector.NodeByTypeName(r.URL.Query().Get("type"))
	if !ok {
		reply(w, map[string]any{"found": false})
		return
	}
	fields, err := introspector.Decorators().Fields(node, l8reflect.L8DecoratorType_Primary)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	_, unique := node.Decorators[int32(l8reflect.L8DecoratorType_Unique)]
	_, nonUnique := node.Decorators[int32(l8reflect.L8DecoratorType_NonUnique)]
	reply(w, map[string]any{"found": true, "primary": strings.Join(fields, ","),
		"unique": unique, "nonUnique": nonUnique})
}

func inspect(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	ep.nic.Resources().Introspector().Inspect(&testtypes.TestSecret{})
	reply(w, true)
}

func notifyOf(item any) ifs.IElements { return object.NewNotify(item) }

func participants(ep *endpoint) *manager.ServiceManager {
	return ep.nic.Resources().Services().(*manager.ServiceManager)
}

// userMessages puts the request's aaaId on the messages it builds.
type userMessages struct {
	ifs.ISecurityProvider
	aaaId string
}

func (this *userMessages) Message(aaaId string, vnic ifs.IVNic) (*ifs.Message, error) {
	msg, err := this.ISecurityProvider.Message(aaaId, vnic)
	if msg != nil {
		msg.SetAAAId(aaaId)
	}
	return msg, err
}

// login logs in through the security provider, as the web server does, and
// replies with the aaaId of the session.
func login(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	sp := ep.nic.Resources().Security()
	auth := sp.Authenticate("admin", "admin", ep.nic)
	if auth == nil || auth.Error != "" {
		fail(w, http.StatusInternalServerError, fmt.Errorf("login failed: %v", auth))
		return
	}
	aaaId, ok := sp.ValidateToken(auth.Token, ep.nic)
	if !ok {
		fail(w, http.StatusInternalServerError, errors.New("the session token did not validate"))
		return
	}
	// The shallow provider (no /var/loader.so) drops the aaaId from the
	// messages it builds; this wrapper keeps it, so the request is a user's.
	ep.nic.Resources().Set(&userMessages{ISecurityProvider: sp, aaaId: aaaId})
	reply(w, aaaId)
}

func logout(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	if wrapper, ok := ep.nic.Resources().Security().(*userMessages); ok {
		ep.nic.Resources().Set(wrapper.ISecurityProvider)
	}
	reply(w, true)
}

// connect connects the vnet of the endpoint to another one.
func connect(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	spec := struct {
		Host string `json:"host"`
		Port uint32 `json:"port"`
	}{}
	if !body(w, r, &spec) {
		return
	}
	if ep.vnet == nil {
		fail(w, http.StatusBadRequest, errors.New("not a vnet"))
		return
	}
	if err := ep.vnet.ConnectNetworks(spec.Host, spec.Port); err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	reply(w, true)
}
