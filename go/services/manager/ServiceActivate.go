// © 2025 Sharon Aicler (saichler@gmail.com)
//
// Layer 8 Ecosystem is licensed under the Apache License, Version 2.0.
// You may obtain a copy of the License at:
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"errors"
	"github.com/saichler/l8bus/go/overlay/health"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/saichler/l8services/go/services/replication"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/types/l8services"
	"github.com/saichler/l8types/go/types/l8system"
)

// Activate registers and initializes a service based on its SLA configuration.
// It validates the SLA, registers types, creates the handler instance, sets up
// decorators, publishes the service to the network, and triggers elections if needed.
func (this *ServiceManager) Activate(sla *ifs.ServiceLevelAgreement, vnic ifs.IVNic) (ifs.IServiceHandler, error) {
	var handler ifs.IServiceHandler
	var ok bool
	var err error

	if vnic == nil {
		return handler, errors.New("Vnic cannot be nil when activating")
	}
	vnic.Resources().Logger().Debug("[Activate]", vnic.Resources().SysConfig().LocalUuid, "-",
		sla.ServiceName(), " ", sla.ServiceArea(), " ", vnic.Resources().SysConfig().LocalAlias)

	if sla.ServiceHandlerInstance() == nil {
		return handler, errors.New("SLA does not contain a service instance")
	}

	if sla.ServiceName() == "" {
		return nil, errors.New("SLA Service name is empty")
	}

	if len(sla.ServiceName()) > 10 {
		panic("SLA Service name " + sla.ServiceName() + " must be less than 10 characters long")
		return handler, errors.New("SLA Service name " + sla.ServiceName() + " must be less than 10 characters long")
	}

	if sla.ServiceItemList() != nil {
		vnic.Resources().Registry().Register(sla.ServiceItemList())
	}

	if sla.ServiceItem() != nil {
		vnic.Resources().Registry().Register(sla.ServiceItem())
		addKeyDecorators(sla, vnic)
		if sla.AlwaysOverwrite() != nil {
			for _, alwaysOverwriteAttr := range sla.AlwaysOverwrite() {
				e := vnic.Resources().Introspector().Decorators().AddAlwayOverwriteDecorator(alwaysOverwriteAttr)
				if e != nil {
					panic(e)
				}
			}
		}
	}

	handler, ok = this.services.get(sla.ServiceName(), sla.ServiceArea())
	if ok {
		return handler, nil
	}

	h := vnic.Resources().Registry().NewOf(sla.ServiceHandlerInstance())
	handler = h.(ifs.IServiceHandler)

	err = handler.Activate(sla, vnic)
	if err != nil {
		panic(err)
	}

	this.services.put(sla, handler)
	modelName := ""
	if sla.ServiceItem() != nil {
		modelName = reflect.ValueOf(sla.ServiceItem()).Elem().Type().Name()
	}
	ifs.AddService(this.resources.SysConfig(), sla.ServiceName(), int32(sla.ServiceArea()), modelName)

	// Store group mapping before publishing so incoming ServiceRegister
	// messages from remote nodes can resolve the group immediately.
	if sla.ServiceGroup() != "" && sla.Stateful() && sla.ServiceGroup() != sla.ServiceName() {
		key := cacheKey(sla.ServiceName(), sla.ServiceArea())
		this.serviceToGroup.Store(key, sla.ServiceGroup())
		this.publishService(sla.ServiceGroup(), 0, false, vnic)
	}

	//Publish the serivce to all vnets. When its group already elected this node, the
	//leader message was sent without this service, so this message tells it instead.
	leader := this.IsLeader(sla.ServiceName(), sla.ServiceArea(), this.resources.SysConfig().LocalUuid)
	this.publishService(sla.ServiceName(), sla.ServiceArea(), leader, vnic)

	//Notify Health of service
	e := vnic.NotifyServiceAdded([]string{sla.ServiceName()}, sla.ServiceArea())
	if e != nil && err == nil {
		err = e
	}

	if handler.WebService() != nil {
		vnic.Resources().Logger().Debug("Sent Webservice multicast for ", sla.ServiceName(), " area ", sla.ServiceArea())
		vnic.Multicast(ifs.WebService, 0, ifs.POST, handler.WebService().Serialize())
	}

	e = this.registerForReplication(sla.ServiceName(), sla.ServiceArea(), handler, vnic)
	if e != nil && err == nil {
		err = e
	}

	if sla.Stateful() {
		this.triggerElections(sla.ServiceName(), sla.ServiceArea(), sla.ServiceGroup(), handler, vnic)
		go func() {
			time.Sleep(time.Second * 2)
			this.triggerElections(sla.ServiceName(), sla.ServiceArea(), sla.ServiceGroup(), handler, vnic)
		}()
	}
	return handler, err
}

// publishService announces a service to all virtual networks and updates
// the health status with the current service list.
func (this *ServiceManager) publishService(serviceName string, serviceArea byte, leader bool, vnic ifs.IVNic) {
	this.sendServiceAdd([]*l8system.L8ServiceKey{serviceKeyOf(serviceName, serviceArea)}, leader, vnic)

	curr := health.HealthOf(vnic.Resources().SysConfig().LocalUuid, this.resources)
	if curr != nil {
		ifs.MergeServices(curr, this.resources.SysConfig().Services)
		hs, _ := health.HealthService(vnic.Resources())
		hs.Patch(object.New(nil, curr), vnic)
	}
}

// sendLeader tells all the vnets that this node was elected as the leader of the
// service. For a service group, the one message has the group and all of its
// services on this node.
func (this *ServiceManager) sendLeader(serviceName string, serviceArea byte, vnic ifs.IVNic) {
	services := []*l8system.L8ServiceKey{serviceKeyOf(serviceName, serviceArea)}
	this.serviceToGroup.Range(func(key, value interface{}) bool {
		name, area := serviceNameArea(key.(string))
		group, groupArea := this.resolveGroup(name, area)
		if group == serviceName && groupArea == serviceArea {
			if _, ok := this.services.get(name, area); ok {
				services = append(services, serviceKeyOf(name, area))
			}
		}
		return true
	})
	this.sendServiceAdd(services, true, vnic)
}

func serviceKeyOf(serviceName string, serviceArea byte) *l8system.L8ServiceKey {
	return &l8system.L8ServiceKey{ServiceName: serviceName, ServiceArea: int32(serviceArea)}
}

// sendServiceAdd tells all the vnets that the services exist on this node, and
// whether this node is their elected leader.
func (this *ServiceManager) sendServiceAdd(services []*l8system.L8ServiceKey, leader bool, vnic ifs.IVNic) {
	serviceData := &l8system.L8ServiceData{}
	serviceData.Services = services
	serviceData.ServiceUuid = this.resources.SysConfig().LocalUuid
	if vnic.IsVnet() {
		serviceData.VnetUuid = this.resources.SysConfig().LocalUuid
	} else {
		serviceData.VnetUuid = this.resources.SysConfig().RemoteUuid
	}
	serviceData.Leader = leader
	data := &l8system.L8SystemMessage_ServiceData{ServiceData: serviceData}
	sysmsg := &l8system.L8SystemMessage{Action: l8system.L8SystemAction_Service_Add, Data: data}
	sysmsg.Publish = true
	vnic.Multicast(ifs.SysMsg, ifs.SysAreaPrimary, ifs.POST, sysmsg)
}

// registerForReplication sets up replication for services that have it enabled,
// creating the replication service if needed and initializing the replication index.
func (this *ServiceManager) registerForReplication(serviceName string, serviceArea byte, handler ifs.IServiceHandler, vnic ifs.IVNic) error {
	if handler.TransactionConfig() != nil && handler.TransactionConfig().Replication() {
		if handler.TransactionConfig().ReplicationCount() == 0 {
			return errors.New("Service Handler " + reflect.ValueOf(handler).Elem().Type().Name() + " has replication set to true with 0 replication count!")
		} else {
			repService := replication.Service(vnic.Resources())
			if repService == nil {
				sla := ifs.NewServiceLevelAgreement(&replication.ReplicationService{}, replication.ServiceName, replication.ServiceArea, true, nil)
				repService, _ = this.Activate(sla, vnic)
			}

			index := &l8services.L8ReplicationIndex{}
			index.ServiceName = serviceName
			index.ServiceArea = int32(serviceArea)
			index.Keys = make(map[string]*l8services.L8ReplicationKey)
			repService.Post(object.New(nil, index), vnic)
		}
	}
	return nil
}

// triggerElections initiates participant registration and leader election for a service.
// For Map-Reduce services, it registers as a participant; for transactional services,
// it also starts the election process.
// serviceName is used for multicast routing (VNet knows it), groupName is used for
// participant tracking and leader election.
func (this *ServiceManager) triggerElections(serviceName string, serviceArea byte, groupName string, handler ifs.IServiceHandler, vnic ifs.IVNic) {
	// Resolve the group area: use area 0 when a group mapping exists, otherwise keep the service area
	groupArea := serviceArea
	if groupName != serviceName {
		groupArea = 0
	}

	this.elections.Store(cacheKey(serviceName, serviceArea),
		&electionRecord{serviceName, serviceArea, groupName, handler, vnic})

	// Register as participant under the group name
	localUuid := this.resources.SysConfig().LocalUuid
	this.participantRegistry.RegisterParticipant(groupName, groupArea, localUuid)

	// Announce ourselves as a participant using the service name for VNet routing
	vnic.Multicast(serviceName, serviceArea, ifs.ServiceRegister, nil)

	// Discover existing participants using the service name for VNet routing
	vnic.Multicast(serviceName, serviceArea, ifs.ServiceQuery, nil)

	// Defer leader election via debouncer — by the time it fires,
	// all ServiceRegister multicasts will have propagated
	this.electionDebouncer.RequestElection(groupName, groupArea, vnic)
}

// TriggerElections announces all the services again, and re-triggers the
// elections of the stateful ones. Used after a vnet link or a reconnect.
func (this *ServiceManager) TriggerElections(vnic ifs.IVNic) {
	entries := map[string]*serviceEntry{}
	this.services.services.Range(func(key, value interface{}) bool {
		entries[key.(string)] = value.(*serviceEntry)
		return true
	})
	for k, entry := range entries {
		serviceName, serviceArea := serviceNameArea(k)
		groupName, _ := this.resolveGroup(serviceName, serviceArea)
		if groupName != serviceName {
			this.publishService(groupName, 0, false, vnic)
		}
		this.publishService(serviceName, serviceArea, false, vnic)
		if !entry.sla.Stateful() {
			continue
		}
		time.Sleep(time.Second)
		this.triggerElections(serviceName, serviceArea, groupName, entry.handler, vnic)
	}
}

// serviceNameArea extracts the service name and area from a combined key string.
func serviceNameArea(key string) (string, byte) {
	index := strings.Index(key, "--")
	serviceName := key[:index]
	sArea := key[index+2:]
	i, _ := strconv.Atoi(sArea)
	return serviceName, byte(i)
}

// addKeyDecorators gives the service item the SLA's keys. A key the model
// declares in its .proto stays when the SLA has none or the same one; any
// other key from the SLA, or a failed registration, stops the service.
// Unique and non-unique keys are set only when the SLA has them.
func addKeyDecorators(sla *ifs.ServiceLevelAgreement, vnic ifs.IVNic) {
	decorators := vnic.Resources().Introspector().Decorators()
	if err := decorators.AddPrimaryKeyDecorator(sla.ServiceItem(), sla.PrimaryKeys()...); err != nil {
		panic(err)
	}
	if len(sla.UniqueKeys()) > 0 {
		if err := decorators.AddUniqueKeyDecorator(sla.ServiceItem(), sla.UniqueKeys()...); err != nil {
			panic(err)
		}
	}
	if len(sla.NonUniqueKeys()) > 0 {
		if err := decorators.AddNonUniqueKeyDecorator(sla.ServiceItem(), sla.NonUniqueKeys()...); err != nil {
			panic(err)
		}
	}
}
