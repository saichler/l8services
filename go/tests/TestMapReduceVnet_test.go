/*
 * © 2025 Sharon Aicler (saichler@gmail.com)
 *
 * Layer 8 Ecosystem is licensed under the Apache License, Version 2.0.
 * You may obtain a copy of the License at:
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package tests

import (
	"sync"
	"testing"

	"github.com/saichler/l8bus/go/overlay/vnet"
	"github.com/saichler/l8bus/go/overlay/vnic"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8test/go/infra/t_resources"
	"github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
)

const (
	mapRVnetService = "MapRVnet" // its instances run in the vnets
	mapRVnicService = "MapRVnic" // its instances run on the vnics
	mapRTimeout     = 5
)

// MapRHandler is a map-reduce service that answers a GET with the uuid of its
// node, and remembers who sent each GET.
type MapRHandler struct {
	t_service.TestServiceHandler
	mtx     sync.Mutex
	sources []string
}

func (this *MapRHandler) WebService() ifs.IWebService { return nil }

func (this *MapRHandler) PostMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Post(pb, nic)
}

func (this *MapRHandler) PutMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Put(pb, nic)
}

func (this *MapRHandler) PatchMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Patch(pb, nic)
}

func (this *MapRHandler) DeleteMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	return this.Delete(pb, nic)
}

func (this *MapRHandler) GetMessage(pb ifs.IElements, nic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	this.mtx.Lock()
	this.sources = append(this.sources, msg.Source())
	this.mtx.Unlock()
	return object.New(nil, &testtypes.TestProto{MyString: nic.Resources().SysConfig().LocalUuid})
}

func (this *MapRHandler) takeSources() []string {
	this.mtx.Lock()
	defer this.mtx.Unlock()
	result := this.sources
	this.sources = nil
	return result
}

// mapRCluster is 3 connected vnets with one vnic each.
type mapRCluster struct {
	vnets        []*vnet.VNet
	nics         []ifs.IVNic
	vnetHandlers map[string]*MapRHandler // by the uuid of the vnet
	vnicHandlers map[string]*MapRHandler // by the uuid of the vnic
}

func activateMapR(t *testing.T, name string, nic ifs.IVNic) *MapRHandler {
	sla := ifs.NewServiceLevelAgreement(&MapRHandler{}, name, 0, true, nil)
	sla.SetArgs(name)
	h, err := nic.Resources().Services().Activate(sla, nic)
	if err != nil {
		t.Fatal("activate ", name, ": ", err)
	}
	return h.(*MapRHandler)
}

func newMapRCluster(t *testing.T, ports ...int) *mapRCluster {
	c := &mapRCluster{vnetHandlers: map[string]*MapRHandler{}, vnicHandlers: map[string]*MapRHandler{}}
	for _, port := range ports {
		res, _ := t_resources.CreateResources(port, -1, ifs.Info_Level)
		net := vnet.NewVNet(res)
		net.Start()
		c.vnets = append(c.vnets, net)
	}
	for i := range c.vnets {
		for j := i + 1; j < len(c.vnets); j++ {
			err := c.vnets[i].ConnectNetworks("127.0.0.1", c.vnets[j].Resources().SysConfig().VnetPort)
			if err != nil {
				t.Fatal("connect vnets: ", err)
			}
		}
	}
	waitForMapR(t, "the vnets to connect", func() bool {
		for _, net := range c.vnets {
			if int(net.ExternalCount()) != len(ports)-1 {
				return false
			}
		}
		return true
	})
	for i, port := range ports {
		res, _ := t_resources.CreateResources(port, 1, ifs.Info_Level)
		nic := vnic.NewVirtualNetworkInterface(res, nil)
		nic.Start()
		nic.WaitForConnection()
		c.nics = append(c.nics, nic)
		c.vnicHandlers[res.SysConfig().LocalUuid] = activateMapR(t, mapRVnicService, nic)
		vnetNic := c.vnets[i].VnetVnic()
		c.vnetHandlers[vnetNic.Resources().SysConfig().LocalUuid] = activateMapR(t, mapRVnetService, vnetNic)
	}
	waitForMapR(t, "all the instances to know each other", func() bool {
		for i, net := range c.vnets {
			if len(net.Resources().Services().GetParticipants(mapRVnetService, 0)) != len(ports) ||
				len(c.nics[i].Resources().Services().GetParticipants(mapRVnicService, 0)) != len(ports) {
				return false
			}
		}
		return true
	})
	return c
}

func waitForMapR(t *testing.T, what string, cond func() bool) {
	if !t_resources.WaitForCondition(cond, 20, nil, "") {
		t.Fatal("timeout waiting for ", what)
	}
}

func (this *mapRCluster) shutdown() {
	for _, nic := range this.nics {
		nic.Shutdown()
	}
	for _, net := range this.vnets {
		net.Shutdown()
	}
}

// checkMapRResponse checks that every instance is in the response exactly once.
func checkMapRResponse(t *testing.T, resp ifs.IElements, handlers map[string]*MapRHandler) {
	if resp == nil {
		t.Error("no response")
		return
	}
	if resp.Error() != nil {
		t.Error("map-reduce request failed: ", resp.Error())
		return
	}
	count := map[string]int{}
	for _, elem := range resp.Elements() {
		p, ok := elem.(*testtypes.TestProto)
		if !ok {
			t.Errorf("unexpected element %T", elem)
			continue
		}
		count[p.MyString]++
	}
	for uuid := range handlers {
		if count[uuid] != 1 {
			t.Error("instance ", uuid, " is in the response ", count[uuid], " times, expected once")
		}
	}
	if len(resp.Elements()) != len(handlers) {
		t.Error("expected ", len(handlers), " elements, got ", len(resp.Elements()))
	}
}

func (this *mapRCluster) requestVnet(i int) ifs.IElements {
	nic := this.nics[i]
	return nic.Request(nic.Resources().SysConfig().RemoteUuid, mapRVnetService, 0, ifs.MapR_GET, nil, mapRTimeout)
}

// TestMapReduceInVnet runs a map-reduce service inside the vnets. The vnet that
// gets the request waits for the other vnets, and must still read their replies.
func TestMapReduceInVnet(t *testing.T) {
	c := newMapRCluster(t, 21000, 31000, 41000)
	defer c.shutdown()

	t.Run("one request", func(t *testing.T) {
		checkMapRResponse(t, c.requestVnet(0), c.vnetHandlers)
	})

	t.Run("requests to all the vnets at the same time", func(t *testing.T) {
		responses := make([]ifs.IElements, len(c.nics))
		wg := sync.WaitGroup{}
		for i := range c.nics {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				responses[i] = c.requestVnet(i)
			}(i)
		}
		wg.Wait()
		for _, resp := range responses {
			checkMapRResponse(t, resp, c.vnetHandlers)
		}
	})

	t.Run("no request to self", func(t *testing.T) {
		nic := c.nics[0]
		dest := c.nics[1].Resources().SysConfig().LocalUuid
		checkMapRResponse(t, nic.Request(dest, mapRVnicService, 0, ifs.MapR_GET, nil, mapRTimeout), c.vnicHandlers)
		for uuid, h := range c.vnicHandlers {
			sources := h.takeSources()
			if len(sources) != 1 {
				t.Error("instance ", uuid, " was asked ", len(sources), " times, expected once")
			}
			for _, source := range sources {
				if source == uuid {
					t.Error("instance ", uuid, " sent the request to itself")
				}
			}
		}
	})
}
