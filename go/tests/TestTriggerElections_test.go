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
	"testing"
	"time"

	"github.com/saichler/l8bus/go/overlay/vnet"
	"github.com/saichler/l8bus/go/overlay/vnic"
	"github.com/saichler/l8test/go/infra/t_resources"
	"github.com/saichler/l8types/go/ifs"
)

// TestTriggerElectionsOnConnect connects 3 vnets after their services have started
// and announced themselves. The service is stateful in its SLA and has no cache, and
// all of its instances must know each other after the vnets connect.
func TestTriggerElectionsOnConnect(t *testing.T) {
	ports := []int{22000, 32000, 42000}
	c := &mapRCluster{vnetHandlers: map[string]*MapRHandler{}}
	defer c.shutdown()
	for _, port := range ports {
		res, _ := t_resources.CreateResources(port, -1, ifs.Info_Level)
		net := vnet.NewVNet(res)
		net.Start()
		c.vnets = append(c.vnets, net)
		nic := net.VnetVnic()
		c.vnetHandlers[nic.Resources().SysConfig().LocalUuid] = activateMapR(t, mapRVnetService, nic)
	}
	// Activate announces a service a second time after 2 seconds
	time.Sleep(3 * time.Second)

	for i := range c.vnets {
		for j := i + 1; j < len(c.vnets); j++ {
			if err := c.vnets[i].ConnectNetworks("127.0.0.1", uint32(ports[j])); err != nil {
				t.Fatal("connect vnets: ", err)
			}
		}
	}
	waitForMapR(t, "all the instances to know each other", func() bool {
		for _, net := range c.vnets {
			if len(net.Resources().Services().GetParticipants(mapRVnetService, 0)) != len(ports) {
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
		checkMapRResponse(t, c.requestVnet(i), c.vnetHandlers)
	}
}
