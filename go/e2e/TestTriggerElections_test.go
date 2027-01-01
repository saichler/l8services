//go:build e2e && functional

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

package e2e

import (
	"testing"
	"time"
)

// TestTriggerElectionsOnConnect connects 3 vnets after their services have started
// and announced themselves. The service is stateful in its SLA and has no cache, and
// all of its instances must know each other after the vnets connect.
func TestTriggerElectionsOnConnect(t *testing.T) {
	const port = 22000
	c := &mapRCluster{}
	for v := 1; v <= vnetCount; v++ {
		net := newTestVnet(t, v, "trig-vnet", port)
		c.vnets = append(c.vnets, net)
		activateMapR(t, mapRVnetService, net)
	}
	// Activate announces a service a second time after 2 seconds
	time.Sleep(3 * time.Second)

	connectVnets(t, c.vnets, port)
	waitForMapR(t, "all the instances to know each other", func() bool {
		for _, net := range c.vnets {
			if _, participants := net.services(mapRVnetService, 0); len(participants) != len(c.vnets) {
				return false
			}
		}
		return true
	})
	for i := range c.vnets {
		c.nics = append(c.nics, newVnicOf(t, i+1, port, "trig-vnic"))
		checkMapRResponse(t, c.requestVnet(i), c.vnets)
	}
}
