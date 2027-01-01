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
	"sync"
	"testing"
	"time"
)

const (
	mapRVnetService = "MapRVnet" // its instances run in the vnets
	mapRVnicService = "MapRVnic" // its instances run on the vnics
	mapRTimeout     = 5
	mapRPort        = 21000
)

// mapRCluster is 3 connected vnets with one vnic each.
type mapRCluster struct {
	vnets []*endpoint
	nics  []*endpoint
}

func activateMapR(t *testing.T, name string, nic *endpoint) {
	t.Helper()
	nic.mustActivate(t, map[string]any{"kind": "mapr", "service": name})
}

func newMapRCluster(t *testing.T, port int) *mapRCluster {
	t.Helper()
	c := &mapRCluster{}
	for v := 1; v <= vnetCount; v++ {
		c.vnets = append(c.vnets, newTestVnet(t, v, "mapr-vnet", port))
	}
	connectVnets(t, c.vnets, port)
	waitForMapR(t, "the vnets to connect", func() bool {
		for _, net := range c.vnets {
			if net.info().External != len(c.vnets)-1 {
				return false
			}
		}
		return true
	})
	for i := range c.vnets {
		nic := newVnicOf(t, i+1, port, "mapr-vnic")
		c.nics = append(c.nics, nic)
		activateMapR(t, mapRVnicService, nic)
		activateMapR(t, mapRVnetService, c.vnets[i])
	}
	waitForMapR(t, "all the instances to know each other", func() bool {
		for i, net := range c.vnets {
			_, atVnet := net.services(mapRVnetService, 0)
			_, atVnic := c.nics[i].services(mapRVnicService, 0)
			if len(atVnet) != len(c.vnets) || len(atVnic) != len(c.vnets) {
				return false
			}
		}
		return true
	})
	return c
}

func waitForMapR(t *testing.T, what string, cond func() bool) {
	t.Helper()
	if !waitFor(20*time.Second, cond) {
		t.Fatal("timeout waiting for ", what)
	}
}

// checkMapRResponse checks that every instance is in the response exactly once.
func checkMapRResponse(t *testing.T, r result, instances []*endpoint) {
	t.Helper()
	if r.Error != "" {
		t.Error("map-reduce request failed: ", r.Error)
		return
	}
	count := map[string]int{}
	for _, v := range r.Values {
		count[v.Text]++
	}
	for _, e := range instances {
		if count[e.uuid] != 1 {
			t.Error("instance ", e.uuid, " is in the response ", count[e.uuid], " times, expected once")
		}
	}
	if len(r.Values) != len(instances) {
		t.Error("expected ", len(instances), " elements, got ", len(r.Values))
	}
}

// requestVnet asks the vnet of the i-th vnic.
func (this *mapRCluster) requestVnet(i int) result {
	return this.nics[i].request(requestSpec{Mode: "request", Destination: this.vnets[i].uuid,
		Service: mapRVnetService, Action: actionMapRGet, Timeout: mapRTimeout})
}

// TestMapReduceInVnet runs a map-reduce service inside the vnets. The vnet that
// gets the request waits for the other vnets, and must still read their replies.
func TestMapReduceInVnet(t *testing.T) {
	c := newMapRCluster(t, mapRPort)

	t.Run("one request", func(t *testing.T) {
		checkMapRResponse(t, c.requestVnet(0), c.vnets)
	})

	t.Run("requests to all the vnets at the same time", func(t *testing.T) {
		responses := make([]result, len(c.nics))
		wg := sync.WaitGroup{}
		for i := range c.nics {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				responses[i] = c.requestVnet(i)
			}(i)
		}
		wg.Wait()
		for _, r := range responses {
			checkMapRResponse(t, r, c.vnets)
		}
	})

	t.Run("no request to self", func(t *testing.T) {
		checkMapRResponse(t, c.nics[0].request(requestSpec{Mode: "request", Destination: c.nics[1].uuid,
			Service: mapRVnicService, Action: actionMapRGet, Timeout: mapRTimeout}), c.nics)
		for _, nic := range c.nics {
			sources := []string{}
			nic.must("GET", "/sources", serviceQuery(mapRVnicService, 0), nil, &sources)
			if len(sources) != 1 {
				t.Error("instance ", nic.uuid, " was asked ", len(sources), " times, expected once")
			}
			for _, source := range sources {
				if source == nic.uuid {
					t.Error("instance ", nic.uuid, " sent the request to itself")
				}
			}
		}
	})
}
