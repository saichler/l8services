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
	"net/url"
	"strconv"
	"testing"
	"time"
)

// TestHealthOfLateLinkedVnets links 3 vnets after their vnics announced their
// replica numbers. Every vnet must then know the alias and replica of all of them.
func TestHealthOfLateLinkedVnets(t *testing.T) {
	const port = 24000
	vnets, vnics := []*endpoint{}, []*endpoint{}
	for v := 1; v <= vnetCount; v++ {
		vnets = append(vnets, newTestVnet(t, v, "late-vnet", port))
		pod := topo.vnic(v, vnicsPerVnet)
		in := map[string]any{"name": "late-vnic", "vnetPort": port, "replica": strconv.Itoa(v - 1)}
		if err := pod.call("POST", "/vnics", nil, in, nil); err != nil {
			t.Fatal(err)
		}
		nic := &endpoint{url: pod.url, on: "late-vnic", ip: pod.ip, alias: "late-vnic"}
		t.Cleanup(func() { nic.must("DELETE", "/endpoints", nil, nil, nil) })
		nic.uuid = nic.info().Uuid
		// Sends the replica number now, not with the next keep-alive
		nic.must("POST", "/replica", url.Values{"replica": {strconv.Itoa(v - 1)}}, nil, nil)
		vnics = append(vnics, nic)
	}
	knows := func(net *endpoint, i int) bool {
		hp := net.healthOf(vnics[i].uuid)
		return hp != nil && hp.Replica == strconv.Itoa(i) && hp.Alias != ""
	}
	// Each vnet has the record of its own vnic before the vnets link
	own := func() bool { return knows(vnets[0], 0) && knows(vnets[1], 1) && knows(vnets[2], 2) }
	if !waitFor(5*time.Second, own) {
		t.Fatal("a vnet does not have the replica of its own vnic")
	}

	connectVnets(t, vnets, port)
	known := func() bool {
		for _, net := range vnets {
			for i := range vnics {
				if !knows(net, i) {
					return false
				}
			}
		}
		return true
	}
	if !waitFor(5*time.Second, known) {
		t.Fatal("a linked vnet does not have the alias and replica of all the vnics")
	}
}
