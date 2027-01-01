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
	"strconv"
	"testing"
)

func TestReplication(t *testing.T) {
	defer topo.reset()

	// Wait for services to be ready for area 2
	if !waitForReplicationServices(t) {
		return
	}
	for _, round := range [][2]int{{1, 2}, {1, 4}, {2, 2}, {2, 4}} {
		if !doPostRound(t, round[0], round[1]) {
			return
		}
	}

	nic := topo.vnic(1, 1)
	keys := 0
	nic.must("GET", "/replicationkeys", nil, nil, &keys)
	if keys != 2 {
		t.Fatal("Replication Index should have 2 keys, it has ", keys)
	}

	r := nic.request(requestSpec{Mode: "request", Service: serviceName, Area: replicationArea, Action: actionGet,
		Value: &value{Text: "test" + strconv.Itoa(1)}, Timeout: 5})
	if r.Error != "" {
		t.Fatal("GET request failed: ", r.Error)
	}
	if r.first().Type != "TestProto" {
		t.Fatal("Element is not a TestProto")
	}
	if r.first().Int != 1 {
		t.Fatal("Expected Attribute to be 1, got: ", r.first().Int)
	}
}

func doPostRound(t *testing.T, index, ecount int) bool {
	t.Helper()
	key := "test" + strconv.Itoa(index)
	r := topo.vnic(2, 1).proximity(replicationArea, actionPost, &value{Text: key, Int: int32(index)}, 5)
	if r.Error != "" {
		t.Error(r.Error)
		return false
	}
	count := 0
	for _, e := range topo.service() {
		if n := e.replicaPosts(key); n > 0 {
			count += n
		}
	}
	if count != ecount {
		t.Error("Expected count 1 to be ", ecount, " got ", count)
		return false
	}
	return true
}
