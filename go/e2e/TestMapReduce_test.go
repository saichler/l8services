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

func TestMapReduce(t *testing.T) {
	// All vnics must see all the MapReduce participants
	ready := func() bool {
		for _, e := range topo.service() {
			if _, participants := e.services(serviceName, baseArea); len(participants) < 9 {
				return false
			}
		}
		return true
	}
	if !waitFor(10*time.Second, ready) {
		t.Fatal("Not All Map Reduce Participants are ready")
	}
	// Give a bit more time for services to stabilize
	time.Sleep(200 * time.Millisecond)

	r := topo.vnic(1, 1).request(requestSpec{Mode: "request", Service: serviceName, Area: baseArea,
		Action: actionMapRGet, Value: &value{Text: "mapr"}, Timeout: 30})
	if r.Error != "" {
		t.Fatal(r.Error)
	}
	if len(r.Values) != 9 {
		t.Fatal("Expected 9 elements, got ", len(r.Values))
	}
}
