//go:build e2e && recovery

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
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	// More than two of the 500 item pages that recovery reads
	recoveryItems   = 1100
	recoveryService = "recover"
)

func recoveryKey(i int) string { return fmt.Sprintf("recover-%04d", i) }

// recoveryHolds tells whether the instance has all the items, unchanged.
func recoveryHolds(nic *endpoint) bool {
	if nic.size(recoveryService) != recoveryItems {
		return false
	}
	for i := 0; i < recoveryItems; i++ {
		item := nic.crud(recoveryService, 0, "get", &value{Text: recoveryKey(i)}).first()
		if item.Text != recoveryKey(i) || item.Int != int32(i) {
			return false
		}
	}
	return true
}

// TestRecoveryOfJoiningInstance checks that an instance that starts after the data
// was written gets all of it, both when it follows the leader and when it takes
// over as the leader.
func TestRecoveryOfJoiningInstance(t *testing.T) {
	spec := map[string]any{"kind": "base", "service": recoveryService, "item": "TestProto",
		"keys": []string{"MyString"}, "voter": true}

	// The highest uuid wins an election, so the order says who will lead
	nics := topo.service()
	slices.SortFunc(nics, func(a, b *endpoint) int { return strings.Compare(a.uuid, b.uuid) })
	first, second, lowest, highest := nics[3], nics[4], nics[0], nics[8]

	for _, nic := range []*endpoint{first, second} {
		nic.mustActivate(t, spec)
	}
	elected := func() bool {
		for _, nic := range []*endpoint{first, second} {
			if leader, _ := nic.services(recoveryService, 0); leader != second.uuid {
				return false
			}
		}
		return true
	}
	if !waitFor(10*time.Second, elected) {
		t.Fatal("the service has no leader")
	}

	for i := 0; i < recoveryItems; i++ {
		first.crud(recoveryService, 0, "post", &value{Text: recoveryKey(i), Int: int32(i)})
	}
	if !waitFor(30*time.Second, func() bool { return recoveryHolds(first) && recoveryHolds(second) }) {
		t.Fatal("the items did not reach both instances")
	}

	for _, joining := range []struct {
		name string
		nic  *endpoint
	}{{"follower", lowest}, {"leader", highest}} {
		joining.nic.mustActivate(t, spec)
		if !waitFor(30*time.Second, func() bool { return recoveryHolds(joining.nic) }) {
			t.Fatal("the joining ", joining.name, " did not get all the items, it has ",
				joining.nic.size(recoveryService), " of ", recoveryItems)
		}
	}
}
