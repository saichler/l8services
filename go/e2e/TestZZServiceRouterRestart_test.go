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
	"strconv"
	"testing"
)

// S15: a follower restarts, and requests go to its new node.
func TestServiceRouterFollowerRestart(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}
	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	follower := routerFollower(leader, 1)
	if !renewRouterNode(t, follower) {
		return
	}
	checkRouterTarget(t, follower)
}

// S16: the leader restarts. There is a leader again, and requests go to the
// right nodes, including the one that restarted.
func TestServiceRouterLeaderRestart(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}
	oldLeader := routerLeader(t)
	if oldLeader == -1 || !renewRouterNode(t, oldLeader) {
		return
	}
	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	for _, replica := range []int{oldLeader, leader, routerFollower(leader, 1)} {
		if !checkRouterTarget(t, replica) {
			return
		}
	}
}

// renewRouterNode replaces a node, and waits until every node knows the new one
// and its leader. The new node must have a new uuid and the same replica.
func renewRouterNode(t *testing.T, replica int) bool {
	t.Helper()
	node := routerNode(replica)
	oldUuid := node.uuid
	topo.renew(node)
	if !waitForRouter(t) {
		return false
	}
	if node.uuid == oldUuid {
		t.Error("The new node has the old uuid")
		return false
	}
	hp := node.healthOf(node.uuid)
	if hp == nil || hp.Replica != strconv.Itoa(replica) {
		t.Error("Expected replica ", replica, " but it is ", hp)
		return false
	}
	return true
}
