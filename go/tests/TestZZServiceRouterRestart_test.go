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

package tests

import (
	"strconv"
	"testing"

	. "github.com/saichler/l8test/go/infra/t_resources"
)

// S15: a follower restarts, and requests go to its new node.
func TestServiceRouterFollowerRestart(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterFollowerRestart", t)
	defer end()
	if !ok {
		return
	}
	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	follower := routerFollower(leader, 1)
	if !renewRouterNode(follower, t) {
		return
	}
	checkRouterTarget(follower, t)
}

// S16: the leader restarts. There is a leader again, and requests go to the
// right nodes, including the one that restarted.
func TestServiceRouterLeaderRestart(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterLeaderRestart", t)
	defer end()
	if !ok {
		return
	}
	oldLeader := routerLeader(t)
	if oldLeader == -1 || !renewRouterNode(oldLeader, t) {
		return
	}
	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	for _, replica := range []int{oldLeader, leader, routerFollower(leader, 1)} {
		if !checkRouterTarget(replica, t) {
			return
		}
	}
}

// renewRouterNode replaces a node, and waits until every node knows the new one
// and its leader. The new node must have a new uuid and the same replica.
func renewRouterNode(replica int, t *testing.T) bool {
	oldUuid := routerVnic(replica).Resources().SysConfig().LocalUuid
	topo.RenewVnic(routerNode(replica))
	if !topo.WaitForRouter(t) {
		return false
	}
	config := routerVnic(replica).Resources().SysConfig()
	if config.LocalUuid == oldUuid {
		Log.Fail(t, "The new node has the old uuid")
		return false
	}
	if config.Replica != strconv.Itoa(replica) {
		Log.Fail(t, "Expected replica ", replica, " but it is ", config.Replica)
		return false
	}
	return true
}
