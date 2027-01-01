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

const noLeaderServiceName = "RouterNL"

// addRouterRecord adds a participant with a health record to one node only. The
// returned function removes it.
func addRouterRecord(t *testing.T, nic *endpoint, replica string, startTime int64, area byte) func() {
	t.Helper()
	uuid := ""
	nic.must("POST", "/record", nil, map[string]any{"replica": replica, "startTime": startTime, "area": area}, &uuid)
	return func() {
		if err := nic.call("DELETE", "/record", url.Values{"uuid": {uuid}}, nil, nil); err != nil {
			t.Error(err)
		}
	}
}

// S11: choosing the target, and a target that cannot be reached.
func TestServiceRouterTargetChoice(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	leaderNic := routerNode(leader)
	target := routerFollower(leader, 0)
	targetHp := leaderNic.healthOf(routerNode(target).uuid)
	if targetHp == nil || targetHp.StartTime <= 1 {
		t.Fatal("The target has no start time")
	}

	t.Run("OldRecord", func(t *testing.T) {
		defer addRouterRecord(t, leaderNic, strconv.Itoa(target), 1, routerArea)()
		checkRouterTarget(t, target)
	})
	t.Run("NotThisService", func(t *testing.T) {
		newer := time.Now().Add(time.Hour).UnixMilli()
		defer addRouterRecord(t, leaderNic, strconv.Itoa(target), newer, baseArea)()
		checkRouterTarget(t, target)
	})
	t.Run("UnknownUuid", func(t *testing.T) {
		defer addRouterRecord(t, leaderNic, "100", time.Now().UnixMilli(), routerArea)()
		topo.reset()
		source := topo.vnic(1, 4)
		if !setRouterSource(t, source, "100") {
			return
		}
		start := time.Now()
		r := source.proximity(routerArea, actionGet, routerValue(), 20)
		elapsed := time.Since(start)
		if !isError(t, r, "Cannot find destination") {
			return
		}
		if elapsed >= 5*time.Second {
			t.Fatal("The error took ", elapsed)
		}
		if !isState(t, source.proximity(routerArea, actionPost, routerValue(), routerTimeout), stateCommitted) {
			return
		}
		checkRouterCounts(t, nil)
	})
}

// S12: a router service with no leader returns an error, and does not handle
// the request on the node that got it.
func TestServiceRouterNoLeader(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	source := topo.vnic(1, 4)
	if !setRouterSource(t, source, "0") {
		return
	}
	nics := []*endpoint{routerNode(0), routerNode(3)}
	for _, nic := range nics {
		nic.mustActivate(t, map[string]any{"kind": "noleader", "service": noLeaderServiceName})
	}

	sees := func() bool {
		n := 0
		source.must("GET", "/healthparticipants", serviceQuery(noLeaderServiceName, 0), nil, &n)
		return n == len(nics)
	}
	if !waitFor(10*time.Second, sees) {
		t.Fatal("The source does not see the service")
	}
	// An election takes 3 seconds, and starts again 2 seconds after Activate
	time.Sleep(8 * time.Second)
	for _, nic := range nics {
		if leader, _ := nic.services(noLeaderServiceName, 0); leader != "" {
			t.Fatal("Expected no leader but it is ", leader)
		}
	}

	for _, action := range []int{actionPost, actionGet} {
		r := source.request(requestSpec{Mode: "proximity", Service: noLeaderServiceName, Action: action,
			Value: routerValue(), Timeout: routerTimeout})
		if !isError(t, r, "No leader for service "+noLeaderServiceName) {
			return
		}
	}
	time.Sleep(200 * time.Millisecond)
	for _, nic := range nics {
		if countsOf(nic, noLeaderServiceName, 0) != (routerCounts{}) {
			t.Error(nic.alias, " handled a request")
		}
	}
}
