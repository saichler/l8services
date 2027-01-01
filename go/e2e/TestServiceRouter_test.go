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
	"sync"
	"testing"
	"time"
)

var routerWrites = []int{actionPost, actionPut, actionPatch, actionDelete}

// S1: every node has the replica numbers in its health records.
func TestServiceRouterReplicasInHealth(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	nodes := topo.all()
	noReplica := []string{topo.vnic(3, 4).uuid}
	for _, vnet := range topo.vnets {
		noReplica = append(noReplica, vnet.uuid)
	}
	if len(nodes) != 15 {
		t.Fatal("Expected 15 nodes but there are ", len(nodes))
	}

	all := func() bool {
		for _, e := range nodes {
			for replica := 0; replica < routerReplicas; replica++ {
				hp := e.healthOf(routerNode(replica).uuid)
				if hp == nil || hp.Replica != strconv.Itoa(replica) {
					return false
				}
			}
		}
		return true
	}
	if !waitFor(10*time.Second, all) {
		t.Error("Not all nodes have all the replica numbers")
	}

	for _, e := range nodes {
		for _, uuid := range noReplica {
			hp := e.healthOf(uuid)
			if hp == nil {
				t.Error(e.alias, " has no health record for ", uuid)
			} else if hp.Replica != "" {
				t.Error(e.alias, " expected no replica for ", hp.Alias, " but it is ", hp.Replica)
			}
		}
	}
}

// S3: each write action, by proximity and by leader. The targets are replica 0,
// a replica on the source's vnet and one on another vnet.
func TestServiceRouterWrites(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	targets := map[int][]int{1: {0, 1, 5}, 2: {0, 4, 8}}
	for vnetNum, replicas := range targets {
		source := topo.vnic(vnetNum, 4)
		for _, replica := range replicas {
			if !setRouterSource(t, source, strconv.Itoa(replica)) {
				return
			}
			for _, action := range routerWrites {
				topo.reset()
				if !isState(t, source.proximity(routerArea, action, routerValue(), routerTimeout), stateCommitted) ||
					!checkRouterCounts(t, map[int]routerCounts{replica: routerCounts{}.add(action)}) {
					return
				}
				if !isState(t, source.toLeader(routerArea, action, routerValue(), routerTimeout), stateCommitted) ||
					!checkRouterCounts(t, map[int]routerCounts{replica: routerCounts{}.add(action).add(action)}) {
					return
				}
			}
		}
	}
}

// S4: the target of a write is the leader, and then a follower.
func TestServiceRouterWriteToLeaderAndFollower(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	source := topo.vnic(1, 4)
	for _, replica := range []int{leader, routerFollower(leader, 0)} {
		topo.reset()
		if !setRouterSource(t, source, strconv.Itoa(replica)) {
			return
		}
		if !isState(t, source.proximity(routerArea, actionPost, routerValue(), routerTimeout), stateCommitted) ||
			!checkRouterCounts(t, map[int]routerCounts{replica: {post: 1}}) {
			return
		}
	}
}

// S5: a GET returns the answer of its target.
func TestServiceRouterGet(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	source := topo.vnic(1, 4)
	for _, replica := range []int{leader, 0, routerFollower(leader, 1)} {
		topo.reset()
		if !setRouterSource(t, source, strconv.Itoa(replica)) {
			return
		}
		if !isRouterName(t, source.proximity(routerArea, actionGet, routerValue(), routerTimeout), replica) ||
			!checkRouterCounts(t, map[int]routerCounts{replica: {get: 1}}) {
			return
		}
	}
}

// S6: Committed comes back before the target finishes the write.
func TestServiceRouterCommittedBeforeHandled(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	source := topo.vnic(1, 4)
	if !setRouterSource(t, source, "5") {
		return
	}
	routerNode(5).setHandler(routerArea, false, 3000)
	start := time.Now()
	r := source.proximity(routerArea, actionPost, routerValue(), routerTimeout)
	elapsed := time.Since(start)
	if !isState(t, r, stateCommitted) {
		return
	}
	if elapsed >= time.Second {
		t.Fatal("Committed took ", elapsed)
	}
	if routerNode(5).counters(serviceName, routerArea).Post != 0 {
		t.Fatal("The target already handled the post")
	}
	checkRouterCounts(t, map[int]routerCounts{5: {post: 1}})
}

// S7: writes that do not wait for a reply.
func TestServiceRouterAsyncWrites(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	source := topo.vnic(2, 4)
	if !setRouterSource(t, source, "7") {
		return
	}
	send := func(mode string, action int) bool {
		r := source.request(requestSpec{Mode: mode, Service: serviceName, Area: routerArea,
			Action: action, Value: routerValue()})
		if r.Error != "" {
			t.Error(r.Error)
		}
		return r.Error == ""
	}
	if !send("proximity-async", actionPost) || !checkRouterCounts(t, map[int]routerCounts{7: {post: 1}}) {
		return
	}
	if send("leader-async", actionPatch) {
		checkRouterCounts(t, map[int]routerCounts{7: {post: 1, patch: 1}})
	}
}

// S8: the target fails. The source of a write still gets Committed and nothing
// is rolled back, and a GET returns the error.
func TestServiceRouterTargetError(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	source := topo.vnic(1, 4)
	if !setRouterSource(t, source, "4") {
		return
	}
	routerNode(4).setHandler(routerArea, true, 0)
	if !isState(t, source.proximity(routerArea, actionPost, routerValue(), routerTimeout), stateCommitted) ||
		!checkRouterCounts(t, map[int]routerCounts{4: {post: 1}}) {
		return
	}
	if !isError(t, source.proximity(routerArea, actionGet, routerValue(), routerTimeout), "Get - TestServiceBase Error") {
		return
	}
	checkRouterCounts(t, map[int]routerCounts{4: {post: 1, get: 1}})
}

// S9: the source has no replica number.
func TestServiceRouterSourceWithoutReplica(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	source := topo.vnic(3, 4)
	for _, action := range []int{actionPost, actionGet} {
		if !isError(t, source.proximity(routerArea, action, routerValue(), routerTimeout), "has no replica number") {
			return
		}
	}
	checkRouterCounts(t, nil)
}

// S10: no node has the replica number of the source.
func TestServiceRouterNoMatchingReplica(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	source := topo.vnic(1, 4)
	if !setRouterSource(t, source, "200") {
		return
	}
	if !isError(t, source.proximity(routerArea, actionGet, routerValue(), routerTimeout), "No replica 200") {
		return
	}
	if !isFailed(t, source.proximity(routerArea, actionPost, routerValue(), routerTimeout), "No replica 200") {
		return
	}
	checkRouterCounts(t, nil)
}

// S13: 50 writes and 50 GETs at the same time from each of 2 sources.
func TestServiceRouterParallel(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok {
		return
	}

	sources := map[int]*endpoint{2: topo.vnic(1, 4), 6: topo.vnic(2, 4)}
	for replica, source := range sources {
		if !setRouterSource(t, source, strconv.Itoa(replica)) {
			return
		}
	}

	type reply struct {
		replica int
		action  int
		r       result
	}
	replies := make(chan reply, 200)
	wg := sync.WaitGroup{}
	send := func(source *endpoint, replica, action int) {
		defer wg.Done()
		replies <- reply{replica, action, source.proximity(routerArea, action, routerValue(), routerTimeout)}
	}
	for replica, source := range sources {
		for i := 0; i < 50; i++ {
			wg.Add(2)
			go send(source, replica, actionPost)
			go send(source, replica, actionGet)
		}
	}
	wg.Wait()
	close(replies)

	for r := range replies {
		if r.action == actionPost {
			isState(t, r.r, stateCommitted)
		} else {
			isRouterName(t, r.r, r.replica)
		}
	}
	checkRouterCounts(t, map[int]routerCounts{2: {post: 50, get: 50}, 6: {post: 50, get: 50}})
}

// S14: the existing transaction modes work like before, in the same topology.
func TestServiceRouterOtherModes(t *testing.T) {
	end, ok := startRouterTest(t)
	defer end()
	if !ok || !waitForElection(t) || !waitForReplicationServices(t) {
		return
	}

	source := topo.vnic(1, 4)
	if !isState(t, source.proximity(transactionArea, actionPost, routerValue(), routerTimeout), stateCommitted) {
		return
	}
	trPosts(t, 1)

	const key = "router-other-modes"
	if !isState(t, source.proximity(replicationArea, actionPost, &value{Text: key}, routerTimeout), stateCommitted) {
		return
	}
	nodes := 0
	for _, e := range topo.service() {
		if count := e.replicaPosts(key); count >= 0 {
			nodes++
			if count != 1 {
				t.Error(e.alias, " expected 1 area 2 post but it is ", count)
			}
		}
	}
	if nodes != 2 {
		t.Error("Expected the area 2 post on 2 nodes but it is on ", nodes)
	}
	checkRouterCounts(t, nil)
}
