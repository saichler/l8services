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
	"sync"
	"testing"
	"time"

	"github.com/saichler/l8bus/go/overlay/health"
	. "github.com/saichler/l8test/go/infra/t_resources"
	. "github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
)

var routerWrites = []ifs.Action{ifs.POST, ifs.PUT, ifs.PATCH, ifs.DELETE}

// S1: every node has the replica numbers in its health records.
func TestServiceRouterReplicasInHealth(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterReplicasInHealth", t)
	defer end()
	if !ok {
		return
	}

	resources := make([]ifs.IResources, 0)
	for _, nic := range topo.AllVnics() {
		resources = append(resources, nic.Resources())
	}
	noReplica := []string{topo.VnicByVnetNum(3, 4).Resources().SysConfig().LocalUuid}
	for _, port := range []int{20000, 30000, 40000} {
		vnet := topo.Vnet(port).Resources()
		resources = append(resources, vnet)
		noReplica = append(noReplica, vnet.SysConfig().LocalUuid)
	}
	if len(resources) != 15 {
		Log.Fail(t, "Expected 15 nodes but there are ", len(resources))
		return
	}

	WaitForCondition(func() bool {
		for _, r := range resources {
			for replica := 0; replica < routerReplicas; replica++ {
				hp := health.HealthOf(routerVnic(replica).Resources().SysConfig().LocalUuid, r)
				if hp == nil || hp.Replica != strconv.Itoa(replica) {
					return false
				}
			}
		}
		return true
	}, 10, t, "Not all nodes have all the replica numbers")

	for _, r := range resources {
		for _, uuid := range noReplica {
			hp := health.HealthOf(uuid, r)
			if hp == nil {
				Log.Fail(t, r.SysConfig().LocalAlias, " has no health record for ", uuid)
			} else if hp.Replica != "" {
				Log.Fail(t, r.SysConfig().LocalAlias, " expected no replica for ", hp.Alias, " but it is ", hp.Replica)
			}
		}
	}
}

// S2: the replica number from a hostname.
func TestServiceRouterReplicaOf(t *testing.T) {
	valid := map[string]string{"my-service-0": "0", "my-service-12": "12", "my-service-255": "255"}
	for hostname, expected := range valid {
		replica, err := health.ReplicaOf(hostname)
		if err != nil || replica != expected {
			Log.Fail(t, hostname, " expected replica ", expected, " but it is '", replica, "'")
		}
	}
	for _, hostname := range []string{"my-service", "my-service-", "my-service-abc", "my-service-256", ""} {
		replica, err := health.ReplicaOf(hostname)
		if err == nil {
			Log.Fail(t, "'", hostname, "' expected an error but it is replica ", replica)
		}
	}
}

// S3: each write action, by proximity and by leader. The targets are replica 0,
// a replica on the source's vnet and one on another vnet.
func TestServiceRouterWrites(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterWrites", t)
	defer end()
	if !ok {
		return
	}

	targets := map[int][]int{1: {0, 1, 5}, 2: {0, 4, 8}}
	for vnetNum, replicas := range targets {
		source := topo.VnicByVnetNum(vnetNum, 4)
		for _, replica := range replicas {
			if !setRouterSource(source, strconv.Itoa(replica), t) {
				return
			}
			for _, action := range routerWrites {
				topo.ResetHandlers()
				resp := source.ProximityRequest(ServiceName, ServiceRouterArea, action, routerPb(), routerTimeout)
				if !isRouterState(resp, ifs.Committed, t) ||
					!checkRouterCounts(map[int]routerCounts{replica: routerCounts{}.add(action)}, t) {
					return
				}
				resp = source.LeaderRequest(ServiceName, ServiceRouterArea, action, routerPb(), routerTimeout)
				if !isRouterState(resp, ifs.Committed, t) ||
					!checkRouterCounts(map[int]routerCounts{replica: routerCounts{}.add(action).add(action)}, t) {
					return
				}
			}
		}
	}
}

// S4: the target of a write is the leader, and then a follower.
func TestServiceRouterWriteToLeaderAndFollower(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterWriteToLeaderAndFollower", t)
	defer end()
	if !ok {
		return
	}

	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	source := topo.VnicByVnetNum(1, 4)
	for _, replica := range []int{leader, routerFollower(leader, 0)} {
		topo.ResetHandlers()
		if !setRouterSource(source, strconv.Itoa(replica), t) {
			return
		}
		resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.POST, routerPb(), routerTimeout)
		if !isRouterState(resp, ifs.Committed, t) ||
			!checkRouterCounts(map[int]routerCounts{replica: {post: 1}}, t) {
			return
		}
	}
}

// S5: a GET returns the answer of its target.
func TestServiceRouterGet(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterGet", t)
	defer end()
	if !ok {
		return
	}

	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	source := topo.VnicByVnetNum(1, 4)
	for _, replica := range []int{leader, 0, routerFollower(leader, 1)} {
		topo.ResetHandlers()
		if !setRouterSource(source, strconv.Itoa(replica), t) {
			return
		}
		resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.GET, routerPb(), routerTimeout)
		if !isRouterName(resp, replica, t) ||
			!checkRouterCounts(map[int]routerCounts{replica: {get: 1}}, t) {
			return
		}
	}
}

// S6: Committed comes back before the target finishes the write.
func TestServiceRouterCommittedBeforeHandled(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterCommittedBeforeHandled", t)
	defer end()
	if !ok {
		return
	}

	source := topo.VnicByVnetNum(1, 4)
	if !setRouterSource(source, "5", t) {
		return
	}
	routerHandler(5).SetDelay(3 * time.Second)
	start := time.Now()
	resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.POST, routerPb(), routerTimeout)
	elapsed := time.Since(start)
	if !isRouterState(resp, ifs.Committed, t) {
		return
	}
	if elapsed >= time.Second {
		Log.Fail(t, "Committed took ", elapsed.String())
		return
	}
	if routerHandler(5).PostN() != 0 {
		Log.Fail(t, "The target already handled the post")
		return
	}
	checkRouterCounts(map[int]routerCounts{5: {post: 1}}, t)
}

// S7: writes that do not wait for a reply.
func TestServiceRouterAsyncWrites(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterAsyncWrites", t)
	defer end()
	if !ok {
		return
	}

	source := topo.VnicByVnetNum(2, 4)
	if !setRouterSource(source, "7", t) {
		return
	}
	err := source.Proximity(ServiceName, ServiceRouterArea, ifs.POST, routerPb())
	if err != nil {
		Log.Fail(t, err.Error())
		return
	}
	if !checkRouterCounts(map[int]routerCounts{7: {post: 1}}, t) {
		return
	}
	err = source.Leader(ServiceName, ServiceRouterArea, ifs.PATCH, routerPb())
	if err != nil {
		Log.Fail(t, err.Error())
		return
	}
	checkRouterCounts(map[int]routerCounts{7: {post: 1, patch: 1}}, t)
}

// S8: the target fails. The source of a write still gets Committed and nothing
// is rolled back, and a GET returns the error.
func TestServiceRouterTargetError(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterTargetError", t)
	defer end()
	if !ok {
		return
	}

	source := topo.VnicByVnetNum(1, 4)
	if !setRouterSource(source, "4", t) {
		return
	}
	routerHandler(4).SetErrorMode(true)
	resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.POST, routerPb(), routerTimeout)
	if !isRouterState(resp, ifs.Committed, t) ||
		!checkRouterCounts(map[int]routerCounts{4: {post: 1}}, t) {
		return
	}
	resp = source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.GET, routerPb(), routerTimeout)
	if !isRouterError(resp, "Get - TestServiceBase Error", t) {
		return
	}
	checkRouterCounts(map[int]routerCounts{4: {post: 1, get: 1}}, t)
}

// S9: the source has no replica number.
func TestServiceRouterSourceWithoutReplica(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterSourceWithoutReplica", t)
	defer end()
	if !ok {
		return
	}

	source := topo.VnicByVnetNum(3, 4)
	for _, action := range []ifs.Action{ifs.POST, ifs.GET} {
		resp := source.ProximityRequest(ServiceName, ServiceRouterArea, action, routerPb(), routerTimeout)
		if !isRouterError(resp, "has no replica number", t) {
			return
		}
	}
	checkRouterCounts(nil, t)
}

// S10: no node has the replica number of the source.
func TestServiceRouterNoMatchingReplica(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterNoMatchingReplica", t)
	defer end()
	if !ok {
		return
	}

	source := topo.VnicByVnetNum(1, 4)
	if !setRouterSource(source, "200", t) {
		return
	}
	resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.GET, routerPb(), routerTimeout)
	if !isRouterError(resp, "No replica 200", t) {
		return
	}
	resp = source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.POST, routerPb(), routerTimeout)
	if !isRouterFailed(resp, "No replica 200", t) {
		return
	}
	checkRouterCounts(nil, t)
}

// S13: 50 writes and 50 GETs at the same time from each of 2 sources.
func TestServiceRouterParallel(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterParallel", t)
	defer end()
	if !ok {
		return
	}

	sources := map[int]ifs.IVNic{2: topo.VnicByVnetNum(1, 4), 6: topo.VnicByVnetNum(2, 4)}
	for replica, source := range sources {
		if !setRouterSource(source, strconv.Itoa(replica), t) {
			return
		}
	}

	type result struct {
		replica int
		action  ifs.Action
		resp    ifs.IElements
	}
	results := make(chan result, 200)
	wg := sync.WaitGroup{}
	send := func(source ifs.IVNic, replica int, action ifs.Action) {
		defer wg.Done()
		resp := source.ProximityRequest(ServiceName, ServiceRouterArea, action, routerPb(), routerTimeout)
		results <- result{replica: replica, action: action, resp: resp}
	}
	for replica, source := range sources {
		for i := 0; i < 50; i++ {
			wg.Add(2)
			go send(source, replica, ifs.POST)
			go send(source, replica, ifs.GET)
		}
	}
	wg.Wait()
	close(results)

	for r := range results {
		if r.action == ifs.POST {
			isRouterState(r.resp, ifs.Committed, t)
		} else {
			isRouterName(r.resp, r.replica, t)
		}
	}
	checkRouterCounts(map[int]routerCounts{2: {post: 50, get: 50}, 6: {post: 50, get: 50}}, t)
}

// S14: the existing transaction modes work like before, in the same topology.
func TestServiceRouterOtherModes(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterOtherModes", t)
	defer end()
	if !ok || !waitForElection(t) || !waitForReplicationServices(t) {
		return
	}

	source := topo.VnicByVnetNum(1, 4)
	resp := source.ProximityRequest(ServiceName, 1, ifs.POST, routerPb(), routerTimeout)
	if !isRouterState(resp, ifs.Committed, t) {
		return
	}
	handlers := topo.AllTrHandlers()
	if len(handlers) != routerReplicas {
		Log.Fail(t, "Expected 9 area 1 handlers but there are ", len(handlers))
	}
	for _, handler := range handlers {
		if handler.PostN() != 1 {
			Log.Fail(t, handler.Name(), " expected 1 area 1 post but it is ", handler.PostN())
		}
	}

	pb := &testtypes.TestProto{MyString: "router-other-modes"}
	resp = source.ProximityRequest(ServiceName, 2, ifs.POST, pb, routerTimeout)
	if !isRouterState(resp, ifs.Committed, t) {
		return
	}
	nodes := 0
	for _, handler := range topo.AllRepHandlers() {
		count, found := handler.PostNReplica().Load(pb.MyString)
		if found {
			nodes++
			if count.(int) != 1 {
				Log.Fail(t, handler.Name(), " expected 1 area 2 post but it is ", count.(int))
			}
		}
	}
	if nodes != 2 {
		Log.Fail(t, "Expected the area 2 post on 2 nodes but it is on ", nodes)
	}
	checkRouterCounts(nil, t)
}
