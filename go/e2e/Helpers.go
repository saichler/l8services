//go:build e2e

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

// Helpers of the ported tests.

import (
	"fmt"
	urlpkg "net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	routerReplicas = 9
	routerTimeout  = 10
)

// service returns the vnics that run the test services, in replica order.
func (this *topology) service() []*endpoint {
	return this.serviceVnics()
}

// newTestVnet adds a vnet, connected to no other, to the vnet pod of a worker.
func newTestVnet(t *testing.T, vnet int, name string, port int) *endpoint {
	t.Helper()
	pod := topo.vnets[vnet-1]
	if err := pod.call("POST", "/vnets", nil, map[string]any{"name": name, "port": port}, nil); err != nil {
		t.Fatal(err)
	}
	out := &endpoint{url: pod.url, on: name, ip: pod.ip, alias: name}
	t.Cleanup(func() { out.must("DELETE", "/endpoints", nil, nil, nil) })
	out.uuid = out.info().Uuid
	return out
}

// newVnicOf adds a vnic to the observer pod of a worker, connected to the vnet
// of that worker on the given port.
func newVnicOf(t *testing.T, vnet, port int, name string) *endpoint {
	t.Helper()
	pod := topo.vnic(vnet, vnicsPerVnet)
	if err := pod.call("POST", "/vnics", nil, map[string]any{"name": name, "vnetPort": port}, nil); err != nil {
		t.Fatal(err)
	}
	out := &endpoint{url: pod.url, on: name, ip: pod.ip, alias: name}
	t.Cleanup(func() { out.must("DELETE", "/endpoints", nil, nil, nil) })
	out.uuid = out.info().Uuid
	return out
}

// connectVnets connects every vnet to the ones after it.
func connectVnets(t *testing.T, vnets []*endpoint, port int) {
	t.Helper()
	for i := range vnets {
		for j := i + 1; j < len(vnets); j++ {
			in := map[string]any{"host": vnets[j].ip, "port": port}
			if err := vnets[i].call("POST", "/connect", nil, in, nil); err != nil {
				t.Fatal("connect vnets: ", err)
			}
		}
	}
}

// ---- service router

// routerNode returns the node of a replica: vnet 1 has replicas 0-2, vnet 2 has
// 3-5 and vnet 3 has 6-8.
func routerNode(replica int) *endpoint {
	return topo.vnic(replica/3+1, replica%3+1)
}

type routerCounts struct {
	post, put, patch, del, get int
}

func countsOf(e *endpoint, service string, area byte) routerCounts {
	c := e.counters(service, area)
	return routerCounts{post: c.Post, put: c.Put, patch: c.Patch, del: c.Delete, get: c.Get}
}

func (this routerCounts) add(action int) routerCounts {
	switch action {
	case actionPost:
		this.post++
	case actionPut:
		this.put++
	case actionPatch:
		this.patch++
	case actionDelete:
		this.del++
	case actionGet:
		this.get++
	}
	return this
}

func routerValue() *value {
	return &value{Text: "router"}
}

// waitForRouter waits until every service node knows the same leader, all the
// participants and all the replica numbers of the service router test service.
func waitForRouter(t *testing.T) bool {
	t.Helper()
	ready := func() bool {
		nodes := topo.service()
		replicas := map[string]string{}
		for i, e := range nodes {
			replicas[e.uuid] = strconv.Itoa(i)
		}
		leader, _ := nodes[0].services(serviceName, routerArea)
		if _, ok := replicas[leader]; !ok {
			return false
		}
		for _, e := range nodes {
			known, participants := e.services(serviceName, routerArea)
			if known != leader || len(participants) != len(nodes) {
				return false
			}
			records := e.health()
			for _, uuid := range participants {
				replica, ok := replicas[uuid]
				if !ok || records[uuid].Replica != replica {
					return false
				}
			}
		}
		return true
	}
	if !waitFor(5*time.Second, ready) {
		t.Log(routerState())
		t.Error("The service router test service is not ready")
		return false
	}
	return true
}

// routerState describes what each service instance is missing: its leader in each
// area, the participants it does not know, and the replica numbers of the router
// it does not have.
func routerState() string {
	nodes := topo.service()
	names := map[string]string{}
	for i, e := range nodes {
		names[e.uuid] = strconv.Itoa(i)
	}
	out := strings.Builder{}
	for i, e := range nodes {
		records := e.health()
		fmt.Fprintf(&out, "\ninstance %d %s:", i, e.alias)
		for _, area := range []byte{baseArea, transactionArea, replicationArea, routerArea} {
			leader, participants := e.services(serviceName, area)
			name, ok := names[leader]
			if !ok {
				name = "'" + leader + "'"
			}
			missing := []int{}
			for n, other := range nodes {
				if !slices.Contains(participants, other.uuid) {
					missing = append(missing, n)
				}
			}
			fmt.Fprintf(&out, " | area %d leader %s, %d participants, missing %v", area, name, len(participants), missing)
		}
		wrong := []int{}
		for n, other := range nodes {
			if records[other.uuid].Replica != strconv.Itoa(n) {
				wrong = append(wrong, n)
			}
		}
		fmt.Fprintf(&out, " | no replica number of %v", wrong)
	}
	return out.String()
}

// startRouterTest waits for the service and clears the counters. The returned
// function must be deferred.
func startRouterTest(t *testing.T) (func(), bool) {
	t.Helper()
	if !waitForRouter(t) {
		return func() {}, false
	}
	topo.reset()
	return topo.reset, true
}

// routerLeader returns the replica number of the leader, or -1.
func routerLeader(t *testing.T) int {
	t.Helper()
	leader, _ := routerNode(0).services(serviceName, routerArea)
	for replica := 0; replica < routerReplicas; replica++ {
		if routerNode(replica).uuid == leader {
			return replica
		}
	}
	t.Error("No replica is the leader ", leader)
	return -1
}

// routerFollower returns a replica that is not the leader, not 0, and not on
// the given vnet.
func routerFollower(leader, notOnVnet int) int {
	for replica := 1; replica < routerReplicas; replica++ {
		if replica != leader && replica/3+1 != notOnVnet {
			return replica
		}
	}
	return -1
}

func isState(t *testing.T, r result, state int32) bool {
	t.Helper()
	if r.Error != "" {
		t.Error("Unexpected error: ", r.Error)
		return false
	}
	if !r.IsTransaction {
		t.Error("The response is not a transaction")
		return false
	}
	if r.State != state {
		t.Error("Expected state ", state, " but it is ", r.State, " ", r.ErrMsg)
		return false
	}
	return true
}

func isFailed(t *testing.T, r result, text string) bool {
	t.Helper()
	if !isState(t, r, stateFailed) {
		return false
	}
	if !strings.Contains(r.ErrMsg, text) {
		t.Error("Expected error '", text, "' but it is '", r.ErrMsg, "'")
		return false
	}
	return true
}

func isError(t *testing.T, r result, text string) bool {
	t.Helper()
	if !strings.Contains(r.Error, text) {
		t.Error("Expected error '", text, "' but it is '", r.Error, "'")
		return false
	}
	return true
}

// isRouterName checks that the response of a GET is from this replica.
func isRouterName(t *testing.T, r result, replica int) bool {
	t.Helper()
	if r.Error != "" {
		t.Error("Unexpected error: ", r.Error)
		return false
	}
	expected := routerNode(replica).counters(serviceName, routerArea).Name
	if r.first().Text != expected {
		t.Error("Expected an answer from ", expected, " but it is from ", r.first().Text)
		return false
	}
	return true
}

// checkRouterCounts checks what every replica handled. Replicas that are not in
// the map must not handle anything. A write is handled after Committed comes
// back, so it waits for the counts, and then checks that they do not change.
func checkRouterCounts(t *testing.T, expected map[int]routerCounts) bool {
	t.Helper()
	match := func() bool {
		for replica := 0; replica < routerReplicas; replica++ {
			if countsOf(routerNode(replica), serviceName, routerArea) != expected[replica] {
				return false
			}
		}
		return true
	}
	waitFor(routerTimeout*time.Second, match)
	time.Sleep(200 * time.Millisecond)
	if match() {
		return true
	}
	for replica := 0; replica < routerReplicas; replica++ {
		counts := countsOf(routerNode(replica), serviceName, routerArea)
		if counts != expected[replica] {
			t.Error("Replica ", replica, " ", fmt.Sprintf("expected %+v but it is %+v", expected[replica], counts))
		}
	}
	return false
}

// setRouterSource sets the replica number of a source, and waits until every
// node has it.
func setRouterSource(t *testing.T, source *endpoint, replica string) bool {
	t.Helper()
	source.must("POST", "/replica", urlpkg.Values{"replica": {replica}}, nil, nil)
	known := func() bool {
		for _, e := range topo.all() {
			hp := e.healthOf(source.uuid)
			if hp == nil || hp.Replica != replica {
				return false
			}
		}
		return true
	}
	if !waitFor(10*time.Second, known) {
		t.Error("Not all nodes have replica ", replica, " of ", source.alias)
		return false
	}
	return true
}

// checkRouterTarget checks that a write and a GET go to this replica.
func checkRouterTarget(t *testing.T, replica int) bool {
	t.Helper()
	topo.reset()
	source := topo.vnic(1, 4)
	if !setRouterSource(t, source, strconv.Itoa(replica)) {
		return false
	}
	if !isState(t, source.proximity(routerArea, actionPost, routerValue(), routerTimeout), stateCommitted) {
		return false
	}
	return isRouterName(t, source.proximity(routerArea, actionGet, routerValue(), routerTimeout), replica) &&
		checkRouterCounts(t, map[int]routerCounts{replica: {post: 1, get: 1}})
}

// ---- transactions and replication

// waitForElection waits for a leader and participants of the transaction service.
func waitForElection(t *testing.T) bool {
	t.Helper()
	ready := func() bool {
		for _, e := range topo.service() {
			leader, participants := e.services(serviceName, transactionArea)
			if leader == "" || len(participants) < 2 {
				return false
			}
		}
		return true
	}
	if !waitFor(10*time.Second, ready) {
		t.Error("The transaction service has no leader")
		return false
	}
	return true
}

func waitForReplicationServices(t *testing.T) bool {
	t.Helper()
	ready := func() bool {
		for _, e := range topo.service() {
			if _, participants := e.services(serviceName, replicationArea); len(participants) < 2 {
				return false
			}
		}
		return true
	}
	if !waitFor(10*time.Second, ready) {
		t.Error("Timeout waiting for replication services to be ready")
		return false
	}
	// Give a bit more time for services to fully initialize
	time.Sleep(200 * time.Millisecond)
	return true
}
