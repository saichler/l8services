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
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/saichler/l8test/go/infra/t_resources"
	. "github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
	"github.com/saichler/l8types/go/types/l8services"
)

const (
	routerReplicas = 9
	routerTimeout  = 10
)

// routerCounts is how many requests of each action a node handled.
type routerCounts struct {
	post, put, patch, del, get int
}

func countsOf(h *TestServiceRouterHandler) routerCounts {
	return routerCounts{post: h.PostN(), put: h.PutN(), patch: h.PatchN(), del: h.DeleteN(), get: h.GetN()}
}

func (this routerCounts) add(action ifs.Action) routerCounts {
	switch action {
	case ifs.POST:
		this.post++
	case ifs.PUT:
		this.put++
	case ifs.PATCH:
		this.patch++
	case ifs.DELETE:
		this.del++
	case ifs.GET:
		this.get++
	}
	return this
}

// routerNode returns the vnet and vnic numbers of a replica: vnet 1 has
// replicas 0-2, vnet 2 has 3-5 and vnet 3 has 6-8.
func routerNode(replica int) (int, int) {
	return replica/3 + 1, replica%3 + 1
}

func routerVnic(replica int) ifs.IVNic {
	return topo.VnicByVnetNum(routerNode(replica))
}

func routerHandler(replica int) *TestServiceRouterHandler {
	return topo.RouterHandlerByVnetNum(routerNode(replica))
}

// routerLeader returns the replica number of the leader, or -1.
func routerLeader(t *testing.T) int {
	leader := routerVnic(0).Resources().Services().GetLeader(ServiceName, ServiceRouterArea)
	for replica := 0; replica < routerReplicas; replica++ {
		if routerVnic(replica).Resources().SysConfig().LocalUuid == leader {
			return replica
		}
	}
	Log.Fail(t, "No replica is the leader ", leader)
	return -1
}

// routerFollower returns a replica that is not the leader, not 0, and not on
// the given vnet.
func routerFollower(leader, notOnVnet int) int {
	for replica := 1; replica < routerReplicas; replica++ {
		vnetNum, _ := routerNode(replica)
		if replica != leader && vnetNum != notOnVnet {
			return replica
		}
	}
	return -1
}

func routerPb() *testtypes.TestProto {
	return &testtypes.TestProto{MyString: "router"}
}

// startRouterTest waits for the service and clears the counters. The returned
// function must be deferred.
func startRouterTest(name string, t *testing.T) (func(), bool) {
	if !topo.WaitForRouter(t) {
		return func() {}, false
	}
	topo.ResetHandlers()
	return func() { reset(name) }, true
}

// isRouterState checks that the response is a transaction in this state.
func isRouterState(resp ifs.IElements, state ifs.TransactionState, t *testing.T) bool {
	if resp == nil {
		Log.Fail(t, "No response")
		return false
	}
	if resp.Error() != nil {
		Log.Fail(t, "Unexpected error: ", resp.Error().Error())
		return false
	}
	tr, ok := resp.Element().(*l8services.L8Transaction)
	if !ok {
		Log.Fail(t, "The response is not a transaction")
		return false
	}
	if tr.State != int32(state) {
		Log.Fail(t, "Expected state ", state.String(), " but it is ", ifs.TransactionState(tr.State).String(), " ", tr.ErrMsg)
		return false
	}
	return true
}

// isRouterFailed checks that the response is a Failed transaction with this text.
func isRouterFailed(resp ifs.IElements, text string, t *testing.T) bool {
	if !isRouterState(resp, ifs.Failed, t) {
		return false
	}
	tr := resp.Element().(*l8services.L8Transaction)
	if !strings.Contains(tr.ErrMsg, text) {
		Log.Fail(t, "Expected error '", text, "' but it is '", tr.ErrMsg, "'")
		return false
	}
	return true
}

// isRouterError checks that the response is an error with this text.
func isRouterError(resp ifs.IElements, text string, t *testing.T) bool {
	if resp == nil || resp.Error() == nil {
		Log.Fail(t, "Expected an error with '", text, "'")
		return false
	}
	if !strings.Contains(resp.Error().Error(), text) {
		Log.Fail(t, "Expected error '", text, "' but it is '", resp.Error().Error(), "'")
		return false
	}
	return true
}

// isRouterName checks that the response of a GET is from this replica.
func isRouterName(resp ifs.IElements, replica int, t *testing.T) bool {
	if resp == nil {
		Log.Fail(t, "No response")
		return false
	}
	if resp.Error() != nil {
		Log.Fail(t, "Unexpected error: ", resp.Error().Error())
		return false
	}
	pb, ok := resp.Element().(*testtypes.TestProto)
	if !ok {
		Log.Fail(t, "The response is not a TestProto")
		return false
	}
	if pb.MyString != routerHandler(replica).Name() {
		Log.Fail(t, "Expected an answer from ", routerHandler(replica).Name(), " but it is from ", pb.MyString)
		return false
	}
	return true
}

// checkRouterCounts checks what every replica handled. Replicas that are not in
// the map must not handle anything. A write is handled after Committed comes
// back, so it waits for the counts, and then checks that they do not change.
func checkRouterCounts(expected map[int]routerCounts, t *testing.T) bool {
	match := func() bool {
		for replica := 0; replica < routerReplicas; replica++ {
			if countsOf(routerHandler(replica)) != expected[replica] {
				return false
			}
		}
		return true
	}
	end := time.Now().Add(routerTimeout * time.Second)
	for !match() && time.Now().Before(end) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	if match() {
		return true
	}
	for replica := 0; replica < routerReplicas; replica++ {
		counts := countsOf(routerHandler(replica))
		if counts != expected[replica] {
			Log.Fail(t, "Replica ", replica, " ", fmt.Sprintf("expected %+v but it is %+v", expected[replica], counts))
		}
	}
	return false
}

// setRouterSource sets the replica number of a source.
func setRouterSource(source ifs.IVNic, replica string, t *testing.T) bool {
	if source.Resources().SysConfig().Replica == replica {
		return true
	}
	if !topo.SetReplica(source, replica) {
		Log.Fail(t, "Failed to set replica ", replica)
		return false
	}
	return true
}

// checkRouterTarget checks that a write and a GET go to this replica.
func checkRouterTarget(replica int, t *testing.T) bool {
	topo.ResetHandlers()
	source := topo.VnicByVnetNum(1, 4)
	if !setRouterSource(source, strconv.Itoa(replica), t) {
		return false
	}
	resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.POST, routerPb(), routerTimeout)
	if !isRouterState(resp, ifs.Committed, t) {
		return false
	}
	resp = source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.GET, routerPb(), routerTimeout)
	return isRouterName(resp, replica, t) &&
		checkRouterCounts(map[int]routerCounts{replica: {post: 1, get: 1}}, t)
}
