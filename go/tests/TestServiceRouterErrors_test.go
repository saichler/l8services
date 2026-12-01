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
	"time"

	"github.com/saichler/l8bus/go/overlay/health"
	"github.com/saichler/l8services/go/services/manager"
	"github.com/saichler/l8srlz/go/serialize/object"
	. "github.com/saichler/l8test/go/infra/t_resources"
	. "github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/types/l8health"
	"github.com/saichler/l8types/go/types/l8services"
)

const noLeaderServiceName = "RouterNL"

// TestNoLeaderRouterHandler is a service router that never has a leader,
// because it has no service group and its nodes cannot vote.
type TestNoLeaderRouterHandler struct {
	TestServiceRouterHandler
}

func (this *TestNoLeaderRouterHandler) TransactionConfig() ifs.ITransactionConfig {
	return this
}

func (this *TestNoLeaderRouterHandler) Voter() bool {
	return false
}

// addRouterRecord adds a participant with a health record to one node only. The
// returned function removes it.
func addRouterRecord(nic ifs.IVNic, replica string, startTime int64, areas map[int32]bool) func() {
	hp := &l8health.L8Health{}
	hp.AUuid = ifs.NewUuid()
	hp.Alias = "router-test-record"
	hp.Status = l8health.L8HealthState_Up
	hp.Replica = replica
	hp.StartTime = startTime
	hp.Services = &l8services.L8Services{ServiceToAreas: map[string]*l8services.L8ServiceAreas{
		ServiceName: {Areas: areas},
	}}

	services := nic.Resources().Services().(*manager.ServiceManager)
	hs, _ := health.HealthService(nic.Resources())
	// A notification changes this node's records only
	hs.Post(object.NewNotify(hp), nic)
	services.RegisterParticipant(ServiceName, ServiceRouterArea, hp.AUuid)
	return func() {
		services.UnregisterParticipant(ServiceName, ServiceRouterArea, hp.AUuid)
		hs.Delete(object.NewNotify(&l8health.L8Health{AUuid: hp.AUuid}), nic)
		if health.HealthOf(hp.AUuid, nic.Resources()) != nil {
			Log.Error("The test health record was not removed")
		}
	}
}

// S11: choosing the target, and a target that cannot be reached.
func TestServiceRouterTargetChoice(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterTargetChoice", t)
	defer end()
	if !ok {
		return
	}

	leader := routerLeader(t)
	if leader == -1 {
		return
	}
	leaderNic := routerVnic(leader)
	target := routerFollower(leader, 0)
	targetHp := health.HealthOf(routerVnic(target).Resources().SysConfig().LocalUuid, leaderNic.Resources())
	if targetHp == nil || targetHp.StartTime <= 1 {
		Log.Fail(t, "The target has no start time")
		return
	}
	router := map[int32]bool{int32(ServiceRouterArea): true}

	t.Run("OldRecord", func(t *testing.T) {
		defer addRouterRecord(leaderNic, strconv.Itoa(target), 1, router)()
		checkRouterTarget(target, t)
	})
	t.Run("NotThisService", func(t *testing.T) {
		newer := time.Now().Add(time.Hour).UnixMilli()
		defer addRouterRecord(leaderNic, strconv.Itoa(target), newer, map[int32]bool{0: true})()
		checkRouterTarget(target, t)
	})
	t.Run("UnknownUuid", func(t *testing.T) {
		defer addRouterRecord(leaderNic, "100", time.Now().UnixMilli(), router)()
		topo.ResetHandlers()
		source := topo.VnicByVnetNum(1, 4)
		if !setRouterSource(source, "100", t) {
			return
		}
		start := time.Now()
		resp := source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.GET, routerPb(), 20)
		elapsed := time.Since(start)
		if !isRouterError(resp, "Cannot find destination", t) {
			return
		}
		if elapsed >= 5*time.Second {
			Log.Fail(t, "The error took ", elapsed.String())
			return
		}
		resp = source.ProximityRequest(ServiceName, ServiceRouterArea, ifs.POST, routerPb(), routerTimeout)
		if !isRouterState(resp, ifs.Committed, t) {
			return
		}
		checkRouterCounts(nil, t)
	})
}

// S12: a router service with no leader returns an error, and does not handle
// the request on the node that got it.
func TestServiceRouterNoLeader(t *testing.T) {
	end, ok := startRouterTest("TestServiceRouterNoLeader", t)
	defer end()
	if !ok {
		return
	}

	source := topo.VnicByVnetNum(1, 4)
	if !setRouterSource(source, "0", t) {
		return
	}
	nics := []ifs.IVNic{routerVnic(0), routerVnic(3)}
	handlers := make([]*TestNoLeaderRouterHandler, 0)
	for _, nic := range nics {
		sla := ifs.NewServiceLevelAgreement(&TestNoLeaderRouterHandler{}, noLeaderServiceName, 0, true, nil)
		sla.SetArgs(nic.Resources().SysConfig().LocalAlias)
		h, err := nic.Resources().Services().Activate(sla, nic)
		if err != nil {
			Log.Fail(t, err.Error())
			return
		}
		handlers = append(handlers, h.(*TestNoLeaderRouterHandler))
	}

	if !WaitForCondition(func() bool {
		return len(health.Participants(noLeaderServiceName, 0, source.Resources())) == len(nics)
	}, 10, t, "The source does not see the service") {
		return
	}
	// An election takes 3 seconds, and starts again 2 seconds after Activate
	time.Sleep(8 * time.Second)
	for _, nic := range nics {
		leader := nic.Resources().Services().GetLeader(noLeaderServiceName, 0)
		if leader != "" {
			Log.Fail(t, "Expected no leader but it is ", leader)
			return
		}
	}

	for _, action := range []ifs.Action{ifs.POST, ifs.GET} {
		resp := source.ProximityRequest(noLeaderServiceName, 0, action, routerPb(), routerTimeout)
		if !isRouterError(resp, "No leader for service "+noLeaderServiceName, t) {
			return
		}
	}
	time.Sleep(200 * time.Millisecond)
	for _, h := range handlers {
		if countsOf(&h.TestServiceRouterHandler) != (routerCounts{}) {
			Log.Fail(t, h.Name(), " handled a request")
		}
	}
}
