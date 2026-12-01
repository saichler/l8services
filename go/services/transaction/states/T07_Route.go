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

package states

import (
	"errors"
	"strconv"

	"github.com/saichler/l8bus/go/overlay/health"
	"github.com/saichler/l8bus/go/overlay/protocol"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/types/l8health"
	"github.com/saichler/l8types/go/types/l8services"
)

// IsServiceRouter reports whether a service is in service router mode:
// transactions on, replication off and a replication count of 1. In this mode
// the leader forwards each request to the replica with the same number as the
// source of the request.
func IsServiceRouter(h ifs.IServiceHandler) bool {
	if h == nil {
		return false
	}
	config := h.TransactionConfig()
	return config != nil && !config.Replication() && config.ReplicationCount() == 1
}

// isRouted reports whether the service of the message is in service router mode.
func isRouted(msg *ifs.Message, nic ifs.IVNic) bool {
	h, ok := nic.Resources().Services().ServiceHandler(msg.ServiceName(), msg.ServiceArea())
	return ok && IsServiceRouter(h)
}

// setSourceReplica saves the replica number of the source in the message. It must
// run before the message is forwarded, because Forward changes the source.
func setSourceReplica(msg *ifs.Message, nic ifs.IVNic) error {
	hp := health.HealthOf(msg.Source(), nic.Resources())
	if hp == nil || hp.Replica == "" {
		return errors.New("Source " + msg.Source() + " has no replica number")
	}
	replica, err := strconv.ParseUint(hp.Replica, 10, 8)
	if err != nil {
		return errors.New("Source " + msg.Source() + " has an invalid replica number '" + hp.Replica + "'")
	}
	msg.SetTr_Replica(byte(replica))
	return nil
}

// route runs on the leader. It forwards the request to the replica with the
// same number as the source.
func (this *ServiceTransactions) route(msg *ifs.Message) ifs.IElements {
	local := this.nic.Resources().SysConfig().LocalUuid
	if this.nic.Resources().Services().GetLeader(msg.ServiceName(), msg.ServiceArea()) != local {
		return this.routeFailed(msg, "A non leader has got the message")
	}
	target, err := this.routeTarget(msg)
	if err != nil {
		return this.routeFailed(msg, err.Error())
	}
	forward := msg.Clone()
	// Running tells the target to handle the request and not route it again.
	forward.SetTr_State(ifs.Running)
	if msg.Action() == ifs.GET {
		return this.nic.Forward(forward, target)
	}
	// Committed means sent to the replica; forwardWrite logs its result.
	go this.forwardWrite(forward, target)
	msg.SetTr_State(ifs.Committed)
	return L8TransactionFor(msg)
}

// routeTarget returns the participant that runs this service and has the
// replica number in the message. An old health record can cause more than one
// match, so it returns the one that started last. It never returns a node with
// another replica number.
func (this *ServiceTransactions) routeTarget(msg *ifs.Message) (string, error) {
	resources := this.nic.Resources()
	replica := strconv.Itoa(int(msg.Tr_Replica()))
	target := ""
	startTime := int64(0)
	for uuid := range resources.Services().GetParticipants(msg.ServiceName(), msg.ServiceArea()) {
		hp := health.HealthOf(uuid, resources)
		if hp == nil || hp.Replica != replica || !runsService(hp, msg) {
			continue
		}
		if target == "" || hp.StartTime > startTime {
			target = uuid
			startTime = hp.StartTime
		}
	}
	if target == "" {
		return "", errors.New("No replica " + replica + " for service " + msg.ServiceName() +
			" area " + strconv.Itoa(int(msg.ServiceArea())))
	}
	return target, nil
}

// runsService reports whether a node runs the service of the message. A
// participant might not, because participants are kept per service group.
func runsService(hp *l8health.L8Health, msg *ifs.Message) bool {
	if hp.Services == nil {
		return false
	}
	areas, ok := hp.Services.ServiceToAreas[msg.ServiceName()]
	return ok && areas != nil && areas.Areas[int32(msg.ServiceArea())]
}

// forwardWrite forwards a write to its replica and logs an error if it fails.
// The source already has Committed, so it does not get the error.
func (this *ServiceTransactions) forwardWrite(msg *ifs.Message, target string) {
	resp := this.nic.Forward(msg, target)
	errMsg := ""
	if resp == nil {
		errMsg = "no response"
	} else if resp.Error() != nil {
		errMsg = resp.Error().Error()
	} else if tr, ok := resp.Element().(*l8services.L8Transaction); ok && tr.State == int32(ifs.Failed) {
		errMsg = tr.ErrMsg
	}
	if errMsg != "" {
		this.nic.Resources().Logger().Error("T07_Route.forwardWrite: ", msg.Tr_Id(), " service ", msg.ServiceName(),
			" area ", int(msg.ServiceArea()), " replica ", int(msg.Tr_Replica()), " node ", target, ": ", errMsg)
	}
}

// handleRouted runs on the target. It handles the request on this node only,
// with no pre-commit, rollback or cleanup. It returns the data for a GET, or
// the transaction state for a write.
func (this *ServiceTransactions) handleRouted(msg *ifs.Message) ifs.IElements {
	pb, err := protocol.ElementsOf(msg, this.nic.Resources())
	if err != nil {
		return this.routeFailed(msg, "Protocol Error: "+err.Error())
	}
	resp := this.nic.Resources().Services().TransactionHandle(pb, msg.Action(), msg, this.nic)
	if resp.Error() != nil {
		return this.routeFailed(msg, "Handle Error: "+resp.Error().Error())
	}
	if msg.Action() == ifs.GET {
		return resp
	}
	msg.SetTr_State(ifs.Committed)
	return L8TransactionFor(msg)
}

// routeFailed logs the error and returns it: as an error for a GET, so it is
// not read as "no data", or as a Failed transaction for a write.
func (this *ServiceTransactions) routeFailed(msg *ifs.Message, errMsg string) ifs.IElements {
	errMsg = "T07_Route: " + msg.Tr_Id() + " " + errMsg
	this.nic.Resources().Logger().Error(errMsg)
	if msg.Action() == ifs.GET {
		return object.NewError(errMsg)
	}
	msg.SetTr_State(ifs.Failed)
	msg.SetTr_ErrMsg(errMsg)
	return L8TransactionFor(msg)
}
