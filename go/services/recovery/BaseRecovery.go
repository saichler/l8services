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

// Package recovery provides data recovery and synchronization functionality
// for Layer 8 services. It ensures data consistency across distributed nodes
// by copying the service data of a running instance when a node starts.
package recovery

import (
	"time"

	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8utils/go/utils/strings"
)

// RecoveryCheck initiates the recovery process for a service after a brief delay,
// which leaves time for the election. This is called automatically when a
// service is activated.
func RecoveryCheck(serviceName string, serviceArea byte, modelType string, nic ifs.IVNic) {
	time.Sleep(time.Second * 5)
	Sync(serviceName, serviceArea, modelType, nic)
}

// Sync copies the service data of another instance into the local cache. It
// fetches the data in pages of 500 elements and posts them to the local service
// handler, until there is no more data.
func Sync(serviceName string, serviceArea byte, modelType string, nic ifs.IVNic) {
	if nic.IsVnet() {
		return
	}
	source := sourceOf(serviceName, serviceArea, nic)
	if source == "" {
		return
	}
	handler, ok := nic.Resources().Services().ServiceHandler(serviceName, serviceArea)
	if !ok {
		nic.Resources().Logger().Error("Sync: ", serviceName, " area ", serviceArea, " is not active")
		return
	}

	gsql := "select * from " + modelType + " limit 500 page "
	for i := 0; i <= 5000; i++ {
		qr := strings.New(gsql, i).String()
		resp := nic.Request(source, serviceName, serviceArea, ifs.GET, qr, 15)
		if resp == nil {
			nic.Resources().Logger().Error("Sync: ", serviceName, " area ", serviceArea, " nil Response for page ", i)
			break
		}
		if resp.Error() != nil {
			nic.Resources().Logger().Error("Sync: ", serviceName, " area ", serviceArea,
				" error Response for page ", i, " ", resp.Error())
			break
		}
		if resp.Element() == nil {
			break
		}
		resp = object.NewNotify(resp.Elements())
		handler.Post(resp, nic)
	}
}

// sourceOf returns the instance to copy from: the leader or, when this instance
// took over as the leader as it joined, another participant. It returns "" when
// there is no other instance, or no leader.
func sourceOf(serviceName string, serviceArea byte, nic ifs.IVNic) string {
	services := nic.Resources().Services()
	leader := ""
	for i := 0; i < 30 && leader == ""; i++ {
		leader = services.GetLeader(serviceName, serviceArea)
		if leader == "" {
			time.Sleep(time.Second)
		}
	}
	if leader == "" {
		nic.Resources().Logger().Error("Sync: ", serviceName, " area ", serviceArea, " has no leader")
		return ""
	}
	local := nic.Resources().SysConfig().LocalUuid
	if leader != local {
		return leader
	}
	for uuid := range services.GetParticipants(serviceName, serviceArea) {
		if uuid != local {
			return uuid
		}
	}
	return ""
}
