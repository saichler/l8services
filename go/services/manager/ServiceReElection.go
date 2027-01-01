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

package manager

import (
	"github.com/saichler/l8types/go/ifs"
)

// electionRecord is what is needed to run an election again.
type electionRecord struct {
	serviceName string
	serviceArea byte
	groupName   string
	handler     ifs.IServiceHandler
	vnic        ifs.IVNic
}

// reElect runs the elections of this node again, as a new vnet link can bring
// instances that elected their own leader. Where the local instance is the leader,
// it announces itself again, so the others and the vnets get to know it.
func (this *ServiceManager) reElect() {
	localUuid := this.resources.SysConfig().LocalUuid
	announced := map[string]bool{}
	this.elections.Range(func(key, value interface{}) bool {
		record := value.(*electionRecord)
		this.triggerElections(record.serviceName, record.serviceArea, record.groupName, record.handler, record.vnic)
		group, area := this.resolveGroup(record.serviceName, record.serviceArea)
		groupKey := makeServiceKey(group, area)
		if !announced[groupKey] && this.leaderElection.IsLeader(group, area, localUuid) {
			announced[groupKey] = true
			this.leaderElection.announce(group, area, record.vnic)
		}
		return true
	})
}
