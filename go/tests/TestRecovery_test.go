//go:build unit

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
	"sort"
	"testing"

	"github.com/saichler/l8services/go/services/base"
	"github.com/saichler/l8srlz/go/serialize/object"
	. "github.com/saichler/l8test/go/infra/t_resources"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
)

const (
	// More than two of the 500 item pages that recovery reads
	recoveryItems   = 1100
	recoveryService = "recover"
)

func recoveryKey(i int) string { return fmt.Sprintf("recover-%04d", i) }

// recoveryHolds tells whether the instance has all the items, unchanged.
func recoveryHolds(nic ifs.IVNic) bool {
	h, ok := nic.Resources().Services().ServiceHandler(recoveryService, 0)
	if !ok || h.(*base.BaseService).Size() != recoveryItems {
		return false
	}
	for i := 0; i < recoveryItems; i++ {
		resp := h.Get(object.New(nil, &testtypes.TestProto{MyString: recoveryKey(i)}), nic)
		item, ok := resp.Element().(*testtypes.TestProto)
		if !ok || item.MyInt32 != int32(i) {
			return false
		}
	}
	return true
}

// TestRecoveryOfJoiningInstance checks that an instance that starts after the data
// was written gets all of it, both when it follows the leader and when it takes
// over as the leader.
func TestRecoveryOfJoiningInstance(t *testing.T) {
	sla := ifs.NewServiceLevelAgreement(&base.BaseService{}, recoveryService, 0, true, nil)
	sla.SetServiceItem(&testtypes.TestProto{})
	sla.SetServiceItemList(&testtypes.TestProtoList{})
	sla.SetPrimaryKeys("MyString")
	sla.SetVoter(true)

	// The highest uuid wins an election, so the order says who will lead
	nics := []ifs.IVNic{}
	for vnet := 1; vnet <= 3; vnet++ {
		for vnic := 1; vnic <= 3; vnic++ {
			nics = append(nics, topo.VnicByVnetNum(vnet, vnic))
		}
	}
	sort.Slice(nics, func(i, j int) bool {
		return nics[i].Resources().SysConfig().LocalUuid < nics[j].Resources().SysConfig().LocalUuid
	})
	first, second, lowest, highest := nics[3], nics[4], nics[0], nics[8]

	for _, nic := range []ifs.IVNic{first, second} {
		base.Activate(sla, nic)
	}
	elected := func() bool {
		for _, nic := range []ifs.IVNic{first, second} {
			if nic.Resources().Services().GetLeader(recoveryService, 0) != second.Resources().SysConfig().LocalUuid {
				return false
			}
		}
		return true
	}
	if !WaitForCondition(elected, 10, t, "the service has no leader") {
		return
	}

	h, _ := first.Resources().Services().ServiceHandler(recoveryService, 0)
	for i := 0; i < recoveryItems; i++ {
		h.Post(object.New(nil, &testtypes.TestProto{MyString: recoveryKey(i), MyInt32: int32(i)}), first)
	}
	written := func() bool { return recoveryHolds(first) && recoveryHolds(second) }
	if !WaitForCondition(written, 30, t, "the items did not reach both instances") {
		return
	}

	for _, joining := range []struct {
		name string
		nic  ifs.IVNic
	}{{"follower", lowest}, {"leader", highest}} {
		base.Activate(sla, joining.nic)
		recovered := func() bool { return recoveryHolds(joining.nic) }
		if !WaitForCondition(recovered, 30, t, "the joining "+joining.name+" did not get all the items") {
			h, _ := joining.nic.Resources().Services().ServiceHandler(recoveryService, 0)
			t.Log("it has ", h.(*base.BaseService).Size(), " of ", recoveryItems)
			return
		}
	}
}
