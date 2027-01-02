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
	"strconv"
	"testing"
	"time"

	"github.com/saichler/l8bus/go/overlay/health"
	"github.com/saichler/l8bus/go/overlay/vnet"
	"github.com/saichler/l8bus/go/overlay/vnic"
	"github.com/saichler/l8test/go/infra/t_resources"
	"github.com/saichler/l8types/go/ifs"
)

// TestHealthOfLateLinkedVnets links 3 vnets after their vnics announced their
// replica numbers. Every vnet must then know the alias and replica of all of them.
func TestHealthOfLateLinkedVnets(t *testing.T) {
	ports := []int{23000, 33000, 43000}
	vnets := []*vnet.VNet{}
	vnics := []*vnic.VirtualNetworkInterface{}
	defer func() {
		for _, nic := range vnics {
			nic.Shutdown()
		}
		for _, net := range vnets {
			net.Shutdown()
		}
	}()
	for i, port := range ports {
		res, _ := t_resources.CreateResources(port, -1, ifs.Info_Level)
		net := vnet.NewVNet(res)
		net.Start()
		vnets = append(vnets, net)
		res, _ = t_resources.CreateResources(port, 1, ifs.Info_Level)
		res.SysConfig().Replica = strconv.Itoa(i)
		// The replica number travels with the keep-alive
		res.SysConfig().KeepAliveIntervalSeconds = 1
		nic := vnic.NewVirtualNetworkInterface(res, nil)
		nic.Start()
		nic.WaitForConnection()
		vnics = append(vnics, nic)
	}
	within5s := func(cond func() bool, failure string) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); !cond(); time.Sleep(100 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(failure)
			}
		}
	}
	knows := func(net *vnet.VNet, i int) bool {
		config := vnics[i].Resources().SysConfig()
		hp := health.HealthOf(config.LocalUuid, net.Resources())
		return hp != nil && hp.Replica == strconv.Itoa(i) && hp.Alias == config.LocalAlias
	}
	// Each vnet has the record of its own vnic before the vnets link
	within5s(func() bool { return knows(vnets[0], 0) && knows(vnets[1], 1) && knows(vnets[2], 2) },
		"a vnet does not have the replica of its own vnic")

	for i := range vnets {
		for j := i + 1; j < len(vnets); j++ {
			if err := vnets[i].ConnectNetworks("127.0.0.1", uint32(ports[j])); err != nil {
				t.Fatal("connect vnets: ", err)
			}
		}
	}
	within5s(func() bool {
		for _, net := range vnets {
			for i := range vnics {
				if !knows(net, i) {
					return false
				}
			}
		}
		return true
	}, "a linked vnet does not have the alias and replica of all the vnics")
}
