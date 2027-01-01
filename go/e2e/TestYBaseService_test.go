//go:build e2e && recovery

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
	"testing"
	"time"
)

func activateBase(t *testing.T, e *endpoint) {
	t.Helper()
	e.mustActivate(t, map[string]any{"kind": "base", "service": "base", "item": "TestProto",
		"keys": []string{"MyString"}, "voter": true})
}

func TestBaseService(t *testing.T) {
	for _, nic := range topo.service() {
		activateBase(t, nic)
	}

	time.Sleep(time.Second)
	nic := topo.vnic(1, 1)
	for i := 0; i < 10; i++ {
		nic.crud("base", 0, "post", &value{Int: int32(i), Model: true})
	}

	time.Sleep(time.Second)

	for _, nic := range topo.service() {
		if n := nic.size("base"); n != 10 {
			t.Fatal(nic.alias, " does not have 10 items ", n)
		}
	}

	time.Sleep(time.Second * 10)

	renewed := topo.vnic(2, 3)
	topo.renew(renewed)
	activateBase(t, renewed)

	time.Sleep(time.Second * 10)

	if n := renewed.size("base"); n != 10 {
		t.Fatal("recover ", renewed.alias, " does not have 10 items ", n)
	}
}
