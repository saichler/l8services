//go:build e2e && functional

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

func doAsyncTransaction(t *testing.T, vnic *endpoint, expected int) bool {
	t.Helper()
	r := vnic.request(requestSpec{Mode: "proximity-async", Service: serviceName, Area: transactionArea,
		Action: actionPost, Value: testValue()})
	if r.Error != "" {
		t.Error(r.Error)
		return false
	}
	time.Sleep(time.Second)
	return trPosts(t, expected)
}

func TestAsyncTransaction(t *testing.T) {
	defer topo.reset()
	_ = doAsyncTransaction(t, topo.vnic(2, 2), 1) &&
		doAsyncTransaction(t, topo.vnic(2, 2), 2) &&
		doAsyncTransaction(t, topo.vnic(1, 1), 3)
}
