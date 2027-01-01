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

// The unit tests that need no topology of their own run unchanged, from the test
// binaries of the node image. Each e2e test reports the result of its original.

import (
	"strings"
	"sync"
	"testing"
)

type unitResult struct {
	Status string   `json:"status"`
	Output []string `json:"output"`
}

type unitBinary struct {
	name    string
	tests   []string
	once    sync.Once
	results map[string]*unitResult
	err     error
}

// check runs all the tests of the binary on the first call, and fails t with the
// output of the unit test of the same name if that did not pass.
func (this *unitBinary) check(t *testing.T) {
	t.Helper()
	this.once.Do(func() {
		in := map[string]any{"binary": this.name, "tests": this.tests}
		this.err = topo.vnic(1, 4).call("POST", "/unit", nil, in, &this.results)
	})
	if this.err != nil {
		t.Fatal(this.err)
	}
	result, ok := this.results[t.Name()]
	if !ok {
		whole := this.results[""]
		t.Fatalf("the unit test did not run: %s\n%s", whole.Status, strings.Join(whole.Output, "\n"))
	}
	switch result.Status {
	case "PASS":
	case "SKIP":
		t.Skip(strings.Join(result.Output, "\n"))
	default:
		t.Fatal("the unit test failed:\n" + strings.Join(result.Output, "\n"))
	}
}

var testsUnit = &unitBinary{name: "tests", tests: []string{
	"TestCacheListener",
	"TestSubStructProperty",
	"TestDCacheWebSocketNotifier",
	"TestDCacheNoWebSocketNotifier",
	"TestDCacheBasicPost",
	"TestDCacheBasicGet",
	"TestDCacheGetNonExistent",
	"TestDCachePut",
	"TestDCachePatch",
	"TestDCacheDelete",
	"TestDCacheCloning",
	"TestDCacheMultipleItems",
	"TestDCacheConcurrentAccess",
	"TestDCacheNotifications",
	"TestDCacheNilInputs",
	"TestDCacheInitialElements",
	"TestDCacheStressTest",
	"TestServiceRouterReplicaOf",
}}

var managerUnit = &unitBinary{name: "manager", tests: []string{
	"TestStripSecretsForUser",
	"TestStripSecretsKeepsInternal",
}}
