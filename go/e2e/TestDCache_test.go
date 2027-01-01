//go:build e2e && local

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

import "testing"

func TestDCacheBasicPost(t *testing.T) { testsUnit.check(t) }

func TestDCacheBasicGet(t *testing.T) { testsUnit.check(t) }

func TestDCacheGetNonExistent(t *testing.T) { testsUnit.check(t) }

func TestDCachePut(t *testing.T) { testsUnit.check(t) }

func TestDCachePatch(t *testing.T) { testsUnit.check(t) }

func TestDCacheDelete(t *testing.T) { testsUnit.check(t) }

func TestDCacheCloning(t *testing.T) { testsUnit.check(t) }

func TestDCacheMultipleItems(t *testing.T) { testsUnit.check(t) }

func TestDCacheConcurrentAccess(t *testing.T) { testsUnit.check(t) }

func TestDCacheNotifications(t *testing.T) { testsUnit.check(t) }

func TestDCacheNilInputs(t *testing.T) { testsUnit.check(t) }

func TestDCacheInitialElements(t *testing.T) { testsUnit.check(t) }

func TestDCacheStressTest(t *testing.T) { testsUnit.check(t) }
