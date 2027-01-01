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
	"net/url"
	"strings"
	"testing"
	"time"
)

const modelKeysService = "ModelKeys"

type decoratorsOf struct {
	Found     bool   `json:"found"`
	Primary   string `json:"primary"`
	Unique    bool   `json:"unique"`
	NonUnique bool   `json:"nonUnique"`
}

func keysOf(nic *endpoint, typeName string) decoratorsOf {
	out := decoratorsOf{}
	nic.must("GET", "/decorators", url.Values{"type": {typeName}}, nil, &out)
	return out
}

func decorated(id, region string) *value {
	return &value{Type: "TestDecorated", Text: id, Region: region}
}

func getDecorated(nic *endpoint, id, region string) *value {
	r := nic.crud(modelKeysService, 0, "get", decorated(id, region))
	if r.Error != "" || r.first().Type != "TestDecorated" {
		return nil
	}
	return r.first()
}

// everyNic holds when cond holds on every vnic of the topology.
func everyNic(cond func(nic *endpoint) bool) bool {
	return waitFor(10*time.Second, func() bool {
		for _, nic := range topo.service() {
			if !cond(nic) {
				return false
			}
		}
		return true
	})
}

func modelKeysSpec(service string, more map[string]any) map[string]any {
	spec := map[string]any{"kind": "base", "service": service, "item": "TestDecorated"}
	for k, v := range more {
		spec[k] = v
	}
	return spec
}

func expectActivatePanic(t *testing.T, spec map[string]any, contains string) {
	t.Helper()
	if err := topo.vnic(1, 1).activate(spec); !strings.HasPrefix(err, "panic: ") || !strings.Contains(err, contains) {
		t.Fatalf("expected a panic with %q, got %q", contains, err)
	}
}

// A service whose SLA has no key uses the key its model declares.
func TestModelKeysService(t *testing.T) {
	defer topo.reset()
	for _, nic := range topo.service() {
		nic.mustActivate(t, modelKeysSpec(modelKeysService, map[string]any{"voter": true}))
	}

	nic := topo.vnic(1, 1)
	keys := keysOf(nic, "TestDecorated")
	if !keys.Found {
		t.Fatal("no node for TestDecorated")
	}
	if keys.Primary != "DecoratedId,Region" {
		t.Fatalf("expected the model's key DecoratedId,Region, got %s", keys.Primary)
	}

	// POST: the same id in two regions is two items.
	for _, region := range []string{"west", "east"} {
		item := decorated("d1", region)
		item.Name, item.Count = "n-"+region, 1
		nic.crud(modelKeysService, 0, "post", item)
	}
	if !everyNic(func(nic *endpoint) bool { return nic.size(modelKeysService) == 2 }) {
		t.Fatal("expected 2 items on every vnic")
	}

	// GET by the model's key.
	if !everyNic(func(nic *endpoint) bool {
		item := getDecorated(nic, "d1", "east")
		return item != nil && item.Name == "n-east"
	}) {
		t.Fatal("expected GET by key to return the east item on every vnic")
	}

	// PATCH and PUT by the model's key.
	patch := decorated("d1", "west")
	patch.Count = 5
	topo.vnic(2, 2).crud(modelKeysService, 0, "patch", patch)
	if !everyNic(func(nic *endpoint) bool {
		item := getDecorated(nic, "d1", "west")
		return item != nil && item.Count == 5 && item.Name == "n-west"
	}) {
		t.Fatal("expected the PATCH on every vnic")
	}
	put := decorated("d1", "west")
	put.Name, put.Count = "renamed", 7
	topo.vnic(3, 3).crud(modelKeysService, 0, "put", put)
	if !everyNic(func(nic *endpoint) bool {
		item := getDecorated(nic, "d1", "west")
		return item != nil && item.Name == "renamed" && item.Count == 7
	}) {
		t.Fatal("expected the PUT on every vnic")
	}
	if item := getDecorated(nic, "d1", "east"); item == nil || item.Name != "n-east" {
		t.Fatal("expected the east item to be unchanged")
	}

	// DELETE by the model's key.
	topo.vnic(1, 2).crud(modelKeysService, 0, "delete", decorated("d1", "west"))
	if !everyNic(func(nic *endpoint) bool { return nic.size(modelKeysService) == 1 }) {
		t.Fatal("expected 1 item on every vnic after the DELETE")
	}

	// An SLA with other keys stops the service; the same keys start.
	expectActivatePanic(t, modelKeysSpec("ModelKeys2", map[string]any{"keys": []string{"Name"}}),
		"primary key of TestDecorated is [DecoratedId Region] in the model, but [Name] in the code")
	expectActivatePanic(t, modelKeysSpec("ModelKeys2", map[string]any{
		"keys": []string{"DecoratedId", "Region"}, "unique": []string{"Category"}}),
		"unique key of TestDecorated is [Name] in the model, but [Category] in the code")
	nic.mustActivate(t, modelKeysSpec("ModelKeys3", map[string]any{
		"keys": []string{"DecoratedId", "Region"}, "unique": []string{"Name"}}))
}

// A model and SLA without unique or non-unique keys get none (B1).
func TestModelKeysNoEmptyDecorators(t *testing.T) {
	defer topo.reset()
	nic := topo.vnic(1, 1)
	nic.mustActivate(t, map[string]any{"kind": "base", "service": "ModelSub", "item": "TestDecoratedSub"})
	keys := keysOf(nic, "TestDecoratedSub")
	if !keys.Found {
		t.Fatal("no node for TestDecoratedSub")
	}
	if keys.Unique || keys.NonUnique {
		t.Fatal("expected no unique or non-unique decorator on TestDecoratedSub")
	}
	if keys.Primary != "SubId" {
		t.Fatalf("expected the model's key SubId, got %s", keys.Primary)
	}
}
