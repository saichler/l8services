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
	"strings"
	"testing"
	"time"

	"github.com/saichler/l8services/go/services/base"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
	"github.com/saichler/l8types/go/types/l8reflect"
)

const modelKeysService = "ModelKeys"

// waitFor polls cond until it holds or 10 seconds pass.
func waitFor(cond func() bool) bool {
	for i := 0; i < 100; i++ {
		if cond() {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return cond()
}

func modelKeysHandler(vnet, vnic int) *base.BaseService {
	nic := topo.VnicByVnetNum(vnet, vnic)
	h, ok := nic.Resources().Services().ServiceHandler(modelKeysService, 0)
	if !ok {
		return nil
	}
	return h.(*base.BaseService)
}

func getDecorated(vnet, vnic int, id, region string) *testtypes.TestDecorated {
	nic := topo.VnicByVnetNum(vnet, vnic)
	resp := modelKeysHandler(vnet, vnic).Get(object.New(nil, &testtypes.TestDecorated{DecoratedId: id, Region: region}), nic)
	if resp == nil || resp.Error() != nil || resp.Element() == nil {
		return nil
	}
	item, ok := resp.Element().(*testtypes.TestDecorated)
	if !ok {
		return nil
	}
	return item
}

// everyNic holds when cond holds on every vnic of the topology.
func everyNic(cond func(vnet, vnic int) bool) bool {
	return waitFor(func() bool {
		for vnet := 1; vnet <= 3; vnet++ {
			for vnic := 1; vnic <= 3; vnic++ {
				if !cond(vnet, vnic) {
					return false
				}
			}
		}
		return true
	})
}

func expectActivatePanic(t *testing.T, sla *ifs.ServiceLevelAgreement, contains string) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected the activation to panic")
		}
		if !strings.Contains(fmt.Sprint(r), contains) {
			t.Fatalf("expected a panic with %q, got %v", contains, r)
		}
	}()
	base.Activate(sla, topo.VnicByVnetNum(1, 1))
}

// A service whose SLA has no key uses the key its model declares.
func TestModelKeysService(t *testing.T) {
	defer reset("TestModelKeysService")
	sla := ifs.NewServiceLevelAgreement(&base.BaseService{}, modelKeysService, 0, true, nil)
	sla.SetServiceItem(&testtypes.TestDecorated{})
	sla.SetServiceItemList(&testtypes.TestDecoratedList{})
	sla.SetVoter(true)
	for vnet := 1; vnet <= 3; vnet++ {
		for vnic := 1; vnic <= 3; vnic++ {
			base.Activate(sla, topo.VnicByVnetNum(vnet, vnic))
		}
	}

	nic := topo.VnicByVnetNum(1, 1)
	node, ok := nic.Resources().Introspector().NodeByTypeName("TestDecorated")
	if !ok {
		t.Fatal("no node for TestDecorated")
	}
	fields, err := nic.Resources().Introspector().Decorators().Fields(node, l8reflect.L8DecoratorType_Primary)
	if err != nil || strings.Join(fields, ",") != "DecoratedId,Region" {
		t.Fatalf("expected the model's key DecoratedId,Region, got %v %v", fields, err)
	}

	// POST: the same id in two regions is two items.
	for _, region := range []string{"west", "east"} {
		item := &testtypes.TestDecorated{DecoratedId: "d1", Region: region, Name: "n-" + region, Count: 1}
		modelKeysHandler(1, 1).Post(object.New(nil, item), nic)
	}
	if !everyNic(func(vnet, vnic int) bool { return modelKeysHandler(vnet, vnic).Size() == 2 }) {
		t.Fatal("expected 2 items on every vnic")
	}

	// GET by the model's key.
	if !everyNic(func(vnet, vnic int) bool {
		item := getDecorated(vnet, vnic, "d1", "east")
		return item != nil && item.Name == "n-east"
	}) {
		t.Fatal("expected GET by key to return the east item on every vnic")
	}

	// PATCH and PUT by the model's key.
	patch := &testtypes.TestDecorated{DecoratedId: "d1", Region: "west", Count: 5}
	modelKeysHandler(2, 2).Patch(object.New(nil, patch), topo.VnicByVnetNum(2, 2))
	if !everyNic(func(vnet, vnic int) bool {
		item := getDecorated(vnet, vnic, "d1", "west")
		return item != nil && item.Count == 5 && item.Name == "n-west"
	}) {
		t.Fatal("expected the PATCH on every vnic")
	}
	put := &testtypes.TestDecorated{DecoratedId: "d1", Region: "west", Name: "renamed", Count: 7}
	modelKeysHandler(3, 3).Put(object.New(nil, put), topo.VnicByVnetNum(3, 3))
	if !everyNic(func(vnet, vnic int) bool {
		item := getDecorated(vnet, vnic, "d1", "west")
		return item != nil && item.Name == "renamed" && item.Count == 7
	}) {
		t.Fatal("expected the PUT on every vnic")
	}
	if item := getDecorated(1, 1, "d1", "east"); item == nil || item.Name != "n-east" {
		t.Fatal("expected the east item to be unchanged")
	}

	// DELETE by the model's key.
	del := &testtypes.TestDecorated{DecoratedId: "d1", Region: "west"}
	modelKeysHandler(1, 2).Delete(object.New(nil, del), topo.VnicByVnetNum(1, 2))
	if !everyNic(func(vnet, vnic int) bool { return modelKeysHandler(vnet, vnic).Size() == 1 }) {
		t.Fatal("expected 1 item on every vnic after the DELETE")
	}

	// An SLA with other keys stops the service; the same keys start.
	other := ifs.NewServiceLevelAgreement(&base.BaseService{}, "ModelKeys2", 0, true, nil)
	other.SetServiceItem(&testtypes.TestDecorated{})
	other.SetServiceItemList(&testtypes.TestDecoratedList{})
	other.SetPrimaryKeys("Name")
	expectActivatePanic(t, other, "primary key of TestDecorated is [DecoratedId Region] in the model, but [Name] in the code")
	other.SetUniqueKeys("Category")
	other.SetPrimaryKeys("DecoratedId", "Region")
	expectActivatePanic(t, other, "unique key of TestDecorated is [Name] in the model, but [Category] in the code")
	same := ifs.NewServiceLevelAgreement(&base.BaseService{}, "ModelKeys3", 0, true, nil)
	same.SetServiceItem(&testtypes.TestDecorated{})
	same.SetServiceItemList(&testtypes.TestDecoratedList{})
	same.SetPrimaryKeys("DecoratedId", "Region")
	same.SetUniqueKeys("Name")
	if _, err := base.Activate(same, nic); err != nil {
		t.Fatal(err)
	}
}

// A model and SLA without unique or non-unique keys get none (B1).
func TestModelKeysNoEmptyDecorators(t *testing.T) {
	defer reset("TestModelKeysNoEmptyDecorators")
	sla := ifs.NewServiceLevelAgreement(&base.BaseService{}, "ModelSub", 0, true, nil)
	sla.SetServiceItem(&testtypes.TestDecoratedSub{})
	nic := topo.VnicByVnetNum(1, 1)
	if _, err := base.Activate(sla, nic); err != nil {
		t.Fatal(err)
	}
	node, ok := nic.Resources().Introspector().NodeByTypeName("TestDecoratedSub")
	if !ok {
		t.Fatal("no node for TestDecoratedSub")
	}
	for _, typ := range []l8reflect.L8DecoratorType{l8reflect.L8DecoratorType_Unique, l8reflect.L8DecoratorType_NonUnique} {
		if _, ok := node.Decorators[int32(typ)]; ok {
			t.Fatalf("expected no %s decorator on TestDecoratedSub", typ)
		}
	}
	fields, err := nic.Resources().Introspector().Decorators().Fields(node, l8reflect.L8DecoratorType_Primary)
	if err != nil || strings.Join(fields, ",") != "SubId" {
		t.Fatalf("expected the model's key SubId, got %v %v", fields, err)
	}
}
