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
	"strings"
	"testing"

	"github.com/saichler/l8reflect/go/reflect/introspecting"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
	"github.com/saichler/l8types/go/types/l8api"
	"github.com/saichler/l8utils/go/utils/registry"
)

type secretResources struct {
	ifs.IResources
	introspector ifs.IIntrospector
}

func (this *secretResources) Introspector() ifs.IIntrospector { return this.introspector }

type secretVnic struct {
	ifs.IVNic
	resources ifs.IResources
}

func (this *secretVnic) Resources() ifs.IResources { return this.resources }

func newSecretVnic() ifs.IVNic {
	return &secretVnic{resources: &secretResources{introspector: introspecting.NewIntrospect(registry.NewRegistry())}}
}

func secretMsg(aaaId string) *ifs.Message {
	msg := &ifs.Message{}
	msg.SetAAAId(aaaId)
	return msg
}

func secretResp() (ifs.IElements, *testtypes.TestSecret) {
	stored := &testtypes.TestSecret{SecretId: "s1", Name: "n", Password: "p",
		Info: &testtypes.TestSecretSub{SubId: "i", Value: "v", Token: "t"}}
	meta := &l8api.L8MetaData{KeyCount: &l8api.L8Count{Counts: map[string]float64{"Total": 1}}}
	return object.NewQueryResult([]interface{}{stored}, meta), stored
}

func TestStripSecretsForUser(t *testing.T) {
	sm := &ServiceManager{}
	vnic := newSecretVnic()
	user := strings.Repeat("u", 36)
	for _, action := range []ifs.Action{ifs.GET, ifs.MapR_GET} {
		resp, stored := secretResp()
		out := sm.stripSecrets(resp, action, secretMsg(user), vnic)
		got := out.Element().(*testtypes.TestSecret)
		if got.Password != "" || got.Info.Token != "" {
			t.Fatalf("a secret is left: %+v", got)
		}
		if got.Name != "n" || got.Info.Value != "v" || got.SecretId != "s1" {
			t.Fatalf("a plain field was blanked: %+v", got)
		}
		if stored.Password != "p" || stored.Info.Token != "t" {
			t.Fatal("the stored record was changed")
		}
		if out.Metadata() == nil || out.Metadata().KeyCount.Counts["Total"] != 1 {
			t.Fatal("the metadata was lost")
		}
	}
}

func TestStripSecretsKeepsInternal(t *testing.T) {
	sm := &ServiceManager{}
	vnic := newSecretVnic()
	user := strings.Repeat("u", 36)
	cases := []struct {
		name   string
		action ifs.Action
		aaaId  string
	}{
		{"internal empty", ifs.GET, ""},
		{"internal zeros", ifs.GET, string(make([]byte, 36))},
		{"rollback copy of a write", ifs.PUT, user},
		{"post", ifs.POST, user},
	}
	for _, c := range cases {
		resp, _ := secretResp()
		if out := sm.stripSecrets(resp, c.action, secretMsg(c.aaaId), vnic); out != resp {
			t.Fatalf("%s: the response must be returned as is", c.name)
		}
	}
	plain := object.New(nil, &testtypes.TestOperational{OperationalId: "1"})
	if out := sm.stripSecrets(plain, ifs.GET, secretMsg(user), vnic); out != plain {
		t.Fatal("a type without secrets must be returned as is")
	}
	if sm.stripSecrets(nil, ifs.GET, secretMsg(user), vnic) != nil {
		t.Fatal("nil")
	}
}
