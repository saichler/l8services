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
	"testing"
	"time"

	"github.com/saichler/l8services/go/services/base"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/testtypes"
)

// userAaaId logs in through the security provider, as the web server does,
// and returns the aaaId of the session.
func userAaaId(t *testing.T, nic ifs.IVNic) string {
	t.Helper()
	sp := nic.Resources().Security()
	auth := sp.Authenticate("admin", "admin", nic)
	if auth == nil || auth.Error != "" {
		t.Fatalf("login failed: %v", auth)
	}
	aaaId, ok := sp.ValidateToken(auth.Token, nic)
	if !ok {
		t.Fatal("the session token did not validate")
	}
	// The shallow provider (no /var/loader.so) drops the aaaId from the
	// messages it builds; this wrapper keeps it, so the request is a user's.
	nic.Resources().Set(&userMessages{ISecurityProvider: sp})
	t.Cleanup(func() { nic.Resources().Set(sp) })
	return aaaId
}

// userMessages puts the request's aaaId on the messages it builds.
type userMessages struct {
	ifs.ISecurityProvider
}

func (this *userMessages) Message(aaaId string, vnic ifs.IVNic) (*ifs.Message, error) {
	msg, err := this.ISecurityProvider.Message(aaaId, vnic)
	if msg != nil {
		msg.SetAAAId(aaaId)
	}
	return msg, err
}

func secretItem(id string) *testtypes.TestSecret {
	return &testtypes.TestSecret{SecretId: id, Name: "n", Password: "p",
		Info:    &testtypes.TestSecretSub{SubId: "i", Value: "v", Token: "t"},
		Items:   []*testtypes.TestSecretSub{{SubId: "a", Value: "va", Token: "ta"}},
		ItemMap: map[string]*testtypes.TestSecretSub{"k": {SubId: "k", Value: "vk", Token: "tk"}}}
}

func expectStripped(t *testing.T, resp ifs.IElements) {
	t.Helper()
	if resp.Error() != nil {
		t.Fatal(resp.Error())
	}
	got, ok := resp.Element().(*testtypes.TestSecret)
	if !ok {
		t.Fatalf("unexpected response %v", resp.Element())
	}
	if got.Password != "" || got.Info.Token != "" || got.Items[0].Token != "" || got.ItemMap["k"].Token != "" {
		t.Fatalf("a user's GET has a secret: %+v", got)
	}
	if got.Name != "n" || got.Info.Value != "v" || got.Items[0].Value != "va" || got.ItemMap["k"].Value != "vk" {
		t.Fatalf("a user's GET lost a plain field: %+v", got)
	}
}

func expectWhole(t *testing.T, resp ifs.IElements) {
	t.Helper()
	if resp.Error() != nil {
		t.Fatal(resp.Error())
	}
	got, ok := resp.Element().(*testtypes.TestSecret)
	if !ok || got.Password != "p" || got.Info.Token != "t" || got.Items[0].Token != "ta" || got.ItemMap["k"].Token != "tk" {
		t.Fatalf("an internal GET must keep the secrets: %v", resp.Element())
	}
}

func inspectSecret(nic ifs.IVNic) {
	nic.Resources().Introspector().Inspect(&testtypes.TestSecret{})
}

// A user's GET of a plain (non-transactional) service has the secret fields
// blank; an internal GET and the stored record keep them.
func TestSecretGet(t *testing.T) {
	defer reset("TestSecretGet")
	sc := ifs.NewServiceLevelAgreement(&base.BaseService{}, "secret", 0, true, nil)
	sc.SetServiceItem(&testtypes.TestSecret{})
	sc.SetPrimaryKeys("SecretId")
	server := topo.VnicByVnetNum(1, 2)
	client := topo.VnicByVnetNum(1, 1)
	base.Activate(sc, server)
	inspectSecret(client)

	h, _ := server.Resources().Services().ServiceHandler("secret", 0)
	h.Post(object.New(nil, secretItem("s1")), server)
	// The session reaches the other nodes through the tokens service.
	aaaId := userAaaId(t, client)
	time.Sleep(time.Second)

	dest := server.Resources().SysConfig().LocalUuid
	query := "select * from TestSecret where SecretId=s1"
	expectStripped(t, client.Request(dest, "secret", 0, ifs.GET, query, 5, aaaId))
	expectWhole(t, client.Request(dest, "secret", 0, ifs.GET, query, 5))

	local := h.Get(object.New(nil, &testtypes.TestSecret{SecretId: "s1"}), server)
	if stored, ok := local.Element().(*testtypes.TestSecret); !ok || stored.Password != "p" {
		t.Fatalf("the stored record must keep its secrets: %v", local.Element())
	}
}

// The same through a transactional service: the GET runs in a transaction on
// the leader (TransactionHandle).
func TestSecretTransactionalGet(t *testing.T) {
	defer reset("TestSecretTransactionalGet")
	sc := ifs.NewServiceLevelAgreement(&base.BaseService{}, "secrettr", 1, true, nil)
	sc.SetServiceItem(&testtypes.TestSecret{})
	sc.SetPrimaryKeys("SecretId")
	sc.SetVoter(true)
	sc.SetTransactional(true)
	for vnet := 1; vnet <= 3; vnet++ {
		base.Activate(sc, topo.VnicByVnetNum(vnet, 2))
	}
	client := topo.VnicByVnetNum(1, 1)
	inspectSecret(client)
	time.Sleep(2 * time.Second)

	resp := client.ProximityRequest("secrettr", 1, ifs.POST, secretItem("s2"), 5)
	if resp.Error() != nil {
		t.Fatal(resp.Error())
	}
	aaaId := userAaaId(t, client)
	time.Sleep(time.Second)

	query := "select * from TestSecret where SecretId=s2"
	expectStripped(t, client.ProximityRequest("secrettr", 1, ifs.GET, query, 5, aaaId))
	expectWhole(t, client.ProximityRequest("secrettr", 1, ifs.GET, query, 5))
}
