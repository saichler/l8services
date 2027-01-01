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
	"slices"
	"testing"
	"time"
)

const secretQuery = "select * from TestSecret where SecretId="

// userAaaId logs in on the node. The node's messages then carry the session
// until the test ends.
func userAaaId(t *testing.T, nic *endpoint) string {
	t.Helper()
	aaaId := ""
	if err := nic.call("POST", "/login", nil, nil, &aaaId); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nic.must("POST", "/logout", nil, nil, nil) })
	return aaaId
}

func expectStripped(t *testing.T, r result) {
	t.Helper()
	if r.Error != "" {
		t.Fatal(r.Error)
	}
	got := r.first()
	if got.Type != "TestSecret" {
		t.Fatal("unexpected response ", got.Type)
	}
	if !slices.Equal(got.Secret, []string{"", "", "", ""}) {
		t.Fatal("a user's GET has a secret: ", got.Secret)
	}
	if !slices.Equal(got.Plain, []string{"n", "v", "va", "vk"}) {
		t.Fatal("a user's GET lost a plain field: ", got.Plain)
	}
}

func expectWhole(t *testing.T, r result) {
	t.Helper()
	if r.Error != "" {
		t.Fatal(r.Error)
	}
	if !slices.Equal(r.first().Secret, []string{"p", "t", "ta", "tk"}) {
		t.Fatal("an internal GET must keep the secrets: ", r.first().Secret)
	}
}

func secretItem(id string) *value { return &value{Type: "TestSecret", Text: id, Model: true} }

// A user's GET of a plain (non-transactional) service has the secret fields
// blank; an internal GET and the stored record keep them.
func TestSecretGet(t *testing.T) {
	defer topo.reset()
	server := topo.vnic(1, 2)
	client := topo.vnic(1, 1)
	server.mustActivate(t, map[string]any{"kind": "base", "service": "secret", "item": "TestSecret",
		"keys": []string{"SecretId"}})
	client.must("POST", "/inspect", nil, nil, nil)

	server.crud("secret", 0, "post", secretItem("s1"))
	// The session reaches the other nodes through the tokens service.
	aaaId := userAaaId(t, client)
	time.Sleep(time.Second)

	get := requestSpec{Mode: "request", Destination: server.uuid, Service: "secret", Action: actionGet,
		Query: secretQuery + "s1", Timeout: 5}
	user := get
	user.AaaId = aaaId
	expectStripped(t, client.request(user))
	expectWhole(t, client.request(get))

	stored := server.crud("secret", 0, "get", &value{Type: "TestSecret", Text: "s1"})
	if s := stored.first().Secret; len(s) == 0 || s[0] != "p" {
		t.Fatal("the stored record must keep its secrets: ", s)
	}
}

// The same through a transactional service: the GET runs in a transaction on
// the leader (TransactionHandle).
func TestSecretTransactionalGet(t *testing.T) {
	defer topo.reset()
	for v := 1; v <= vnetCount; v++ {
		topo.vnic(v, 2).mustActivate(t, map[string]any{"kind": "base", "service": "secrettr", "area": 1,
			"item": "TestSecret", "keys": []string{"SecretId"}, "voter": true, "transactional": true})
	}
	client := topo.vnic(1, 1)
	client.must("POST", "/inspect", nil, nil, nil)
	time.Sleep(2 * time.Second)

	post := requestSpec{Mode: "proximity", Service: "secrettr", Area: 1, Action: actionPost,
		Value: secretItem("s2"), Timeout: 5}
	if r := client.request(post); r.Error != "" {
		t.Fatal(r.Error)
	}
	aaaId := userAaaId(t, client)
	time.Sleep(time.Second)

	get := requestSpec{Mode: "proximity", Service: "secrettr", Area: 1, Action: actionGet,
		Query: secretQuery + "s2", Timeout: 5}
	user := get
	user.AaaId = aaaId
	expectStripped(t, client.request(user))
	expectWhole(t, client.request(get))
}
