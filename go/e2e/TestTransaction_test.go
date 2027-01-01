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
	"sync"
	"testing"
)

func testValue() *value { return &value{Text: "test"} }

func doTransaction(t *testing.T, action int, vnic *endpoint, expected int, failure bool) bool {
	t.Helper()
	r := vnic.proximity(transactionArea, action, testValue(), 5)
	if r.Error != "" {
		t.Error(r.Error)
		return false
	}
	if r.State != stateCommitted && failure {
		t.Error("transaction state is not commited, ", expected, " ", r.State, " ", r.ErrMsg)
		return false
	}
	return action != actionPost || !failure || trPosts(t, expected)
}

// trPosts checks the POSTs of every instance of the transaction service.
func trPosts(t *testing.T, expected int) bool {
	t.Helper()
	for _, e := range topo.service() {
		if n := e.counters(serviceName, transactionArea).Post; n != expected {
			t.Error(e.alias, " Expected post to be ", expected, " but it is ", n)
			return false
		}
	}
	return true
}

func TestTransaction(t *testing.T) {
	defer topo.reset()
	eg2_2 := topo.vnic(2, 2)
	eg1_1 := topo.vnic(1, 1)

	leader1, _ := eg2_2.services(serviceName, transactionArea)
	leader2, _ := eg1_1.services(serviceName, transactionArea)
	if leader1 == "" || leader2 != leader1 {
		t.Fatal("Leader is blank or diff '", leader1, "-", leader2, "'")
	}

	_ = doTransaction(t, actionPost, eg2_2, 1, true) &&
		doTransaction(t, actionPost, eg2_2, 2, true) &&
		doTransaction(t, actionPost, eg1_1, 3, true)
}

func TestTransactionPut(t *testing.T) {
	defer topo.reset()
	if !doTransaction(t, actionPut, topo.vnic(3, 2), 1, true) {
		return
	}
	if topo.vnic(1, 3).counters(serviceName, transactionArea).Put != 1 {
		t.Error("Expected 1 put")
	}
}

func TestTransactionGet(t *testing.T) {
	defer topo.reset()
	if r := topo.vnic(3, 1).proximity(transactionArea, actionGet, testValue(), 15); r.Error != "" {
		t.Fatal(r.Error)
	}
	gets := 0
	for _, e := range topo.service() {
		gets += e.counters(serviceName, transactionArea).Get
	}
	if gets != 1 {
		t.Error("Expected 1 get ", gets)
	}
}

func TestTransactionPutRollback(t *testing.T) {
	defer topo.reset()
	topo.vnic(2, 1).setHandler(transactionArea, true, 0)

	if !doTransaction(t, actionPut, topo.vnic(3, 1), 1, false) {
		return
	}
	//2 put, one for the commit and 1 for the rollback
	if n := topo.vnic(1, 2).counters(serviceName, transactionArea).Put; n != 2 {
		t.Error("Expected 2 put ", n)
	}
}

func TestParallel(t *testing.T) {
	defer topo.reset()
	mtx := sync.Mutex{}
	post, get := 0, 0
	wg := sync.WaitGroup{}
	run := func(vnic *endpoint, action int) {
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := vnic.proximity(transactionArea, action, testValue(), 5)
				mtx.Lock()
				defer mtx.Unlock()
				if r.IsTransaction && r.State == stateCommitted {
					post++
				}
				if action == actionGet && r.Error == "" && r.first().Type == "TestProto" {
					get++
				}
			}()
		}
	}
	run(topo.vnic(3, 3), actionPost)
	run(topo.vnic(2, 2), actionPost)
	run(topo.vnic(3, 3), actionGet)
	run(topo.vnic(1, 1), actionGet)
	wg.Wait()

	if post != 100 {
		t.Error("expected 100 successful transactions: ", post)
	}
	if get != 100 {
		t.Error("expected 100 successful gets: ", get)
	}
}

func TestTransactionRollback(t *testing.T) {
	defer topo.reset()
	topo.vnic(1, 3).setHandler(transactionArea, true, 0)
	eg1_2 := topo.vnic(1, 2)
	for i := 1; i <= 3; i++ {
		if !doTransaction(t, actionPost, eg1_2, i, false) {
			return
		}
	}

	dels := 0
	for _, e := range topo.service() {
		dels += e.counters(serviceName, transactionArea).Delete
	}
	//Why 24? 9 services times 3 posts, each with 1 error = 27-3 = 24
	if dels != 24 {
		t.Error("Expected a rollback on 24 ", dels)
	}
}
