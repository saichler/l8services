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

// The client of the control API that the vnet and node pods serve.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"
)

// Actions and transaction states of ifs
const (
	actionPost    = 1
	actionPut     = 2
	actionPatch   = 3
	actionDelete  = 4
	actionGet     = 5
	actionMapRGet = 25

	stateCommitted = 4
	stateFailed    = 6
)

const (
	serviceName = "Tests"
	// Areas of the Tests service
	baseArea        = byte(0)
	transactionArea = byte(1)
	replicationArea = byte(2)
	routerArea      = byte(3)
)

var httpClient = &http.Client{Timeout: 10 * time.Minute}

// endpoint is a vnet or a vnic inside a pod.
type endpoint struct {
	url string // control API of the pod
	on  string // name of an extra endpoint; empty for the pod's own
	ip  string // IP of the pod's worker node

	alias string
	uuid  string
}

type info struct {
	Alias    string `json:"alias"`
	Uuid     string `json:"uuid"`
	External int    `json:"external"`
	Local    int    `json:"local"`
}

type healthRecord struct {
	Uuid      string          `json:"uuid"`
	Alias     string          `json:"alias"`
	Replica   string          `json:"replica"`
	StartTime int64           `json:"startTime"`
	Services  map[string]bool `json:"services"`
}

type counters struct {
	Name   string `json:"name"`
	Post   int    `json:"post"`
	Put    int    `json:"put"`
	Patch  int    `json:"patch"`
	Get    int    `json:"get"`
	Delete int    `json:"delete"`
	Failed int    `json:"failed"`
}

type value struct {
	Type   string   `json:"type,omitempty"`
	Text   string   `json:"text,omitempty"`
	Int    int32    `json:"int,omitempty"`
	Region string   `json:"region,omitempty"`
	Name   string   `json:"name,omitempty"`
	Count  int32    `json:"count,omitempty"`
	Model  bool     `json:"model,omitempty"`
	Plain  []string `json:"plain,omitempty"`
	Secret []string `json:"secret,omitempty"`
}

type requestSpec struct {
	Mode        string `json:"mode"`
	Destination string `json:"destination,omitempty"`
	Service     string `json:"service"`
	Area        byte   `json:"area"`
	Action      int    `json:"action"`
	Value       *value `json:"value,omitempty"`
	Query       string `json:"query,omitempty"`
	AaaId       string `json:"aaaId,omitempty"`
	Timeout     int    `json:"timeout,omitempty"`
}

type result struct {
	Error         string   `json:"error"`
	IsTransaction bool     `json:"isTransaction"`
	State         int32    `json:"state"`
	ErrMsg        string   `json:"errMsg"`
	Values        []*value `json:"values"`
}

// first returns the element of a reply with one, or an empty one.
func (this result) first() *value {
	if len(this.Values) == 0 {
		return &value{}
	}
	return this.Values[0]
}

func (this *endpoint) call(method, path string, query url.Values, in, out any) error {
	if query == nil {
		query = url.Values{}
	}
	if this.on != "" {
		query.Set("on", this.on)
	}
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, this.url+path+"?"+query.Encode(), body)
	if err != nil {
		return err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s of %s: %s: %s", method, path, this.alias, resp.Status, bytes.TrimSpace(data))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

// must panics on an API failure: the cluster is broken, and no result is valid.
func (this *endpoint) must(method, path string, query url.Values, in, out any) {
	if err := this.call(method, path, query, in, out); err != nil {
		panic(err)
	}
}

func (this *endpoint) info() info {
	result := info{}
	this.must("GET", "/info", nil, nil, &result)
	return result
}

func (this *endpoint) health() map[string]healthRecord {
	list := []healthRecord{}
	this.must("GET", "/health", nil, nil, &list)
	result := make(map[string]healthRecord)
	for _, h := range list {
		result[h.Uuid] = h
	}
	return result
}

// healthOf returns nil when the endpoint has no record of uuid.
func (this *endpoint) healthOf(uuid string) *healthRecord {
	var result *healthRecord
	this.must("GET", "/health", url.Values{"uuid": {uuid}}, nil, &result)
	return result
}

func serviceQuery(service string, area byte) url.Values {
	return url.Values{"name": {service}, "service": {service}, "area": {fmt.Sprint(area)}}
}

func (this *endpoint) services(service string, area byte) (string, []string) {
	result := struct {
		Leader       string   `json:"leader"`
		Participants []string `json:"participants"`
	}{}
	this.must("GET", "/services", serviceQuery(service, area), nil, &result)
	return result.Leader, result.Participants
}

func (this *endpoint) counters(service string, area byte) counters {
	result := counters{}
	this.must("GET", "/counters", serviceQuery(service, area), nil, &result)
	return result
}

// router, replication and other requests all go through the same call
func (this *endpoint) request(spec requestSpec) result {
	out := result{}
	this.must("POST", "/request", nil, spec, &out)
	return out
}

// proximity sends a request to the Tests service and waits for the reply.
func (this *endpoint) proximity(area byte, action int, item *value, timeout int) result {
	return this.request(requestSpec{Mode: "proximity", Service: serviceName, Area: area,
		Action: action, Value: item, Timeout: timeout})
}

// toLeader is proximity, sent to the leader.
func (this *endpoint) toLeader(area byte, action int, item *value, timeout int) result {
	return this.request(requestSpec{Mode: "leader", Service: serviceName, Area: area,
		Action: action, Value: item, Timeout: timeout})
}

// crud calls the handler of a service inside the process.
func (this *endpoint) crud(service string, area byte, op string, item *value) result {
	out := result{}
	in := map[string]any{"service": service, "area": area, "op": op, "value": item}
	this.must("POST", "/crud", nil, in, &out)
	return out
}

func (this *endpoint) size(service string) int {
	out := 0
	this.must("POST", "/crud", nil, map[string]any{"service": service, "op": "size"}, &out)
	return out
}

// activate starts a service and returns the error of the activation.
func (this *endpoint) activate(spec map[string]any) string {
	out := ""
	this.must("POST", "/activate", nil, spec, &out)
	return out
}

func (this *endpoint) mustActivate(t *testing.T, spec map[string]any) {
	t.Helper()
	if err := this.activate(spec); err != "" {
		t.Fatal("Failed to activate on ", this.alias, ": ", err)
	}
}

func (this *endpoint) setHandler(area byte, errorMode bool, delayMs int) {
	this.must("POST", "/handler", nil, map[string]any{"area": area, "errorMode": errorMode, "delayMs": delayMs}, nil)
}

// replicaPosts is -1 when the node handled no replica POST of the key.
func (this *endpoint) replicaPosts(key string) int {
	out := 0
	this.must("GET", "/replicaposts", url.Values{"key": {key}}, nil, &out)
	return out
}

// waitFor polls until cond is true, as l8test's WaitForCondition does.
func waitFor(timeout time.Duration, cond func() bool) bool {
	end := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(end) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// holds polls a condition that has to stay true, such as "nothing more arrived",
// and returns false as soon as it is not. Only watching for a while can show that
// something does not happen.
func holds(period time.Duration, cond func() bool) bool {
	return !waitFor(period, func() bool { return !cond() })
}
