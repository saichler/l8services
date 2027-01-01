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

// The topology that "kindctl test" deploys on a cluster with three worker nodes: on
// every worker a vnet, three vnics with the test services and an observer vnic.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"time"
)

const (
	vnetCount    = 3
	vnicsPerVnet = 4
	serviceVnics = 3
	healthPoints = vnetCount + vnetCount*vnicsPerVnet
)

type topology struct {
	vnets [vnetCount]*endpoint
	// vnics[v][3] is the observer of vnet v
	vnics [vnetCount][vnicsPerVnet]*endpoint
}

var topo *topology

type pod struct {
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		NodeName   string `json:"nodeName"`
		Containers []struct {
			Env []struct {
				Name  string `json:"name"`
				Value string `json:"value"`
			} `json:"env"`
		} `json:"containers"`
	} `json:"spec"`
	Status struct {
		HostIP string `json:"hostIP"`
	} `json:"status"`
}

func (this *pod) env(name string) string {
	for _, env := range this.Spec.Containers[0].Env {
		if env.Name == name {
			return env.Value
		}
	}
	return ""
}

// discoverTopology finds the pods of the cluster named by E2E_CLUSTER.
func discoverTopology() (*topology, error) {
	cluster := os.Getenv("E2E_CLUSTER")
	if cluster == "" {
		return nil, errors.New("E2E_CLUSTER is not set: run kindctl test")
	}
	out, err := exec.Command("kubectl", "--context", "kind-"+cluster, "-n", "l8test",
		"get", "pods", "-l", "l8test", "-o", "json").Output()
	if err != nil {
		return nil, fmt.Errorf("listing the pods of %s: %w", cluster, err)
	}
	list := struct {
		Items []pod `json:"items"`
	}{}
	if err = json.Unmarshal(out, &list); err != nil {
		return nil, err
	}

	workers := []string{}
	for _, p := range list.Items {
		if !slices.Contains(workers, p.Spec.NodeName) {
			workers = append(workers, p.Spec.NodeName)
		}
	}
	slices.Sort(workers)
	if len(workers) != vnetCount {
		return nil, fmt.Errorf("expected pods on %d workers, found %d", vnetCount, len(workers))
	}

	result := &topology{}
	for _, p := range list.Items {
		v := slices.Index(workers, p.Spec.NodeName)
		e := &endpoint{url: "http://" + p.Status.HostIP + ":" + p.env("CONTROL_PORT"),
			ip: p.Status.HostIP, alias: p.Metadata.Name}
		i := e.info()
		e.alias, e.uuid = i.Alias, i.Uuid
		slot := p.env("SLOT")
		switch {
		case p.env("DISCOVERY_DNS") != "":
			result.vnets[v] = e
		case slot == "":
			result.vnics[v][vnicsPerVnet-1] = e
		default:
			n, err := strconv.Atoi(slot)
			if err != nil || n < 1 || n > serviceVnics {
				return nil, fmt.Errorf("pod %s has the slot %q", p.Metadata.Name, slot)
			}
			result.vnics[v][n-1] = e
		}
	}
	for v := range vnetCount {
		if result.vnets[v] == nil || slices.Contains(result.vnics[v][:], nil) {
			return nil, fmt.Errorf("pods are missing on worker %s", workers[v])
		}
	}
	return result, nil
}

// vnic numbers the vnets and vnics from 1, as l8test does.
func (this *topology) vnic(vnet, vnic int) *endpoint {
	return this.vnics[vnet-1][vnic-1]
}

func (this *topology) allVnics() []*endpoint {
	result := []*endpoint{}
	for v := range vnetCount {
		result = append(result, this.vnics[v][:]...)
	}
	return result
}

func (this *topology) serviceVnics() []*endpoint {
	result := []*endpoint{}
	for v := range vnetCount {
		result = append(result, this.vnics[v][:serviceVnics]...)
	}
	return result
}

// all returns the vnets and vnics: every process of the topology.
func (this *topology) all() []*endpoint {
	return append(this.allVnics(), this.vnets[:]...)
}

func (this *topology) reset() {
	for _, e := range this.all() {
		e.must("POST", "/reset", nil, nil, nil)
	}
}

// renew replaces a vnic with a new one, which has a new uuid.
func (this *topology) renew(e *endpoint) {
	e.must("POST", "/renew", nil, nil, nil)
	e.uuid = e.info().Uuid
}

// waitReady waits as l8test does after creating its topology. The first steps get
// longer than l8test gives them: the vnet pods start together, so one may dial a
// vnet that does not listen yet, and DNS discovery retries only after 10 seconds.
func (this *topology) waitReady() error {
	steps := []struct {
		name    string
		timeout time.Duration
		ready   func() bool
	}{
		{"the vnets to connect", 30 * time.Second, func() bool {
			for _, vnet := range this.vnets {
				i := vnet.info()
				if i.External != vnetCount-1 || i.Local != vnicsPerVnet {
					return false
				}
			}
			return true
		}},
		{"the health of all the nodes", 30 * time.Second, func() bool {
			for _, e := range this.all() {
				if len(e.health()) < healthPoints {
					return false
				}
			}
			return true
		}},
		{"the test services in health", 30 * time.Second, func() bool {
			for _, e := range this.allVnics() {
				count := 0
				for _, h := range e.health() {
					if _, ok := h.Services[serviceName]; ok {
						count++
					}
				}
				if count < vnetCount*serviceVnics {
					return false
				}
			}
			return true
		}},
		{"the leader and participants of the test services", 20 * time.Second, func() bool {
			for _, e := range this.serviceVnics() {
				leader, participants := e.services(serviceName, 1)
				if leader == "" || len(participants) != vnetCount*serviceVnics {
					return false
				}
			}
			return true
		}},
		{"the map-reduce participants", 20 * time.Second, func() bool {
			for _, e := range this.serviceVnics() {
				if _, participants := e.services(serviceName, 0); len(participants) != vnetCount*serviceVnics {
					return false
				}
			}
			return true
		}},
	}
	for _, step := range steps {
		if !waitFor(step.timeout, step.ready) {
			return errors.New("timed out waiting for " + step.name)
		}
	}
	return nil
}
