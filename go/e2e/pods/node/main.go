// Command node runs one Layer 8 vnic, connected to the vnet of its KIND worker
// node, with the control API of the tests. With SLOT set, it hosts the l8test
// services; without it, it only observes.
package main

import (
	"log"
	"net/http"
	"os"
	"regexp"
	"strconv"

	"github.com/saichler/l8services/go/e2e/pods/agent"
)

// replica numbers the service nodes of the cluster from 0, three on each worker.
// KIND names the workers <cluster>-worker, <cluster>-worker2, ...
func replica(nodeName string, slot int) string {
	worker := 1
	if n := regexp.MustCompile(`\d+$`).FindString(nodeName); n != "" {
		worker, _ = strconv.Atoi(n)
	}
	return strconv.Itoa((worker-1)*3 + slot - 1)
}

func main() {
	vnetPort, err := strconv.Atoi(os.Getenv("VNET_PORT"))
	if err != nil {
		log.Fatal("VNET_PORT: ", err)
	}
	spec := agent.VnicSpec{Name: "observer"}
	if s := os.Getenv("SLOT"); s != "" {
		slot, err := strconv.Atoi(s)
		if err != nil {
			log.Fatal("SLOT: ", err)
		}
		spec = agent.VnicSpec{Name: "vnic-" + s, Services: true, Replica: replica(os.Getenv("NODE_NAME"), slot)}
	}
	a := agent.New(uint32(vnetPort))
	if err = a.StartVnic(spec); err != nil {
		log.Fatal("vnic: ", err)
	}
	log.Fatal(http.ListenAndServe(":"+os.Getenv("CONTROL_PORT"), a.Handler(spec.Name)))
}
