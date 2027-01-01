// Command vnet runs the Layer 8 virtual network switch of a KIND worker node,
// with the control API of the tests.
package main

import (
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/saichler/l8services/go/e2e/pods/agent"
)

func main() {
	vnetPort, err := strconv.Atoi(os.Getenv("VNET_PORT"))
	if err != nil {
		log.Fatal("VNET_PORT: ", err)
	}
	a := agent.New(uint32(vnetPort))
	// DISCOVERY_DNS resolves to the vnets of all the nodes
	if err = a.StartVnet("vnet", uint32(vnetPort), false, os.Getenv("DISCOVERY_DNS")); err != nil {
		log.Fatal("vnet: ", err)
	}
	log.Fatal(http.ListenAndServe(":"+os.Getenv("CONTROL_PORT"), a.Handler("vnet")))
}
