package agent

import (
	"fmt"
	"net/http"

	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/types/l8services"
)

type requestSpec struct {
	// Mode is request, proximity or leader, which wait for a reply, or
	// proximity-async or leader-async, which do not
	Mode        string     `json:"mode"`
	Destination string     `json:"destination"`
	Service     string     `json:"service"`
	Area        byte       `json:"area"`
	Action      ifs.Action `json:"action"`
	// The payload is Value, or Query, or nothing
	Value   *Value `json:"value"`
	Query   string `json:"query"`
	AaaId   string `json:"aaaId"`
	Timeout int    `json:"timeout"`
}

// Result is a reply, or the outcome of a local handler call.
type Result struct {
	Error string `json:"error"`
	// IsTransaction tells whether the reply is a transaction, with State and ErrMsg
	IsTransaction bool     `json:"isTransaction"`
	State         int32    `json:"state"`
	ErrMsg        string   `json:"errMsg"`
	Values        []*Value `json:"values"`
}

func resultOf(resp ifs.IElements) *Result {
	result := &Result{}
	if resp == nil {
		result.Error = "no response"
		return result
	}
	if resp.Error() != nil {
		result.Error = resp.Error().Error()
		return result
	}
	if tr, ok := resp.Element().(*l8services.L8Transaction); ok {
		result.IsTransaction, result.State, result.ErrMsg = true, tr.State, tr.ErrMsg
		return result
	}
	for _, element := range resp.Elements() {
		if value := valueOf(element); value != nil {
			result.Values = append(result.Values, value)
		}
	}
	return result
}

func request(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	spec := requestSpec{}
	if !body(w, r, &spec) {
		return
	}
	var payload any
	if spec.Value != nil {
		payload = spec.Value.model()
	} else if spec.Query != "" {
		payload = spec.Query
	}
	token := []string{}
	if spec.AaaId != "" {
		token = []string{spec.AaaId}
	}

	var err error
	switch spec.Mode {
	case "request":
		reply(w, resultOf(ep.nic.Request(spec.Destination, spec.Service, spec.Area, spec.Action, payload, spec.Timeout, token...)))
		return
	case "proximity":
		reply(w, resultOf(ep.nic.ProximityRequest(spec.Service, spec.Area, spec.Action, payload, spec.Timeout, token...)))
		return
	case "leader":
		reply(w, resultOf(ep.nic.LeaderRequest(spec.Service, spec.Area, spec.Action, payload, spec.Timeout, token...)))
		return
	case "proximity-async":
		err = ep.nic.Proximity(spec.Service, spec.Area, spec.Action, payload)
	case "leader-async":
		err = ep.nic.Leader(spec.Service, spec.Area, spec.Action, payload)
	default:
		fail(w, http.StatusBadRequest, fmt.Errorf("unknown mode %q", spec.Mode))
		return
	}
	result := &Result{}
	if err != nil {
		result.Error = err.Error()
	}
	reply(w, result)
}

// crud calls the handler of a service in this process, or asks its cache size.
func crud(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	spec := struct {
		Service string `json:"service"`
		Area    byte   `json:"area"`
		// Op is post, put, patch, delete, get or size
		Op    string `json:"op"`
		Value *Value `json:"value"`
	}{}
	if !body(w, r, &spec) {
		return
	}
	h, ok := ep.nic.Resources().Services().ServiceHandler(spec.Service, spec.Area)
	if !ok {
		fail(w, http.StatusNotFound, fmt.Errorf("no service %s", spec.Service))
		return
	}
	if spec.Op == "size" {
		reply(w, h.(interface{ Size() int }).Size())
		return
	}
	operations := map[string]func(ifs.IElements, ifs.IVNic) ifs.IElements{
		"post": h.Post, "put": h.Put, "patch": h.Patch, "delete": h.Delete, "get": h.Get}
	operation, ok := operations[spec.Op]
	if !ok {
		fail(w, http.StatusBadRequest, fmt.Errorf("unknown operation %q", spec.Op))
		return
	}
	reply(w, resultOf(operation(object.New(nil, spec.Value.model()), ep.nic)))
}
