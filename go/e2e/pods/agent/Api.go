package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/saichler/l8bus/go/overlay/health"
	"github.com/saichler/l8services/go/services/replication"
	"github.com/saichler/l8test/go/infra/t_service"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/types/l8health"
	"github.com/saichler/l8types/go/types/l8services"
)

type healthInfo struct {
	Uuid      string `json:"uuid"`
	Alias     string `json:"alias"`
	Replica   string `json:"replica"`
	StartTime int64  `json:"startTime"`
	// Services are the names of the services of the node
	Services map[string]bool `json:"services"`
}

func handlerKey(service string, area byte) string {
	return service + "/" + strconv.Itoa(int(area))
}

func toInfo(hp *l8health.L8Health) *healthInfo {
	result := &healthInfo{Uuid: hp.AUuid, Alias: hp.Alias, Replica: hp.Replica, StartTime: hp.StartTime,
		Services: make(map[string]bool)}
	if hp.Services != nil {
		for name := range hp.Services.ServiceToAreas {
			result.Services[name] = true
		}
	}
	return result
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, err error) {
	http.Error(w, err.Error(), code)
}

func areaOf(r *http.Request) byte {
	area, _ := strconv.Atoi(r.URL.Query().Get("area"))
	return byte(area)
}

// body decodes the request; it answers and returns false when it cannot.
func body(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		fail(w, http.StatusBadRequest, err)
		return false
	}
	return true
}

// Handler is the control API. Requests act on the endpoint named by the "on"
// query parameter, or on defaultName.
func (this *Agent) Handler(defaultName string) http.Handler {
	mux := http.NewServeMux()
	on := func(pattern string, f func(*endpoint, http.ResponseWriter, *http.Request)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			name := r.URL.Query().Get("on")
			if name == "" {
				name = defaultName
			}
			ep := this.get(name)
			if ep == nil {
				fail(w, http.StatusNotFound, fmt.Errorf("no endpoint %q", name))
				return
			}
			f(ep, w, r)
		})
	}

	on("GET /info", info)
	on("GET /health", healthList)
	on("GET /services", services)
	on("GET /healthparticipants", healthParticipants)
	on("GET /counters", counters)
	on("GET /replicaposts", replicaPosts)
	on("GET /replicationkeys", replicationKeys)
	on("GET /decorators", decorators)
	on("GET /sources", sources)
	on("POST /request", request)
	on("POST /activate", activate)
	on("POST /crud", crud)
	on("POST /handler", setHandler)
	on("POST /replica", setReplica)
	on("POST /record", addRecord)
	on("DELETE /record", removeRecord)
	on("POST /inspect", inspect)
	on("POST /login", login)
	on("POST /logout", logout)
	on("POST /connect", connect)
	mux.HandleFunc("POST /unit", runUnit)
	mux.HandleFunc("POST /renew", func(w http.ResponseWriter, r *http.Request) {
		if err := this.renew(defaultName); err != nil {
			fail(w, http.StatusInternalServerError, err)
			return
		}
		reply(w, true)
	})
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		this.mtx.RLock()
		defer this.mtx.RUnlock()
		for _, ep := range this.endpoints {
			for _, handler := range ep.handlers {
				handler.Reset()
			}
		}
		reply(w, true)
	})
	mux.HandleFunc("POST /vnics", func(w http.ResponseWriter, r *http.Request) {
		spec := VnicSpec{}
		if !body(w, r, &spec) {
			return
		}
		if err := this.StartVnic(spec); err != nil {
			fail(w, http.StatusInternalServerError, err)
			return
		}
		reply(w, true)
	})
	mux.HandleFunc("POST /vnets", func(w http.ResponseWriter, r *http.Request) {
		spec := struct {
			Name string `json:"name"`
			Port uint32 `json:"port"`
		}{}
		if !body(w, r, &spec) {
			return
		}
		if err := this.StartVnet(spec.Name, spec.Port, false, ""); err != nil {
			fail(w, http.StatusInternalServerError, err)
			return
		}
		reply(w, true)
	})
	mux.HandleFunc("DELETE /endpoints", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("on")
		if name == "" || name == defaultName {
			fail(w, http.StatusBadRequest, fmt.Errorf("cannot delete %q", name))
			return
		}
		this.remove(name)
		reply(w, true)
	})
	return mux
}

func info(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	config := ep.nic.Resources().SysConfig()
	result := map[string]any{"alias": config.LocalAlias, "uuid": config.LocalUuid}
	if ep.vnet != nil {
		result["external"] = ep.vnet.ExternalCount()
		result["local"] = ep.vnet.LocalCount()
	}
	reply(w, result)
}

// healthList returns all the health records the endpoint has, or the one of the
// "uuid" parameter; null when there is none.
func healthList(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	res := ep.nic.Resources()
	if uuid := r.URL.Query().Get("uuid"); uuid != "" {
		hp := health.HealthOf(uuid, res)
		if hp == nil {
			reply(w, nil)
			return
		}
		reply(w, toInfo(hp))
		return
	}
	result := []*healthInfo{}
	for _, hp := range health.All(res) {
		result = append(result, toInfo(hp))
	}
	reply(w, result)
}

func services(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	s := ep.nic.Resources().Services()
	participants := []string{}
	for uuid := range s.GetParticipants(name, areaOf(r)) {
		participants = append(participants, uuid)
	}
	reply(w, map[string]any{"leader": s.GetLeader(name, areaOf(r)), "participants": participants})
}

// healthParticipants counts the instances of a service in the health records.
func healthParticipants(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	reply(w, len(health.Participants(r.URL.Query().Get("name"), areaOf(r), ep.nic.Resources())))
}

func (this *endpoint) handler(service string, area byte) (Counter, error) {
	h, ok := this.handlers[handlerKey(service, area)]
	if !ok {
		return nil, errors.New("no handler " + handlerKey(service, area))
	}
	return h, nil
}

func counters(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	h, err := ep.handler(r.URL.Query().Get("service"), areaOf(r))
	if err != nil {
		fail(w, http.StatusNotFound, err)
		return
	}
	name := ""
	if named, ok := h.(interface{ Name() string }); ok {
		name = named.Name()
	}
	reply(w, map[string]any{"name": name, "post": h.PostN(), "put": h.PutN(), "patch": h.PatchN(),
		"get": h.GetN(), "delete": h.DeleteN(), "failed": h.FailedN()})
}

// replicaPosts is how many replica POSTs of a key the replication service
// handled, or -1 when it handled none.
func replicaPosts(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	h, err := ep.handler(t_service.ServiceName, 2)
	if err != nil {
		fail(w, http.StatusNotFound, err)
		return
	}
	count, ok := h.(*t_service.TestServiceReplicationHandler).PostNReplica().Load(r.URL.Query().Get("key"))
	if !ok {
		reply(w, -1)
		return
	}
	reply(w, count)
}

func replicationKeys(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	index := replication.ReplicationIndex(t_service.ServiceName, 2, ep.nic.Resources())
	reply(w, len(index.Keys))
}

// setHandler changes how a test handler behaves.
func setHandler(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	spec := struct {
		Area      byte `json:"area"`
		ErrorMode bool `json:"errorMode"`
		DelayMs   int  `json:"delayMs"`
	}{}
	if !body(w, r, &spec) {
		return
	}
	h, err := ep.handler(t_service.ServiceName, spec.Area)
	if err != nil {
		fail(w, http.StatusNotFound, err)
		return
	}
	h.(interface{ SetErrorMode(bool) }).SetErrorMode(spec.ErrorMode)
	if router, ok := h.(*t_service.TestServiceRouterHandler); ok {
		router.SetDelay(time.Duration(spec.DelayMs) * time.Millisecond)
	}
	reply(w, true)
}

// setReplica changes the replica number of the vnic and sends the same health
// update as keep alive.
func setReplica(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	res := ep.nic.Resources()
	config := res.SysConfig()
	config.Replica = r.URL.Query().Get("replica")
	err := ep.nic.Unicast(config.RemoteUuid, health.ServiceName, health.ServiceArea(res),
		ifs.PATCH, health.BaseHealthStats(res))
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	reply(w, true)
}

// addRecord adds a participant of the service router with a health record to
// this node only.
func addRecord(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	spec := struct {
		Replica   string `json:"replica"`
		StartTime int64  `json:"startTime"`
		Area      int32  `json:"area"`
	}{}
	if !body(w, r, &spec) {
		return
	}
	hp := &l8health.L8Health{AUuid: ifs.NewUuid(), Alias: "router-test-record",
		Status: l8health.L8HealthState_Up, Replica: spec.Replica, StartTime: spec.StartTime,
		Services: &l8services.L8Services{ServiceToAreas: map[string]*l8services.L8ServiceAreas{
			t_service.ServiceName: {Areas: map[int32]bool{spec.Area: true}},
		}}}
	hs, _ := health.HealthService(ep.nic.Resources())
	// A notification changes this node's records only
	hs.Post(notifyOf(hp), ep.nic)
	participants(ep).RegisterParticipant(t_service.ServiceName, t_service.ServiceRouterArea, hp.AUuid)
	reply(w, hp.AUuid)
}

func removeRecord(ep *endpoint, w http.ResponseWriter, r *http.Request) {
	uuid := r.URL.Query().Get("uuid")
	participants(ep).UnregisterParticipant(t_service.ServiceName, t_service.ServiceRouterArea, uuid)
	hs, _ := health.HealthService(ep.nic.Resources())
	hs.Delete(notifyOf(&l8health.L8Health{AUuid: uuid}), ep.nic)
	if health.HealthOf(uuid, ep.nic.Resources()) != nil {
		fail(w, http.StatusInternalServerError, errors.New("the test health record was not removed"))
		return
	}
	reply(w, true)
}
