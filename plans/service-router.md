# Service router mode (service manager)

**Status: approved and implemented on 2026-11-30.** The plan below is as it was approved, except for this section.

| Project | Commit |
|---|---|
| l8types | `59c1f7b` |
| l8bus | `b0f38a9` |
| l8test | `9b74980` |
| l8services | The commit that adds this file |

**Results (l8test, not KIND):**
- **`go/test-router.sh`:** S1-S16 all pass.
- **Full suite:** the 27 existing tests have the same results as the phase 0 baseline: 25 pass and 2 fail. The 16 new
  tests also pass in this run. Both failures were there before any change, have the same error in both runs, and were
  not fixed:
  - `TestMapReduce`: its 30-second request ends with "Timeout Reached!".
  - `TestBaseService`: the restarted node recovers 0 of 10 items.

**Differences from the plan:**
- You told me to implement it all without stopping, so I also ran the full suite in phases 0 and 5. I used the steps of
  `test.sh`, without `--failfast`, the key press, the browser or writing `cover.html`. I also vendored l8bus and l8test
  to build them before their pushes.
- In `Handle`, `hasLeader` is `isTransaction && GetLeader(...) != ""`. The result is the same, but services without
  transactions do not look up the leader, like today.
- S1 finds the vnets by UUID. In this topology, no health record has `IsVnet` set. Router mode does not use that field,
  and the cause was not investigated.

Sections 1-8 are the approved plan. They were written from reading the code, before anything was built.

## 1. Goal

Add a third mode to the existing transaction framework: **service router**. The leader forwards each request to the one
replica that has the same number as the source of the request. This is a system feature in l8services. Any service can
use it.

| `TransactionConfig()` | `Replication()` | `ReplicationCount()` | Mode |
|---|---|---|---|
| `nil` | - | - | No transactions, like today |
| not `nil` | on | 1 or more | Replication, like today |
| not `nil` | off | **1** | **Service router (new)** |
| not `nil` | off | anything else | All participants, like today |

### Decisions already made
1. **The target** is the replica with the same number as the source. If the source is replica 0, the leader forwards to
   replica 0: itself, or the follower with that number.
2. **The leader forwards each request in a goroutine.** For a write, it does not wait for the replica: it replies
   `Committed` at once.
3. **`Committed` means sent to the replica,** not saved by it.
4. **Requests are not ordered.** The order they arrive in is not necessarily the correct one.
5. **The replica number** comes from the hostname when the pod starts, and is added to the health info.
6. **A replica that fails to save a write** is an open question for later (section 6).
7. **It is tested with l8test, in `l8services/go/tests`,** and not on KIND.

### Not in this plan
- Any service that will use this mode, including chat, and how it uses it.
- An opt-in for l8orm services. `OrmService` always returns a count of 0, so no ORM service can use this mode yet.
- Changes to leader election, participants or service groups. Election depends on the service being stateful, not on
  transactions, so all of this is used as it is.

### Projects that change
| # | Project | Change | Breaks other projects? |
|---|---|---|---|
| 1 | **l8types** | A `replica` field in `L8Health` and in `L8SysConfig`. **No change in `go/ifs`** | No, the fields are new |
| 2 | **l8bus** | Nodes send their replica in health, and a function gets it from the hostname. The handshake does not change | No, it is empty unless a program sets it |
| 3 | **l8test** | A router test service, and replica numbers in the test topology | No exported function changes. Every project that uses the topology also gets the new test service and replica numbers. I have not run their tests |
| 4 | **l8services** | The new mode and its tests | No. In the repos on this machine, no service has replication off and a count of 1. I cannot check other projects |

**No change:** l8common, l8orm, l8utils, l8srlz, l8web, l8secure, l8ai and probler.

I have not checked how a node with the old l8types handles a health update that has the new field. Build all images
from the new modules and deploy them together when a project takes this change.

## 2. Design

### The replica number
- `L8SysConfig` gets `string replica = 22`, and `L8Health` gets `string replica = 12`. They are **strings** because
  PATCH skips zero values, so a numeric 0 would look like "not set". `"0"` is replica 0, and `""` means no replica.
- A new l8bus function, `health.SetReplicaFromHostname(res)`, sets `SysConfig().Replica` to the number after the last
  `-` in the hostname: `my-service-1` -> `"1"`. If there is no number from 0 to 255, it returns an error, and the
  program stops. The limit is 255 because `tr_replica` is one byte. It is in l8bus, next to `BaseHealthStats`, so
  l8services can test it. l8common has no tests.
- **Only programs that need a replica call it,** before they connect: the StatefulSets that send to a router service or
  run one. The framework does not set it for every pod, because:
  - Deployment and DaemonSet pod names have no stable number.
  - With `hostNetwork`, the hostname is the server's name.
- The node sends it in its existing health PATCH (`KeepAlive.sendState` -> `BaseHealthStats`): about 1 second after it
  starts, then at every keep-alive interval.
- **The alias is not used.** Probler adds the vnet port to it, so every replica of a service can have the same alias.

### Request flow
1. **Source -> first node.** Any node that runs the service can get the request, like today.
2. **First node** (`Handle` -> `Create`). This is the only place where `msg.Source()` is still the original source,
   because `Forward` changes it. `Create` finds the source's replica in its health record and saves it with
   `msg.SetTr_Replica`. It then forwards the request to the leader in a goroutine, like today. `Forward` already sends
   `tr_replica`. `Tr_IsReplica` stays `false`; otherwise it would be handled as a replication request.
3. **Leader** (`Run` -> `created` -> `queueTransaction` -> `route`). Router requests do not use the transaction queue.
   The leader checks that it is still the leader and finds the target. It forwards a **clone** with state `Running`,
   which tells the target to handle the request and not route it again. When the target is the leader itself, it
   forwards to itself, as `T01_Create` does today.
   - **Write:** it starts a goroutine for the `Forward` and returns `Committed`. `SetTr_State(Committed)` sets the end
     time, which ends the source's wait. The goroutine logs any error that comes back.
   - **GET:** it waits for the `Forward` and returns the replica's answer, because the source needs the data. This
     already runs in the request's own goroutine (`RX.go`), so it does not block other requests.
4. **Target** (`Run` -> `commit` -> `handleRouted`). It handles the request with `TransactionHandle`, on this node only.
   It returns the data for a GET, or `Committed`/`Failed` for a write. There is no pre-commit, rollback or cleanup.
5. **Reply:** target -> leader (a write's result is only logged there). The leader's reply goes to the first node, and
   from there to the source.

### Finding the target
The leader looks at the service's participants (`GetParticipants`) and keeps those whose health record:
- has the same `replica` as `msg.Tr_Replica()`, and
- lists this service name and area. Participants are kept per service group, and a group can include nodes that do not
  run this service.

If an old record causes more than one match, it uses the one with the newest `start_time`.

### Errors: never send to the wrong replica
| Case | Result |
|---|---|
| The source has no health record or no replica | `Create` returns an error |
| There is no leader | `Handle` returns an error. Today, the node that got the request would handle it itself, which could be the wrong replica |
| The node that gets the forwarded request is no longer the leader | Error |
| No participant has that replica | Error. It is never sent to another replica |
| l8bus cannot reach the leader or the target | l8bus returns the message to the node that forwarded it. `Handle` ends that node's wait at once, through `vnic.SetResponse`. Today, `Forward` waits for its full timeout (15 seconds by default) |
| The replica fails to save a write | The replica and the leader log an error. The source already has `Committed` (section 6) |

For a GET, an error is always a real error (`object.NewError`), not a `Failed` transaction. A caller that only checks
`Error()` could read a `Failed` transaction as "no data". For a write, the leader and the target return a `Failed`
transaction, like transaction mode. Errors from `Create` and `Handle` are `object.NewError`.

A source that does not wait for a reply does not see any of these errors.

## 3. Duplication audit

| Code | Type | Where it goes |
|---|---|---|
| Mode check | behavior | One function, `IsServiceRouter`, used by l8services' `manager` and `states` packages |
| Replica number from the hostname | behavior | One l8bus function. Programs do not parse their own hostname for this |
| Forwarding, election, participants, calling the handler | behavior | Existing code: `Forward`, `GetLeader`, `GetParticipants`, `TransactionHandle` |
| Service settings | configuration | The existing `ITransactionConfig` |
| Test service: counters, error mode, names | behavior | The existing l8test `TestServiceBase` |
| Test requests and waits | behavior | One helper file for the new tests, and the existing `WaitForCondition` |

`handleRouted` and `commitInternal` both read the elements and call `TransactionHandle`. `commitInternal` also does
the pre-commit and replica work, and does not return a GET's data. The few shared lines do not need a Phase 0.

## 4. Phases

Phases 1-3 are pushed in this order, before the tests run. The l8services tests download the latest pushed l8types,
l8bus and l8test, but use the local l8services code. **So l8services is tested before it is pushed.** Before each
change, I show the exact diff and wait for approval. Each commit and push needs its own instruction.

**Running the tests:**
- **`go/test-router.sh` runs only this plan's tests, and I run it.** It is based on `test.sh` and also deletes and
  recreates `go.mod`, `go.sum` and `vendor/`. You approved this script for me. It has these differences:
  - It runs only tests whose names start with `TestServiceRouter`. **All of S1-S16 use that prefix.**
  - It does not wait for a key press, write `cover.html` (which git tracks) or open a browser.
  - It does not use `--failfast`, so a failed test does not skip the others. A panic still stops the run.
  - It fails if no router test runs, and saves the output to `go/test-router.out`, which git ignores.
- **`go/test.sh` runs all the tests, and you run it** (phases 0 and 5). It waits for a key press.

**l8test:** the clone is at `fd4cffd`. Its Go code is identical to the copy this plan was based on.

### Phase 0: baseline
You run `go/test.sh` before any push, and I read the results. If a test fails, I report it and do not fix it unless told
to. Phase 5 is compared with this result.

### Phase 1: the replica field (l8types)
- `proto/health.proto`: `string replica = 12` in `L8Health`.
- `proto/sysconfig.proto`: `string replica = 22` in `L8SysConfig`.
- Generate the bindings with `proto/make-bindings.sh` only.

### Phase 2: the replica in health (l8bus)
- `go/overlay/health/HealthStats.go`, `BaseHealthStats`: `hp.Replica = r.SysConfig().Replica`.
- `go/overlay/health/Replica.go` (new):
  - `ReplicaOf(hostname string) (string, error)`: gets the replica number from a hostname.
  - `SetReplicaFromHostname(r ifs.IResources) error`: calls it with `os.Hostname()` and sets `SysConfig().Replica`.

No program calls `SetReplicaFromHostname` in this plan. Each service that uses router mode adds the call in its own
plan.

### Phase 3: the router test service (l8test)
**How it works today.** `NewTestTopology(4, []int{20000, 30000, 40000}, ...)` starts 3 vnets with 4 nodes each, all in
one process. Nodes 1-3 of each vnet run the `Tests` service in 3 modes: area 0 (no transactions), area 1 (all
participants) and area 2 (replication, count 2). That makes 9 service nodes. Node 4 of each vnet runs no test service.
The transaction tests send a request from one node, then check each handler's counters (`PostN()`, `GetN()`, ...). This
shows exactly which node handled the request. **No database is needed.**

**What is missing:** a service with replication off and a count of 1, and replica numbers. All the nodes have the same
hostname, so the topology has to set the numbers itself.

| File (`go/infra/`) | Change |
|---|---|
| `t_service/TestServiceRouter.go` (new) | `TestServiceRouterHandler`, which uses `TestServiceBase`: transactions on, replication off, count 1. `Get` returns its node's name, so a test can see which node answered. `SetDelay` makes a POST slow. `Reset` also clears the delay |
| `t_topology/TestTopologyUtils.go` | `createVnic` (private) gets a replica number, sets it in `SysConfig` before the node starts, and activates the router service in **area 3** |
| `t_topology/TestTopology.go` | Service nodes get replicas `"0"` to `"8"`, in order: vnet 1 has 0-2, vnet 2 has 3-5 and vnet 3 has 6-8. Node 4 of each vnet has none. `ResetHandlers` includes the router handlers. `RenewVnic` keeps the node's replica |
| `t_topology/TestTopologyRouter.go` (new) | `RouterHandlerByVnetNum`, `AllRouterHandlers`, `SetReplica(nic, replica)` and `WaitForRouter(t)` |

- **`SetReplica`** changes a source's number during a test. It sets `SysConfig().Replica`, and sends the same kind of
  health PATCH as keep-alive so the test does not wait 30 seconds. It returns when every node has the new number.
- **`WaitForRouter`** waits until every service node knows the same area 3 leader, all 9 participants and all 9
  replicas. Only the router tests call it. `NewTestTopology` does not wait for it, so a problem there does not stop
  other projects' tests.
- The existing handlers, areas, counters and exported functions do not change.

### Phase 4: service router mode and its tests (l8services)
**The code:**

| File (`go/services/`) | Change |
|---|---|
| `transaction/states/T07_Route.go` (new) | `IsServiceRouter`, `setSourceReplica`, `routeTarget`, `route`, `forwardWrite`, `handleRouted` and `routeFailed` |
| `transaction/states/T01_Create.go` | In `Create`, after `createTransaction(msg)`: in router mode, call `setSourceReplica` and return its error, if any |
| `transaction/states/T02_Queue.go` | At the start of `queueTransaction`, before the GET check: in router mode, return `this.route(msg)` |
| `transaction/states/TransactionManager.go` | In `commit`: in router mode, return `st.handleRouted(msg)` |
| `manager/ServiceManager.go` | In `Handle`: the no-leader check and the returned-message change below |

`T03_Run` does not change. Writes reach it only through the queue, one at a time, and GETs never reach it.
`commitInternal` is not used either. It saves pre-commit data that is normally removed by the cleanup step, which
router mode does not have, so that data would build up in memory.

**The main code** (a sketch; the exact diff comes before the change):

```go
// IsServiceRouter reports whether a service is in service router mode:
// transactions on, replication off and a replication count of 1.
func IsServiceRouter(h ifs.IServiceHandler) bool {
	if h == nil {
		return false
	}
	config := h.TransactionConfig()
	return config != nil && !config.Replication() && config.ReplicationCount() == 1
}

// route runs on the leader. It forwards the request to the replica with the
// same number as the source.
func (this *ServiceTransactions) route(msg *ifs.Message) ifs.IElements {
	local := this.nic.Resources().SysConfig().LocalUuid
	if this.nic.Resources().Services().GetLeader(msg.ServiceName(), msg.ServiceArea()) != local {
		return this.routeFailed(msg, "A non leader has got the message")
	}
	target, err := this.routeTarget(msg)
	if err != nil {
		return this.routeFailed(msg, err.Error())
	}
	forward := msg.Clone()
	forward.SetTr_State(ifs.Running)
	if msg.Action() == ifs.GET {
		return this.nic.Forward(forward, target)
	}
	// Committed means sent to the replica; forwardWrite logs its result.
	go this.forwardWrite(forward, target)
	msg.SetTr_State(ifs.Committed)
	return L8TransactionFor(msg)
}
```

`routeFailed` logs the error. It returns `object.NewError` for a GET, or a `Failed` transaction for a write.

In `ServiceManager.Handle`:

```go
isRouter := states.IsServiceRouter(h)
if msg.FailMessage() != "" {
	if isRouter {
		// End the Forward that is waiting for this message.
		vnic.SetResponse(msg, object.NewError(msg.FailMessage()))
	}
	return h.Failed(pb, vnic, msg)
}

isTransaction := h.TransactionConfig() != nil && msg.Action() < ifs.ElectionRequest
hasLeader := this.GetLeader(msg.ServiceName(), msg.ServiceArea()) != ""
if isTransaction && isRouter && !hasLeader && msg.Tr_State() == ifs.NotATransaction {
	return object.NewError("No leader for service " + msg.ServiceName() +
		" area " + strconv.Itoa(int(msg.ServiceArea())))
}
// A routed request is handled even if this node does not know the leader yet.
isStartTransaction := isTransaction && (hasLeader || isRouter)
```

When the service is not in router mode, `isRouter` is `false`, so both conditions give the same result as today.

**The tests** (`go/tests/`), using the real topology and service API like the transaction tests:

| File | Contents |
|---|---|
| `ServiceRouterTestUtils.go` (new) | Shared helpers: send a request, and check that only the expected node handled it |
| `TestServiceRouter_test.go` (new) | S1-S10, S13 and S14 |
| `TestServiceRouterErrors_test.go` (new) | S11 and S12, with their temporary health records and no-leader service |
| `TestZZServiceRouterRestart_test.go` (new) | S15 and S16. They replace nodes, so the file name makes them run last |

Node 4 of vnets 1 and 2 are the sources. `SetReplica` gives them the number each test needs. **Node 4 of vnet 3 never
gets a number,** because it is the source in S9, and PATCH cannot clear one.

| # | Test | Must pass |
|---|---|---|
| S1 | Replica numbers in health | Every node sees `"0"` to `"8"` on the right service nodes, including `"0"`. Node 4 of vnet 3 and the vnets have none |
| S2 | `ReplicaOf` | `my-service-0` -> `"0"`, `my-service-12` -> `"12"`, `my-service-255` -> `"255"`. `my-service`, `my-service-`, `my-service-abc`, `my-service-256` and an empty name return errors |
| S3 | POST, PUT, PATCH and DELETE, sent with `ProximityRequest` and with `LeaderRequest`. The sources use replica `"0"`, one on their own vnet and one on another vnet | Each reply is `Committed`. The right node handles each request **once**, and the other 8 do not handle it. There are no extra GETs (no pre-commit) |
| S4 | A write whose target is the leader, then one whose target is a follower | Only the target handles each one |
| S5 | GETs whose targets are the leader, replica `"0"` and a follower on another vnet | Each reply has the target's name. Only the target handles each one |
| S6 | The target's POST takes 3 seconds | `Committed` comes back in under 1 second. The target still handles the POST once |
| S7 | Writes that do not wait for a reply (`Proximity` and `Leader`) | Only the target handles each one, once |
| S8 | The target is in error mode | A POST gets `Committed`. The target gets one POST, and no node gets a DELETE (no rollback). A GET returns an error |
| S9 | The source has no replica | A write and a GET both return an error. No node handles them |
| S10 | The source has replica `"200"`, and no service node does | The GET returns an error and the write returns `Failed`. No node handles them |
| S11 | Choosing the target, and a target that cannot be reached. Temporary health records and participants are added on the leader only and removed at the end | **Old record:** with the same replica and an older `start_time`, it is not used. **Not running this service:** a node with a newer `start_time` is not used. **Unknown UUID:** when it is the only match, a GET returns an error in under 5 seconds (a timeout is 15), a write returns `Committed`, and no node handles either one |
| S12 | A router service with no leader. It has its own name and no service group, and `Voter()` is `false`, so no node can become its leader | A write and a GET return an error. No node handles them |
| S13 | 50 writes and 50 GETs at the same time from each of 2 sources with different replicas | All writes return `Committed`, and all GETs return the right name. Each target handles exactly 50 writes and 50 GETs, and the other nodes handle none. The order is not checked |
| S14 | Existing modes, in the same topology: area 1 and area 2 | One POST to area 1 reaches all 9 nodes. One to area 2 reaches 2. No area 3 node handles either one |
| S15 | A follower restarts (`RenewVnic`) | Its new node has a new UUID and the same replica. Requests go to the new node |
| S16 | The leader restarts (`RenewVnic`) | A leader is elected. Writes and GETs go to the right nodes, including the restarted one |

- **S11** needs `RegisterParticipant` and `UnregisterParticipant`. They are public on `ServiceManager` but not in
  `IServices`, so the test uses the l8services type and `go/ifs` does not change. The health records are added and
  removed as local notifications, so they should stay on the leader. I have not tried this, or `SetReplica`. If either
  does not work, I stop and report it.
- S15 and S16 wait for the new health records, participants and leader, with a time limit. A leader is considered lost
  after 5 seconds without a heartbeat, and an election takes 3 seconds.
- S13 counts handled requests after they finish, with a time limit, because `Committed` comes back first.

### Phase 5: final verification
One step at a time, with a report after each. This is before the l8services push:
1. After phases 1-3 are pushed, I run `go/test-router.sh`. **S1-S16 must all run and pass.**
2. You run `go/test.sh`, which runs all the tests. **`--failfast` can skip tests after a failure, so the result only
   counts if every test ran.**
3. I compare the existing tests with the phase 0 baseline: transactions (POST, PUT, GET, rollback, parallel and async),
   replication, Map-Reduce, `DCache`, `BaseService` and notifications. There must be no new failures.
4. Report the results. l8services is committed and pushed only when you say so.

There are no UI or API changes, so no desktop or mobile pages are tested. **These tests do not cover Kubernetes:** the
real pod hostname, or a real pod restart. The first service that uses this mode must check those in its own plan.

## 5. Known limits: approving the plan accepts them
1. **`Committed` does not mean saved, or even delivered.** The `Forward` runs in its own goroutine, so the leader can
   reply before the message is in its send queue. If sending fails after that, the error is only logged (section 6).
2. **No order.** Writes from one source can finish in any order, and a GET can run before an earlier write.
3. **The leader handles all of the service's traffic,** so it could become a bottleneck. Each write keeps a goroutine
   until the replica replies or the `Forward` times out (15 seconds by default). A slow replica means more goroutines
   and memory on the leader.
4. **A timeout does not prove that a write was not saved.** The replica may still save it later.
5. **Every source needs a replica number.** A source without one gets an error, including the web server, so the
   direct web API of a router service does not work unless the web server has a replica number.
6. **The source's number decides where data is.** If a source's work moves to a source with another number, its
   earlier data stays on the old replica. Each service that uses this mode must handle that in its own plan.
7. **Each source number needs a service replica with the same number.** The service cannot have fewer replicas than its
   sources. Removing a replica makes its data unavailable.
8. **The replica can be missing from health for a short time:** for about 1 second after a pod starts, and possibly
   after it reconnects to a vnet, until the next keep-alive (30 seconds in probler). Requests that need it get an error
   during that time. If `KeepAliveIntervalSeconds` is 0, the replica is never sent.
9. **Service groups.** The leader belongs to the whole group, so every node in a router service's group that can become
   the leader must run that service. A group's leader election does not use `Voter()`, like today.
10. **Map-Reduce is not supported.** Its actions do not use the transaction path. It sends a normal request to each
    participant, and router mode would send all of them to one replica.
11. **The sender's timeout is not used for a `Forward`.** Like transaction mode today, it uses the 15-second default.

## 6. Open question: for later
**What happens when a replica fails to save a write?** You decided to handle this later, so it does not block approval.
This includes a database error, a crash before saving, and a replica that cannot be reached. The source already has
`Committed`. For now, the write can be lost: errors the leader gets back, including unreachable replicas and timeouts,
are logged there, and nothing is sent again. Writes that fail before `Committed` (no leader, no matching replica, or
the leader cannot be reached) return an error, but a source that does not wait for replies does not see it, so those
can be lost too. S8 and S11 check only today's decision: the source gets `Committed`, and nothing is rolled back.

## 7. Traceability

| # | Section | Gap / Action Item | Platform | Phase |
|---|---|---|---|---|
| 1 | l8services | Baseline of the current tests | Backend | 0 |
| 2 | l8types | `replica` in `L8Health` and `L8SysConfig` | Backend | 1; S1 |
| 3 | l8bus | Nodes send their replica in health | Backend | 2; S1 |
| 4 | l8bus | Replica number from the hostname | Backend | 2; S2 |
| 5 | l8test | Router test service, replica numbers and helpers | Backend | 3; S1, S3-S16 |
| 6 | l8services | Router mode check | Backend | 4; S3, S14 |
| 7 | l8services | Save the source's replica at the first node | Backend | 4; S3, S9 |
| 8 | l8services | The leader finds the target and forwards writes in a goroutine | Backend | 4; S3, S4, S6, S7, S11, S13, S15, S16 |
| 9 | l8services | The leader returns the replica's answer to a GET | Backend | 4; S5, S13 |
| 10 | l8services | The target handles a request without pre-commit, rollback or cleanup | Backend | 4; S3, S8 |
| 11 | l8services | Errors with no leader, matching replica or source number | Backend | 4; S9, S10, S12 |
| 12 | l8services | A returned message ends the `Forward` at once | Backend | 4; S11 |
| 13 | l8services | Existing modes still work | Backend | 5; S14 and the existing tests |
| 14 | Router mode | A replica that fails to save a write (section 6) | Backend | Later, not in this plan |

No UI changes. The known limits are not fixed by this plan, so they have no phase.

## 8. Rule check

| Rule | How this plan follows it |
|---|---|
| PlanRequirements | Duplication audit, platforms, traceability and final verification are included. Nothing starts before approval |
| FrameworkInterfaceBoundaries | No change in `l8types/go/ifs`. The feature is in l8services and uses the existing `ITransactionConfig` |
| FailFastNoSilentFallback | A request that cannot be routed returns an error and is never handled by the wrong replica. A write that fails after `Committed` is the open question in section 6 |
| ReportInfraBugs | A framework problem is reported and not worked around |
| SingleOwnerDatabaseTable | This plan activates no ORM service. A service that uses this mode must check this rule in its own plan |
| ProtobufRules | New field numbers, and bindings are made only with `make-bindings.sh`. No new message, enum or list |
| Duplication prevention | One mode check and one hostname function. Existing framework code is reused |
| Maintainability | Every file stays under 450 lines. No service names are added |
| NoGoGenerics | No generics, and no Go features newer than 1.16 |
| K8sRules, DeploymentArtifacts | No manifest or image changes. The programs that use this mode do not need a new environment variable |
| TestLocationAndApproach | All new tests are in `l8services/go/tests` and use the real topology and the service API. S2 calls an exported function. S11 also uses exported `ServiceManager` and health functions to set up its cases |
| PostImplementationE2ETesting | As you decided, this is tested with l8test and not on KIND. There is no UI change |
| VendorAndGit | No manual `vendor/` edits. I run `go mod` commands only through `go/test-router.sh`, which you approved. You run `test.sh`. Git commands only when told |
| Security | Each node that handles a request still runs `CanDoAction`. `TransactionHandle` applies `ScopeView` to GETs on the target. `Forward` keeps the AAA ID |
