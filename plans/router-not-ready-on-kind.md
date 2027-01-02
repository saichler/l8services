# The service router is not ready on KIND

**Status: implemented (approved 2027-01-01). Phase 4, the full `go/test.sh` and `kindctl test` runs, is not complete.**
Sections 1-6 are the plan as it was before the cause was known.

Covers 13 e2e failures of the `functional` suite (2027-01-01), all `TestServiceRouter...` with
`The service router test service is not ready`: TargetChoice, NoLeader, ReplicasInHealth, Writes,
WriteToLeaderAndFollower, Get, CommittedBeforeHandled, AsyncWrites, TargetError, SourceWithoutReplica,
NoMatchingReplica, Parallel and OtherModes.

## 1. What is known
- All of them pass as unit tests, in the same order.
- On the cluster they failed in `functional` in both runs, also with a 60-second wait.
- In `recovery`, on freshly deployed pods, the router was ready after `TestBaseService` had restarted one instance.
- Readiness needs three things on all 9 instances: the same leader, 9 participants and every replica number. The run's
  logs do not say which one was missing.

## 2. Possible causes (guesses, none proven)
| Guess | For | Against |
|---|---|---|
| A participant registration is missed at startup and not sent again | A restart would repair it | A vnet link is followed by a new election and registration |
| A replica number is missing on another vnet's nodes | Known limit 8 of `service-router.md` | Keep-alive resends it every 30s, and a 60s wait failed |
| Instances disagree on the leader | 9 pods start at once | Heartbeats should make them agree within seconds |

## 3. Phases
Before each change I show the exact diff and wait for approval. Each commit and push needs its own instruction.

- **Phase 1: diagnostics (test code only).** When `waitForRouter` fails, `go/e2e/Helpers.go` prints, per instance: its
  leader, the participants it does not see and the replica numbers it does not have. It also prints the participants of
  areas 0, 1 and 2. The readiness condition and the 5-second limit do not change.
- **Phase 2: reproduce.** You run `kindctl test` in `go/e2e`.
- **Phase 3: root cause.** I trace what the output shows in the code, and add the root cause, the fix, its duplication
  audit and its tests to this plan. **The fix needs a new approval.**
- **Phase 4: final verification.** You run `go/test.sh`, then `kindctl test`. All 13 tests pass, with no new failures.

## 4. Duplication audit
Phase 1 extends the one existing readiness check. No new behavior is duplicated.

## 5. Traceability
| # | Section | Gap / Action Item | Platform | Phase |
|---|---|---|---|---|
| 1 | e2e | The failure does not say what is missing | Backend | 1 |
| 2 | e2e | Get that output from a real run | Backend | 2 |
| 3 | framework or e2e | Root cause and fix | Backend | 3 |
| 4 | all | The 13 tests pass | Backend | 4 |

## 6. Rule check
| Rule | How this plan follows it |
|---|---|
| PlanRequirements | Audit, platform, traceability and final verification. Nothing starts before approval |
| FollowInstructionsVerifyUserIssue | No fix is planned before the cause is reproduced and identified |
| ReportInfraBugs | The router is not added to the setup wait, and no timeout is raised: both could hide a framework bug |
| TestLocationAndApproach | See below |
| NoGoGenerics, Maintainability | No generics, files stay under 450 lines |

The e2e port itself does not follow these rules, and this plan does not change that:
- TestLocationAndApproach: `_test.go` files are in `go/e2e`, not `go/tests`.
- MainPackageMinimal: `go/e2e/pods/node/main.go` has a helper function.
- K8sRules: the manifest uses `imagePullPolicy: Never` with `kind load`, because that is how `kindctl test` works.

## 7. Root cause and fix (2027-01-01)

### Root cause (confirmed)
When two vnets link, `VNet.syncPeer` (`l8bus/go/overlay/vnet/VnetPeerSync.go`) sends the peer the services and asks for
new elections. **It sends no health records.** After that only changes are sent, and a keep-alive does not resend a
value that did not change. A replica number or alias set before the link therefore never reaches the other vnet.

- KIND: `TestServiceRouterGet` alone failed. Workers 1 and 3 did not have each other's replica numbers. Leaders and
  participants were complete in all four areas.
- A late-link test on one machine: the linked vnet's record had no replica and no alias, through later keep-alives.
- The vnets on KIND can link late because DNS discovery retries after 10 seconds. This explains why some deployments
  are ready and others never are. This step is an inference from the code, not measured.

### Fix
In `syncPeer`, before the challenge, send the health records of the instances on this vnet to the peer (new function
`syncPeerHealth`, one PATCH to the peer's health service). It was tried on scratch copies: the late-link test shows the
replica and alias on both vnets, and all 50 tests of `go/tests` pass. On KIND,
`TestServiceRouterGet` and `TestHealthOfLateLinkedVnets` pass with it.

### Loop check
Health messages were counted on 3 vnets with 9 vnics, linked late, over 2 minutes, with 2-second keep-alives and an
instance leaving and joining. With and without the fix the traffic was alike and did not grow. Not covered: a vnet link
that drops and connects again, and a vnet restart.

### Duplication audit
`sendHealthReport` sends all records to a new local vnic. The new function sends only this vnet's own records to a new
vnet. Both are one health PATCH, and the selection of records differs. No extraction is needed.

### Phases
| # | Gap / Action Item | Platform | Phase |
|---|---|---|---|
| 1 | Send health records on a vnet link (l8bus) | Backend | 3a |
| 2 | Late-link test in `l8services/go/tests`, and its e2e counterpart | Backend | 3b |
| 3 | Push l8bus, because the l8services tests download it | Backend | 3c |
| 4 | `go/test.sh` and the full `kindctl test`: the 13 router tests pass | Backend | 4 |

### Known limit
A record can still be missed if the instance connects while the link is being set up. I have not checked that window.
