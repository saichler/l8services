# The service router is not ready on KIND

**Status: waiting for approval. Nothing here is implemented. The root cause is NOT established.**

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
