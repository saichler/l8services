# A restarted service gets its data back

**Status: approved and implemented on 2027-01-01.** Differences from the plan:
- When the joining instance is the leader, it copies from another participant instead of skipping recovery. The
  highest uuid wins an election, so a joining instance can take over, and it then recovered 0 items.
- The test has 1,100 items, not 1,200. It is `TestRecoveryOfJoiningInstance`, and it joins both a follower and a leader.

**Phase 3 is not complete.** Passed: all 50 tests of `go/tests` from a scratch copy, and
`TestRecoveryOfJoiningInstance` and `TestBaseService` on KIND. Still to run: `go/test.sh` and the full `kindctl test`.

Fixes the e2e failure `recovery / TestBaseService` (2027-01-01):
`recover e2e-l8services-worker2-vnic-3 does not have 10 items 0`.

## 1. Root cause (confirmed)
- `go/services/recovery/BaseRecovery.go`: `Sync` starts with `return`, under the comment "disable recovery for now"
  (commit `0bef375`, 2026-03-09). A restarted instance never fetches the existing items.
- The unit test `TestBaseService` fails the same way, so this is not specific to Kubernetes.
- `plans/service-router.md` recorded the same failure as already present before that work.

## 2. Open before approval
Why was recovery disabled? The commit does not say. It replaced the "nic is vnet" guard with the `return`, one commit
after `df2a648 Fix vnet side recovery`, so a vnet-side problem is possible. This is a guess. If you know the reason,
phase 1 must cover it.

## 3. Design
In `Sync`:
1. Remove the early `return` and restore the vnet guard.
2. When this instance is the leader, copy from another participant. With no other one, there is nothing to copy.
3. Replace the endless wait for a leader with a bounded one, and log an error when it ends without a leader.

In the same file, delete the commented-out code in `RecoveryCheck`.

The only caller in l8services is `base.Activate` (`BaseServiceActivate.go:34`). The change therefore affects **every
project that activates a BaseService this way**. I have not checked which ones do.

## 4. Duplication audit
No new behavior is added: this re-enables the one existing `Sync`. No Phase 0 is needed.

## 5. Phases
Before each change I show the exact diff and wait for approval. Each commit and push needs its own instruction.

- **Phase 0: baseline.** You run `go/test.sh`. `TestBaseService` is expected to fail.
- **Phase 1: recovery.** The change of section 3.
- **Phase 2: paging test.** `Sync` reads 500 items per page, and the existing test has 10. Add a test in `go/tests`
  with 1,100 items, using only the system API, and its e2e counterpart in `go/e2e` under the same name.
- **Phase 3: final verification.** You run `go/test.sh`, then `kindctl test` in `go/e2e`. `TestBaseService` and the new
  test pass in both, and there are no new failures against phase 0.

## 6. Known limits: approving the plan accepts them
- A write that arrives while a page is being copied can be overwritten by the older copy in that page.
- Instances that join at the same time can copy from one that has no data yet.
- Recovery starts 5 seconds after activation. Until it ends, the instance answers from incomplete data.

## 7. Traceability
| # | Section | Gap / Action Item | Platform | Phase |
|---|---|---|---|---|
| 1 | recovery | Sync is disabled | Backend | 1 |
| 2 | recovery | Leader syncs from itself, endless wait for a leader | Backend | 1 |
| 3 | tests | Paging is not tested | Backend | 2 |
| 4 | all | Existing behavior still works | Backend | 3 |

## 8. Rule check
| Rule | How this plan follows it |
|---|---|
| PlanRequirements | Duplication audit, platform, traceability and final verification. Nothing starts before approval |
| FollowInstructionsVerifyUserIssue | The failure is reproduced by the unit test and traced to one line |
| ReportInfraBugs | The framework is fixed, and no test is weakened |
| FailFastNoSilentFallback | No leader is logged as an error instead of waiting forever |
| TestLocationAndApproach | The new test is in `go/tests` and uses the system API. See the e2e note below |
| FrameworkInterfaceBoundaries, NoGoGenerics, Maintainability | No `ifs` change, no generics, files stay under 450 lines |

e2e note: `go/e2e` holds `_test.go` files outside `go/tests`, which breaks TestLocationAndApproach.
