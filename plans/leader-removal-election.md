# Elect a new leader as soon as the leader is removed

**Status: waiting for approval. Nothing here is implemented.**

Fixes the e2e failure `recovery / TestServiceRouterLeaderRestart` (2027-01-01):
`The service router test service is not ready`, after 6.19 seconds.

## 1. Root cause
**Measured:** the same unit test passes but takes 8.70 seconds, and the e2e test now allows 5 seconds.

**From the code, not yet timed:** `onNodeDelete` (`ServiceManager.go:196`) only removes the dead node from the
participant lists. It starts no election. Followers notice the loss only through the heartbeat monitor, which checks
every 5 seconds for a heartbeat older than 5 seconds, and then the election takes 3 seconds.

## 2. Design
- When a removed node was the leader of a service or group, each remaining participant clears that leader and asks for
  an election at once, through the existing `ElectionDebouncer`.
- `handleLeaderResign` (`ServiceElectionHandlers.go`) already does the clearing and the election for a leader that
  resigns. Move that code into one function, used by both.
- `onNodeDelete` needs the vnic, which its caller `Notify` already has.
- The heartbeat monitor stays, for a leader that stops without being removed.

Expected time: removal, plus 0.5s debounce, plus the 3s election. **This leaves about 1 second under your 5-second
limit.** If it does not fit, I report the measured times. I do not change the election timeout or the test limit
without your approval.

## 3. Duplication audit
| Code | Type | Where it goes |
|---|---|---|
| "The leader is gone": clear it, stop timers, elect | behavior | One function, used by resign and removal |
| Debouncing and electing | behavior | Existing `ElectionDebouncer` and `startElection` |

## 4. Phases
Before each change I show the exact diff and wait for approval. Each commit and push needs its own instruction.

- **Phase 0: measure.** Add temporary log lines for the removal, the start of the election and the new leader. Run the
  unit test and confirm section 1. If the times do not match, stop and revise this plan.
- **Phase 1: election on removal.** The change of section 2, and remove the temporary log lines.
- **Phase 2: test.** `TestServiceRouterLeaderRestart`, in `go/tests` and `go/e2e`, requires a new leader within 5
  seconds.
- **Phase 3: final verification.** You run `go/test.sh`, then `kindctl test` in `go/e2e`. No new failures, including
  the election, transaction and router tests.

## 5. Known limits: approving the plan accepts them
- A leader that hangs without disconnecting is still found only by heartbeats.
- A short disconnect of the leader now causes an election.

## 6. Traceability
| # | Section | Gap / Action Item | Platform | Phase |
|---|---|---|---|---|
| 1 | manager | Confirm where the time goes | Backend | 0 |
| 2 | manager | No election when the leader is removed | Backend | 1 |
| 3 | tests | The 5-second limit is checked | Backend | 2 |
| 4 | all | Elections still work | Backend | 3 |

## 7. Rule check
| Rule | How this plan follows it |
|---|---|
| PlanRequirements | Duplication audit, platform, traceability and final verification. Nothing starts before approval |
| FollowInstructionsVerifyUserIssue | Phase 0 confirms the cause before the fix |
| ReportInfraBugs | The framework is fixed, and the limit is not raised to hide the delay |
| Duplication prevention | Resign and removal share one function |
| FrameworkInterfaceBoundaries, NoGoGenerics, Maintainability | No `ifs` change, no generics, files stay under 450 lines |
