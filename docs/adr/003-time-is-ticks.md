# ADR 003 — Time is ticks; the core never sees wall-clock

## Status
Accepted, 2026-09-07

## Decision
`Tick{}` replaces the `ElectionTimeout{}` event. The core (`internal/raft/core`) never sees
`time.Duration`, so `Transition` stays free of wall-clock time.

**Countdown fields, one per variant:** `Follower.TicksUntilElection`,
`Candidate.TicksUntilElection`, `Leader.TicksUntilHeartbeat`. Names must say "ticks". Zero is the
event. etcd's style — `electionElapsed` plus a stored limit, two fields for one fact — was rejected.
A heartbeat or vote-grant reset draws a fresh random value; the paper only requires a draw per
election, so this is a superset with one rule instead of two.

**Randomness (option B).** The core holds no RNG and no election-tick range.
`type ElectionTicksDraw func() int`, which must return > 0. `Raft` has unexported
`drawElectionTicks ElectionTicksDraw` and `heartbeatTicks int`, set only through
`NewRaft(draw, heartbeatTicks)`, which errors on a nil draw or `heartbeatTicks <= 0`. The server
starts as `&Follower{TicksUntilElection: draw()}`.

Countdown fire checks use `<= 0`, not `== 0`, so a bad draw fires immediately rather than never.
Ticks stay `int` — `uint` would wrap silently on decrement from 0.

The Server (or `cmd`) supplies `func() int { return electionTicks + rand.IntN(electionTicks) }` from
`math/rand/v2`; tests supply a fixed value or sequence. The earlier `Config` struct was deleted and
is not to be rebuilt. `ID` and `Servers` are currently absent from `Raft`.

## Where the Server lives
`internal/raft` (package `raft`), moved 2026-09-07 together with the `Transport` interfaces, so
`core` imports no `time` and no `context` — checkable with `go list`, and a depguard rule could
enforce it. One `time.Ticker` at `TickInterval` in every state, plain: **one `Transition(Tick{})` per
firing**. The Server never reads `Raft.ServerState`. Starting point: 15 ms tick, `HeartbeatTicks` 1,
`ElectionTicks` 10.

A `tickClock` catch-up helper (count whole intervals, carry the remainder, cap at `ElectionTicks`)
was built, tested, then removed as premature. Dropped ticks only stretch timeouts — liveness, not
safety — and the realistic cause of a stalled loop is a blocking send, which has to be fixed in the
loop. Re-add only if a measurement shows the stretch matters.

## Transition shape
Figure 2's "All Servers" preamble first (may convert to Follower), then
`switch st := r.ServerState.(type)` → `stepFollower` / `stepCandidate` / `stepLeader(st, event)`.
"step" means consume one event in a role. The `become*` functions are the transitions.

What `Transition` **returns** is not designed yet. It will carry no timer instruction — under the
tick model the Server never needs one.

Per-state files: `follower.go` done; `candidate.go` and `leader.go` created empty on purpose.
`Candidate` and `Leader` types sit in `types.go` until then. `Transition` dispatches to
`(*Follower).transition`; the other two cases are TODO.

## "Better than etcd" axes
Checkable claims, not features:

- no meaningless field on any variant
- every run replayable from seed + events
- no ordering rule that lives only in a comment

Caveat: etcd's leader keeps an election counter for CheckQuorum, the basis of leader leases.
`Leader` will need such a field when leases arrive.

## Reference
etcd raft checkout at `/Users/iobreshkov/PersonalCode/raft` (etcd-io/raft main after v3.7.0). Verify
any claim about etcd against that checkout before asserting it. `poppler` is installed, so
`pdftotext raft.pdf` works for quoting the paper.

## Related
ADR 002 (server state sum type), ADR 004 (Transition core risks).
