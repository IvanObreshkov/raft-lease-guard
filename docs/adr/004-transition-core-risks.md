# ADR 004 — Open risks for the Transition core

## Status
Open, raised 2026-07-12. Two risks outstanding.

## Context
ADR 001 commits to a Sans-IO core with one driver, `func (r *Raft) Transition(msg Msg) []Action`,
state mutated in place, upper layers moving messages in and actions out over channels, validated by
deterministic simulation testing (DST). These are the risks to address when that core is built.

## 1. Persist-before-send ordering
Raft safety (Figure 2: update stable storage before responding to RPCs) needs `votedFor` written
before a RequestVote reply is sent, and log entries written before an AppendEntries ack.

The returned `[]Action` must guarantee storage writes happen before the sends that depend on them.
Do **not** fan storage actions and gRPC actions out to separate channels that drain at the same time
— a reply can then leave before the write hits disk, and a crash at that moment yields a double vote
and two leaders. etcd's `Ready` splits "entries to persist" from "messages to send" for exactly this
reason.

## 2. Deterministic action order for DST
Go randomizes map iteration order. If `Transition` loops over `NextIndex` / `MatchIndex` to emit one
action per follower, the order of the returned actions shifts run to run and DST replays drift
apart.

Walk peers in a fixed or sorted order, or keep per-peer state in an ordered structure. This ties
directly to the map-vs-slice decision for leader state.

## Related
ADR 002 (server state sum type), ADR 003 (time is ticks — which resolved the third risk on this
list, injected election-timeout randomness).
