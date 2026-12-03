# ADR 002 — Server state is a sealed sum type

## Status
Accepted, 2026-09-07

## Decision
`ServerState` is a sealed interface in `internal/raft/core/types.go`. `isServerState()` uses a
**pointer receiver**, so only `*Follower`, `*Candidate` and `*Leader` satisfy it and `case Follower:`
is a compile error.

The declaration is marked `//sumtype:decl` for the `gochecksumtype` linter, configured with
`default-signifies-exhaustive: false`. The tool's default is `true`, which lets a `default:` arm hide
a missing variant — exactly the failure the sum type exists to prevent. GoLand 2025.1+ runs
golangci-lint natively from the repo `.golangci.yml`.

The field on `RaftState` is `ServerState ServerState`. The enum constants, the `LeaderState` pointer
and `RaftVolatileStateLeader` are gone; leader data is folded into `Leader`.

## Naming
The names reuse the paper's own words — Section 5.1 "states", Figure 4 "Server states":
`ServerState`, `Follower`, `Candidate`, `Leader`. `Role`, `Mode` and `Phase` were rejected as terms
the paper never uses.

## Open
How `Candidate` tracks votes: a set of voter IDs, or a count.

## Future
Per-follower progress (probe / replicate / snapshot) is another natural sum type inside `Leader`,
worth revisiting when log compaction arrives (paper §7, snapshots).

## Related
ADR 003 (tick model), ADR 004 (Transition core risks).
