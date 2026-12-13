# Project Guidelines

## Coding Style
- Always prefer **idiomatic, explicit, easy-to-read Go** that is straightforward to reason about.
- **Avoid micro-optimizations and premature optimizations** (for example: pre-allocating slice capacities like `make([]T, 0, 2+len(...))` when a slice literal is clearer, or sorting map keys for determinism before tests/DST actually require it).
- Keep comments short, direct, and caller-focused: omit comments that restate a name or signature, skip comments on obvious unexported helpers, and focus on *why* a design choice exists, *how* callers must use it, non-obvious invariants, or Raft paper references.
- Prefer flat, linear control flow over unnecessary inline closures or extra abstraction layers.
- In `switch` statements with multi-line cases, put a blank line before each subsequent `case` for readability.

## Type-Driven Design
Follow the principles from Scott Wlaschin's *Designing with Types* (F# for Fun and Profit) and Alexis King's *Parse, Don't Validate*, adapted pragmatically to Go:
- **Make illegal states unrepresentable:** encode domain invariants in types and function signatures (sealed sum types with `//sumtype:decl`, value types instead of nullable pointers) rather than relying on runtime defensive `nil` checks.
- **Encode state machines in types:** each state holds only the fields valid in that state (no meaningless optional fields shared across roles), and transition return types restrict which next states are legal (e.g. `FollowerNextState`).
- **No implicit states:** handle every variant of a sum type explicitly in a type `switch` (even no-op cases) rather than using single-type assertions (`if _, ok := s.(Leader)`) or a catch-all `default:` that hides variants.
- **Avoid primitive obsession:** give distinct domain concepts their own types (`ServerID`, `Log`, `ServerSet`) rather than passing bare primitives or raw slices that can be accidentally swapped or misused.
- **Parse, don't validate:** check raw/untrusted input once at the boundary (constructors like `NewServer`, RPC decoding) and turn it into a type whose unexported fields preserve the invariant. Never discard the proof and re-validate downstream.
- **Keep Go pragmatic:** Go has no refinement types and every struct has a zero value, so don't invent ceremony-heavy wrapper types that add indirection without enforcing a real invariant.
