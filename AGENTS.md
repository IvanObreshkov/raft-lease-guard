# Project Guidelines

## Coding Style
- Always prefer **idiomatic, explicit, easy-to-read Go** that is straightforward to reason about.
- **Avoid micro-optimizations and premature optimizations** (for example: pre-allocating slice capacities like `make([]T, 0, 2+len(...))` when a slice literal is clearer, or sorting map keys for determinism before tests/DST actually require it).
- Keep comments short, direct, and caller-focused — avoid verbose explanations of obvious code.
- Prefer flat, linear control flow over unnecessary inline closures or extra abstraction layers.
