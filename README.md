# Camille

**A lightweight, production-ready durable execution engine for Go.**

Camille focuses on a minimal core with strong guarantees:
- **Pluggable Storage** — Start with in-memory tests, run production on PostgreSQL (with a strict `storagetest` conformance suite for future backends).
- **High Availability & Resilience** — Active-active stateless workers, lease + heartbeat recovery, fencing tokens against zombie workers, idempotency, and poison-pill protection.
- **Developer Experience First** — Type-safe Go generics API, virtual-clock unit testing (`camille/durabletest`), clear determinism diff errors, and local replay debugging.
- **Smooth Scale Path** — Designed as **One Core, Two Transports**: embed directly in your Go service today, graduate to a Standalone Server later without rewriting workflow code.

## Status

Early architecture & v0.1.0 development. See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full design and roadmap.

## License

TBD
