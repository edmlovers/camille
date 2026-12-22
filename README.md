# Camille

**A lightweight, production-ready durable execution engine for Go.**

Camille focuses on a minimal core with strong guarantees:
- **Pluggable Storage** — Start with in-memory tests, run production on PostgreSQL (with a strict `storagetest` conformance suite for future backends).
- **High Availability & Resilience** — Active-active stateless workers, lease + heartbeat recovery, fencing tokens against zombie workers, idempotency, and poison-pill protection.
- **Developer Experience First** — Type-safe Go generics API, virtual-clock unit testing (`camille/durabletest`), clear determinism diff errors, and local replay debugging.
- **Smooth Scale Path** — Designed as **One Core, Two Transports**: embed directly in your Go service today, graduate to a Standalone Server later without rewriting workflow code.

## Status

Early architecture & v0.1.0 development. See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full design and roadmap.

## Development

`go test ./...` runs without external services and skips the PostgreSQL tests. To include them, start PostgreSQL 17 and set `CAMILLE_TEST_POSTGRES_DSN`:

```sh
docker compose up -d --wait
export CAMILLE_TEST_POSTGRES_DSN='postgres://camille:camille@localhost:5432/camille?sslmode=disable'
go test -race ./...
docker compose down -v
```

If port 5432 is taken, set `CAMILLE_POSTGRES_PORT` to another port and use the same port in the DSN. Each test creates and drops its own schema, so runs never share data.

## License

TBD
