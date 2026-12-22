# Use Application-Injected Clock Instead of PostgreSQL NOW()

Pass `clock.Now().UTC()` from the Go `storage.Clock` interface as a SQL query parameter (`$now`) for all timestamps, lease expirations, and wakeup checks in `storage/postgres`, rather than calling PostgreSQL's `NOW()`.

This keeps production and test SQL paths identical, allows `storage/postgres` to pass the virtual-clock `storagetest` conformance suite unchanged, and enables deterministic clock-skew chaos tests. Because all lease renewals and turn commits are protected by monotonic fencing tokens (`LeaseToken`) and CAS (`Version`), slight wall-clock drift between workers in production cannot violate safety.
