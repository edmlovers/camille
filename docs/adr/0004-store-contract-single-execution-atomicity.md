# The Store Contract Requires Only Single-Execution Atomicity

`storage.Store` may demand only conditional writes scoped to one **Execution**; finding ready or expired **Execution**s may return stale results. S3 offers conditional writes per object and no multi-object transaction, so a stronger contract would rule it out, while PostgreSQL and DynamoDB satisfy this one easily.

## Consequences

- Stale discovery only delays pickup. The conditional claim still guarantees a single **Lease** holder, and oldest-first ordering is best effort.
- When an **Idempotency Key** is given, the **Execution** ID is derived from `(queue, idempotency key)`, so deduplication is a create-if-absent on one **Execution** instead of a second unique index.
- Only discovery may be stale. Reading an **Execution**, its journal, or its **Signal**s must be strongly consistent, since a stale journal would re-run completed steps. DynamoDB needs consistent reads requested explicitly.
- A backend reports a write it can never accept with a distinct permanent error.
- Recovering expired **Lease**s is a separate operation from claiming ready work.
- Every commit carries a `CommitID`. Resending the last applied commit succeeds instead of returning `ErrStaleLease`, which makes a lost response safe to retry. If the commit was meant to keep the **Lease** and the **Fencing Token** has since changed, the result is still `ErrStaleLease`.
- Renewing a **Lease** never changes `Version`. A backend that stores both in one object resolves the write conflict internally and reports `ErrStaleLease` only when the **Lease** is really gone.
