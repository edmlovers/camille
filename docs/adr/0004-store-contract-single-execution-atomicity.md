# The Store Contract Requires Only Single-Execution Atomicity

`storage.Store` may demand only conditional writes scoped to one **Execution**; finding ready or expired **Execution**s may return stale results. S3 offers conditional writes per object and no multi-object transaction, so a stronger contract would rule it out, while PostgreSQL and DynamoDB satisfy this one easily.

## Consequences

- Stale discovery only delays pickup. The conditional claim still guarantees a single **Lease** holder, and oldest-first ordering is best effort.
- When an **Idempotency Key** is given, the **Execution** ID is derived from `(queue, idempotency key)`, so deduplication is a create-if-absent on one **Execution** instead of a second unique index. The workflow name is not part of the ID: a key, or an explicit ID, that already belongs to another workflow is rejected, as is an explicit ID in another **Queue**, with a permanent error, because returning that **Execution** would report work that never ran.
- Only discovery may be stale. Reading an **Execution**, its journal, or its **Signal**s must be strongly consistent, since a stale journal would re-run completed steps. DynamoDB needs consistent reads requested explicitly.
- A backend reports a write it can never accept with a distinct permanent error. Names are checked by shared code with one limit for all backends, so that a step never runs under a key that its backend cannot store.
- Recovering expired **Lease**s is a separate operation from claiming ready work.
- Every commit carries a `CommitID`. Resending the last applied commit succeeds instead of returning `ErrStaleLease`, which makes a lost response safe to retry. If the commit was meant to keep the **Lease** and the **Fencing Token** has since changed, the result is still `ErrStaleLease`.
- Every **Retry** carries an ID, stored in the retry marker it appends to the journal. Resending it succeeds without a second marker for as long as the **Execution** exists, even after it has run or failed again, and needs no extra table or index. The price is that a retry reads the outline of one journal, which the journal limit bounds. An ID is known only once its retry was applied: a rejected retry leaves no trace, and an ID reused with a different confirmation is rejected.
- A **Signal** ID that is resent with another name or payload is rejected with a permanent error. Dropping it silently would tell the sender that a message was delivered which no workflow will ever see.
- A commit that keeps the **Lease** reports whether cancellation was requested. The commit reads that flag under its lock anyway, and waiting for the next renewal let new side effects start after the caller's cancel had succeeded.
- Renewing a **Lease** never changes `Version`. A backend that stores both in one object resolves the write conflict internally and reports `ErrStaleLease` only when the **Lease** is really gone.
