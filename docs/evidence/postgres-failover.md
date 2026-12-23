# Evidence: PostgreSQL Failover

Evidence for release gate 1 (ARCHITECTURE.md, section 9) and issue #15. Recorded on 2026-12-23.

**Verdict: the gate is not met yet.** No acknowledged data was lost in any run with synchronous replication, and no at-most-once side effect ran twice. But when a primary cannot commit for longer than the lease TTL, live workers can lose their **Leases**, and an **Execution** can then be wrongly marked `failed`. See [Open defect](#open-defect).

## How to run

```sh
CAMILLE_FAILOVER=full go test ./storage/postgres/failovertest -count=1 -v -timeout 30m
```

`full` takes about 4 minutes, `short` about 3. Only Docker and the `postgres:17` image are needed. Without the variable, the tests are skipped. Containers, volumes, and networks have unique names and the label `camille-failover`, and each test removes its own. If the test process itself is killed, find leftovers with `docker ps -a --filter label=camille-failover` (also `docker volume ls` and `docker network ls`).

Expect `TestStandbyOutageLongerThanTheLeaseRepeatsNothing` to fail in some runs until the open defect is fixed. For that reason the suite is not part of CI; it has also not been tried on GitHub runners.

## Setup

- PostgreSQL 17.12, two nodes, `synchronous_commit=on`, `synchronous_standby_names='FIRST 1 (camille_a, camille_b)'` on both, `fsync=on`, `wal_keep_size=512MB`. New standbys are built with `pg_basebackup`.
- Three workers in one process, each with its own pool of 20 connections, `MaxConcurrency` 8, and a lease TTL of 3 s. The DSN is the one in [postgres-ha.md](../postgres-ha.md).
- 30 orders in flight. Each has four ordinary steps, one of which fails once and is retried, two at-most-once steps, a sleep, and a signal. In every fifth order, one step runs for 1.5 lease TTLs.
- Docker (Colima, 2 CPUs) on an Apple Silicon Mac.

Every write that a worker or client sees succeed is recorded in the test process when the store call returns. After each promotion, the database is compared with these records: each **Journal Event**, signal, input, and final status must exist unchanged, and no `Version` or **Fencing Token** may be lower. Side effects are counted outside the database.

The primary is killed with `SIGKILL`. Failovers alternate between a crash, where connections break, and a lost host, where they stay open and silent. Half of them also wait 5 s before promotion, which is longer than the lease TTL. The old container is removed before the standby is promoted.

## Results at commit f68feae, three full runs

| Check | Result |
|---|---|
| Failovers | 36 (6 in each of 2 tests per run) |
| Acknowledged writes, **Journal Events** | 59,807 writes with 41,548 events; none lost or changed |
| `Version` or **Fencing Token** moved backwards | 0 |
| Orders | 3,196, all `completed` with the right output and without manual action |
| Steps run more often than expected | 0, for ordinary and at-most-once steps |
| Worker restarts | 0; every worker committed again after every failover |
| Kill to promotion | 0.5 to 1.7 s, or 5.6 to 6.4 s with the extra wait |
| Kill to commits from every worker | 2.1 to 3.7 s, or 7.1 to 8.7 s with the extra wait; at most 0.5 s after the standby was attached |
| Writes acknowledged while no standby was attached | 0 |

Half of the failovers let clients in at promotion and half only after the new standby was attached.

Other tests in the same runs:

- **Returned old primary**: restarted after the promotion, it offers read-write sessions but acknowledges no write, and nothing written to it reaches the new primary.
- **Silent first host**: with `connect_timeout=2`, the second host is reached; without it, a call still fails after 10 s.
- **No standby**: `CreateExecution`, `CommitTurn`, `DeliverSignal`, `CancelExecution`, and `RetryExecution`, each sent three times, are never acknowledged, also with a `statement_timeout` of 500 ms. After the standby returns, sending them again succeeds.

One more full run at commit 98e984b, where the standby outage lasts 10 lease TTLs instead of 4, passed every test.

## Control run

The replication link is cut for 2 s under load, then the primary is killed and the standby promoted. Only `synchronous_standby_names` differs.

| Run | Replication | Writes acknowledged during the cut | Events lost, of those acknowledged | `Version` or token moved backwards |
|---|---|---|---|---|
| 1 | synchronous | 0 | 0 of 893 | 0 |
| 1 | asynchronous | 519 | 365 of 1,269 | 19 |
| 2 | synchronous | 0 | 0 of 890 | 0 |
| 2 | asynchronous | 500 | 356 of 1,258 | 19 |
| 3 | synchronous | 0 | 0 of 886 | 0 |
| 3 | asynchronous | 514 | 370 of 1,257 | 20 |

The checks therefore detect loss. The cut makes the loss repeatable: without it, the amount depends on the replication delay at the moment of the kill.

## Defects found and fixed

1. **A repeated start was acknowledged without replication.** If `CreateExecution` timed out while waiting for the standby, the row was already visible on the primary. The repeated call found it with a plain read, which does not wait, and reported success. A failover could then lose a started **Execution**. The repeated call now locks the row, so its commit waits. Tests: `TestNothingIsAcknowledgedWithoutTheStandby`, `TestRepeatedCreateIsAcknowledgedByACommitThatWaitsForReplication`.
2. **A worker could run under another worker's Fencing Token.** A claim that was never acknowledged can disappear in a failover, and the next claim gets the same token. The Poller recognized its lost claims by token only. It now renews the **Lease** first and then checks the owner. This was found by reading the code and reproduced with in-memory stores. Test: `TestUnacknowledgedClaimLostInAFailoverRunsNothingUnderAnotherWorkersToken`.

## Open defect

**Live workers can lose their Leases while the primary answers reads but cannot commit.** This happens when the only standby is down, or between a promotion and the arrival of a new standby, for longer than the lease TTL.

The Recoverer waits one lease TTL after an outage so that live workers can renew first (ADR-0005), but it takes any successful storage call, including its own read probe, as the end of the outage. Here reads succeed while renewals time out. When it then recovers **Leases**, its own commit times out too, yet it already takes effect on the primary. Observed results:

- an at-most-once step ended with an unknown outcome and its **Execution** as `failed`;
- an ordinary step ran again, in two cases after it had already finished;
- an **Execution** ended as `failed` with `max execution attempts (5) exceeded after lease expiry`.

Acknowledged data and at-most-once side effects were not affected.

`TestStandbyOutageLongerThanTheLeaseRepeatsNothing` stops the standby for 10 lease TTLs. It failed in 2 of 5 runs. With an outage of 4 lease TTLs it failed in 1 of 4 runs; the three passes are the full runs above. An earlier version of the failover test, which admitted clients at promotion and also stopped the standby once for 1.5 lease TTLs, failed in 2 of 16 short runs. In the traced one, the **Lease** was lost between the promotion and the arrival of the new standby.

It is not fixed, because the fix changes ADR-0005: only a commit that the store has acknowledged should count as the end of an outage. A prototype made the probe a small replicated write on PostgreSQL and ignored successful reads. It passed all 5 runs that alternated with the 5 runs above, which supports the diagnosis but is too few to prove the fix. A real fix also has to decide how the store contract offers such a probe.
