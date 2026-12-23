# Evidence: PostgreSQL Failover

Evidence for release gate 1 (ARCHITECTURE.md, section 9) and issue #15. Recorded on 2026-12-23.

**Verdict: the gate is met for the tested setup.** With synchronous replication, repeated kills of the primary under load lost no acknowledged **Journal Event**, wrongly failed no **Execution**, and repeated no step. The suite found three defects in Camille, all fixed. See [Limits](#limits) for what was not tested.

## How to run

```sh
CAMILLE_FAILOVER=full go test ./storage/postgres/failovertest -count=1 -v -timeout 30m
```

`full` takes about 4 minutes, `short` about 3. Only Docker and the `postgres:17` image are needed. Without the variable, the tests are skipped. Containers, volumes, and networks have unique names and the label `camille-failover`, and each test removes its own. If the test process itself is killed, find leftovers with `docker ps -a --filter label=camille-failover` (also `docker volume ls` and `docker network ls`).

CI runs the short mode as the job `failover`. Before it was added, the short mode passed three times in a row as a Linux binary in a container on the same 2-CPU Docker host. It has not run on GitHub's runners yet.

## Setup

- PostgreSQL 17.12, two nodes, `synchronous_commit=on`, `synchronous_standby_names='FIRST 1 (camille_a, camille_b)'` on both, `fsync=on`, `wal_keep_size=512MB`. New standbys are built with `pg_basebackup`.
- Three workers in one process, each with its own pool of 20 connections, `MaxConcurrency` 8, and a lease TTL of 3 s. The DSN is the one in [postgres-ha.md](../postgres-ha.md).
- 30 orders in flight. Each has four ordinary steps, one of which fails once and is retried, two at-most-once steps, a sleep, and a signal. In every fifth order, one step runs for 1.5 lease TTLs.
- Docker (Colima, 2 CPUs) on an Apple Silicon Mac.

Every write that a worker or client sees succeed is recorded in the test process when the store call returns. After each promotion, the database is compared with these records: each **Journal Event**, signal, input, and final status must exist unchanged, and no `Version` or **Fencing Token** may be lower. Side effects are counted outside the database.

The primary is killed with `SIGKILL`. Failovers alternate between a crash, where connections break, and a lost host, where they stay open and silent. Half of them also wait 5 s before promotion, which is longer than the lease TTL. The old container is removed before the standby is promoted.

## Results at commit b9b2eb1, three full runs

All tests passed in all three runs.

| Check | Result |
|---|---|
| Failovers | 36 (6 in each of 2 tests per run) |
| Acknowledged writes, **Journal Events** | 59,748 writes with 41,495 events; none lost or changed |
| `Version` or **Fencing Token** moved backwards | 0 |
| Orders | 3,192, all `completed` with the right output and without manual action |
| Steps run more often than expected | 0, for ordinary and at-most-once steps |
| Worker restarts | 0; every worker committed again after every failover |
| Kill to promotion | 0.5 to 1.3 s, or 5.5 to 6.5 s with the extra wait |
| Kill to commits from every worker | 2.0 to 3.4 s, or 7.0 to 8.4 s with the extra wait; at most 0.6 s after the standby was attached |
| Writes acknowledged while no standby was attached | 0 |

Half of the failovers let clients in at promotion and half only after the new standby was attached.

Other tests in the same runs:

- **Returned old primary**: restarted after the promotion, it offers read-write sessions but acknowledges no write, and nothing written to it reaches the new primary.
- **Silent first host**: with `connect_timeout=2`, the second host is reached; without it, a call still fails after 10 s.
- **No standby**: `Probe`, `CreateExecution`, `CommitTurn`, `DeliverSignal`, `CancelExecution`, and `RetryExecution`, each sent three times, are never acknowledged, also with a `statement_timeout` of 500 ms and for a role that has only table privileges. After the standby returns, sending them again succeeds.

## Standby outage: before and after the fix

`TestStandbyOutageLongerThanTheLeaseRepeatsNothing` stops the only standby for 10 lease TTLs under load. The primary then answers reads but acknowledges no commit. Versions were run one after another, alternating while both had runs left.

| Version | Runs | Failed |
|---|---|---|
| Before the fix (98e984b), measured earlier | 5 | 2 |
| Before the fix (98e984b), alternating with the fix | 15 | 6 |
| With the fix (b9b2eb1) | 20 | 0 |
| With the fix (b9b2eb1), in the three full runs | 3 | 0 |

Before the fix, 8 of 20 runs failed. At that rate, 23 clean runs in a row would happen by chance about once in 100,000 tries. The 23 runs with the fix covered 2,228 orders and 28,964 acknowledged events. Every failure before the fix was an **Execution** wrongly marked `failed`, six of the eight runs with `max execution attempts (5) exceeded after lease expiry` and the others with an unknown at-most-once outcome.

## Control run

The replication link is cut for 2 s under load, then the primary is killed and the standby promoted. Only `synchronous_standby_names` differs.

| Run | Replication | Writes acknowledged during the cut | Events lost, of those acknowledged | `Version` or token moved backwards |
|---|---|---|---|---|
| 1 | synchronous | 0 | 0 of 905 | 0 |
| 1 | asynchronous | 519 | 370 of 1,270 | 19 |
| 2 | synchronous | 0 | 0 of 881 | 0 |
| 2 | asynchronous | 522 | 365 of 1,274 | 20 |
| 3 | synchronous | 0 | 0 of 906 | 0 |
| 3 | asynchronous | 533 | 375 of 1,270 | 18 |

The checks therefore detect loss. The cut makes the loss repeatable: without it, the amount depends on the replication delay at the moment of the kill.

## Defects found and fixed

1. **A repeated start was acknowledged without replication.** If `CreateExecution` timed out while waiting for the standby, the row was already visible on the primary. The repeated call found it with a plain read, which does not wait, and reported success. A failover could then lose a started **Execution**. The repeated call now locks the row, so its commit waits. Tests: `TestNothingIsAcknowledgedWithoutTheStandby`, `TestRepeatedCreateIsAcknowledgedByACommitThatWaitsForReplication`.
2. **A worker could run under another worker's Fencing Token.** A claim that was never acknowledged can disappear in a failover, and the next claim gets the same token. The Poller recognized its lost claims by token only. It now renews the **Lease** first and then checks the owner. This was found by reading the code and reproduced with in-memory stores. Test: `TestUnacknowledgedClaimLostInAFailoverRunsNothingUnderAnotherWorkersToken`.

3. **Live workers could lose their Leases while the primary answered reads but could not commit.** Workers took successful reads for the end of an outage and, after one lease TTL, recovered **Leases** that live workers had not been able to renew. The recovery timed out too, but had already taken effect on the primary. Executions were then marked `failed`, and in some runs ordinary steps ran again. Now only an acknowledged write ends an outage, and a worker without recent writes sends `Probe` (ADR-0005). Tests: `TestStandbyOutageLongerThanTheLeaseRepeatsNothing`, and the chaos scenarios `LiveWorkerKeepsLeaseWhileStorageOnlyReads` and `LiveWorkerKeepsLeaseWhileEmptyCallsSucceed`, which fail every time without the fix, on memory and on PostgreSQL.

## Limits

- The lease TTL was 3 s, not the default 30 s, and all nodes ran on one machine.
- Not tested: three nodes, failover tools such as Patroni, TLS, and an operating system crash of a node.
- An administrator who cancels a commit that waits for the standby causes a false acknowledgement. Camille cannot detect it; see [postgres-ha.md](../postgres-ha.md).
