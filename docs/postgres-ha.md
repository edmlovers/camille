# Running Camille on Highly Available PostgreSQL

Camille does not replicate data itself (ADR-0003). It relies on PostgreSQL never to lose a commit that it has acknowledged. This guide lists the settings under which that holds, and what happens during a failover. The measurements are in [evidence/postgres-failover.md](evidence/postgres-failover.md).

> **Known defect.** If the primary answers reads but cannot commit for longer than the lease TTL, for example because its only standby is down, Camille can revoke the **Lease** of a live worker. No acknowledged data is lost and no at-most-once side effect runs twice, but ordinary steps can run again and an **Execution** interrupted during an at-most-once step can end as `failed`. See [When commits stall](#when-commits-stall) for how to avoid it.

## Supported settings

| Setting | Value | Why |
|---|---|---|
| `synchronous_commit` | `on` or `remote_apply` | A commit is reported only after a synchronous standby has flushed it. |
| `synchronous_standby_names` | Named standbys, for example `ANY 1 (node_b, node_c)`, on **every** node | If it is empty, `synchronous_commit = on` silently means local durability only. |
| `fsync`, `full_page_writes` | `on` | Without them, a crash can corrupt or lose acknowledged data. |
| Old primary | Stopped and fenced **before** promotion | See [Failover procedure](#failover-procedure). |

Not supported, because acknowledged data can be lost: `synchronous_commit` set to `off`, `local`, or `remote_write` (the last loses data if the standby's operating system crashes), also when set per role, per database, or in the DSN; an empty `synchronous_standby_names`; and any failover tool that empties it when no standby is available. In Patroni, that means using `synchronous_mode_strict`, not only `synchronous_mode`.

Further rules:

- Never use `*` as a standby name, and never give `pg_basebackup` or `pg_receivewal` a listed name. Those tools can report flushed WAL and would then count as a synchronous standby. `pg_basebackup --write-recovery-conf` copies its own `application_name`, so set `primary_conninfo` separately.
- Set `synchronous_standby_names` on the standby before it is promoted. Otherwise the new primary acknowledges commits that exist only on itself.
- Promote only a standby that was synchronous. With `ANY 1 (...)`, compare `pg_last_wal_receive_lsn()` on all standbys and promote the most advanced one.
- Keep WAL for a disconnected standby with a replication slot or `wal_keep_size`.
- Use three nodes with `ANY 1` in production. The tests use two; with two, losing the standby stops all commits.

### What PostgreSQL guarantees

The [documentation](https://www.postgresql.org/docs/17/warm-standby.html#SYNCHRONOUS-REPLICATION) promises that the application receives no acknowledgement until the synchronous standbys have received the WAL. It does not promise more:

- **The commit is already durable on the primary while it waits.** If the wait is canceled, the transaction becomes visible to others without being replicated. If the primary crashes and restarts, waiting transactions are committed as well.
- **A canceled wait is reported as success**, with only a warning. Camille's timeouts are safe, because the client that gives up closes its connection and never reads that answer; it sends the same request again, and that request waits for the standby. `statement_timeout` is also safe, since it does not cover the commit. An administrator's `pg_cancel_backend()` is **not** safe: Camille receives a false acknowledgement. Never cancel a backend whose `wait_event` is `SyncRep`.
- **Emptying `synchronous_standby_names` releases all waiting commits** without replication.
- **When every listed standby is down, commits wait without limit.** Camille's calls time out and are repeated. Nothing is acknowledged.
- **Reads do not wait.** A status read just before a failover can show a commit that was never acknowledged and does not survive.

## Connection string

```text
postgres://camille:SECRET@node-a:5432,node-b:5432/camille?target_session_attrs=read-write&connect_timeout=2&pool_max_conns=20&pool_ping_timeout=1s&idle_in_transaction_session_timeout=10s&tcp_keepalives_idle=10&tcp_keepalives_interval=5&tcp_keepalives_count=3
```

Add your TLS settings. pgx accepts this DSN in `postgres.Open` and `pgxpool.New`.

- **`target_session_attrs=read-write` with all hosts** makes pgx try the hosts in order and skip standbys. Workers find the new primary without a restart. A virtual IP or a proxy that routes to the primary works too, as long as it is switched only after the old primary is fenced.
- **`connect_timeout` is required.** It applies per host. Without it, pgxpool waits 2 minutes for a host that does not answer before it tries the next one. Keep it below a third of the lease TTL.
- **`pool_max_conns`** must be above 2 × `MaxConcurrency`, since each running **Execution** can have one write and one renewal in flight. Add about 4 for polling, recovery, and client calls: 20 for the default `MaxConcurrency` of 8. Without this setting, pgxpool uses the larger of 4 and the number of CPUs, which is too few. Size `max_connections` for all workers together, on every node.
- **`pool_ping_timeout`** limits the check of an idle connection to a dead host, which otherwise uses up a whole storage call.
- **`idle_in_transaction_session_timeout`** makes PostgreSQL drop a transaction whose worker vanished, which would otherwise keep its row locks. Keep it below the lease TTL. It does not affect a commit that waits for a standby.
- **`tcp_keepalives_*`** in the DSN are server settings: they let PostgreSQL notice a dead worker. On the client side, Go enables keepalives by default, and Camille does not depend on them: every storage call has its own timeout, starting at a third of the lease TTL (at least 1 s).

## Failover procedure

1. Stop the old primary and make sure that it cannot come back: power it off, or remove its storage and network access.
2. Promote the most advanced synchronous standby.
3. Attach a standby to the new primary.
4. Let clients reach the new primary, for example by switching the proxy or opening the firewall. With at least one other standby that follows the new primary within the lease TTL, clients can be let in at promotion.
5. Rebuild the old primary as a new standby, with `pg_basebackup` or `pg_rewind`.

**Fencing is not optional.** An old primary that returns still accepts connections and reports itself as read-write, so workers may choose it if it comes first in the DSN. As long as its listed standby does not follow it, it acknowledges no write, but it serves outdated reads and definite rejections, such as a lost **Lease**.

## What to expect during a failover

- Running steps continue. Their results stay in memory, and the **Checkpoint** is repeated until the new primary accepts it. New work is not claimed.
- Starting an **Execution** or sending a **Signal** returns an error after at most 10 s. Send it again with the same execution ID, idempotency key, or signal ID.
- Logs show `storage call failed, retrying` and `lease renewal failed, retrying`. These are normal during the outage.
- Workers resume by themselves, usually within a few seconds of the first commit that the new primary can accept.
- **Executions** of a worker that crashed are recovered later than usual: after an outage, workers wait one lease TTL before they recover expired **Leases**.
- An outage of the whole database may last longer than the lease TTL without repeating a step.

## When commits stall

A primary without a synchronous standby still answers reads. Workers then conclude that storage is healthy, wait one lease TTL, and recover **Leases** that look expired only because their live holders could not renew them. Until this is fixed:

- Run at least two synchronous standbys with `ANY 1`, so that losing one does not stop commits.
- After a promotion, keep clients away until a standby is attached (step 4), unless another standby follows at once.
- Use a lease TTL longer than the time it takes to restore a standby. The default is 30 s; a longer TTL delays the recovery of crashed workers by the same amount.
- Alert when no row of `pg_stat_replication` has `sync_state` `sync` or `quorum`, and act within the lease TTL.
- If an **Execution** failed because an at-most-once outcome is unknown, check the external system, then use a **Retry** with confirmation.
