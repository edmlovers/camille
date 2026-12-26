# Camille

Core domain vocabulary for Camille, a durable execution engine with turn-based journal replay and pluggable storage.

## Language

**Execution**:
A single durable run of a workflow with a unique identity, input, lifecycle status, and append-only history.
_Avoid_: Job, task, workflow instance, run

**Turn**:
One continuous stretch of work on an **Execution** under a single **Lease**, spanning any number of steps and **Checkpoint**s until the **Execution** parks, reaches a terminal state, or the **Lease** is lost.
_Avoid_: Tick, cycle, batch

**Journal Event**:
An immutable, sequentially numbered record appended to an **Execution**'s history to capture the outcome of a durable primitive for deterministic replay.
_Avoid_: Log entry, audit event, history item

**Checkpoint**:
A durable write of new **Journal Event**s that storage has acknowledged, before which the **Execution** may not advance.
_Avoid_: Snapshot, savepoint, sync

**Attempt**:
The count of consecutive unproductive claims of an **Execution**, ended by **Lease** expiry or a journal mismatch, with no new **Journal Event** in between; reaching the limit marks the **Execution** as a poison pill.
_Avoid_: Retry count, step attempt

**At-Most-Once Step**:
A step that records its start before it runs and runs again only if it returned a known error; when its side effect may have happened, only a **Retry** that confirms that start repeats it, or a **Resolution** settles it.
_Avoid_: Exactly-once step, non-retryable step

**Retry**:
An operator's request to resume a failed or canceled **Execution**, recorded once per retry ID as a marker **Journal Event** that makes a step failure run again unless the workflow has moved past it.
_Avoid_: Restart, replay, step attempt

**Resolution**:
An operator's statement that the side effect of an **At-Most-Once Step** did happen, which records the result the operator supplies for a named start and resumes the **Execution** without running the step again.
_Avoid_: Manual completion, override, skip

**Lease**:
A time-bounded exclusive claim held by a worker over a running **Execution**, extended periodically by heartbeat renewal.
_Avoid_: Lock, reservation

**Fencing Token**:
A monotonically increasing number (`LeaseToken`) issued on each **Lease** claim and checked on every renewal and **Turn** commit to reject stale zombie workers.
_Avoid_: Lock token, generation ID

**Signal**:
An external, idempotently delivered message addressed to an **Execution** by name and consumed in FIFO order.
_Avoid_: Event, webhook, message

**Queue**:
A logical routing partition used to group **Execution**s and scope **Idempotency Key** uniqueness and worker polling.
_Avoid_: Topic, channel, pool

**Backlog**:
The **Execution**s of a **Queue** that could start now but that no worker has claimed yet, not those still sleeping, backing off, or waiting for a **Signal**.
_Avoid_: Queue length, pending count, lag

**Idempotency Key**:
An optional caller-supplied key, unique within a **Queue**, that prevents duplicate **Execution** creation on retried triggers and belongs to one workflow.
_Avoid_: Deduplication key, request ID
