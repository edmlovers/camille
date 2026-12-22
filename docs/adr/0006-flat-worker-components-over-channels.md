# Flat Worker Components Connected by Channels

A worker is five peer components in one process, connected by bounded Go channels: Poller, Runner, Checkpointer, Heartbeater, and Recoverer. `Engine` only wires, starts, and stops them. The shape follows asynq's processor, syncer, heartbeater, and recoverer.

It deliberately differs from asynq's syncer in two ways. asynq writes after a task has finished, so it can hand off the write, retry sequentially, and drop a request past its deadline. Camille writes in the middle of a workflow, so the Runner waits for the reply, a **Checkpoint** is never dropped because time ran out, and writes are ordered within an **Execution** but concurrent across them, so one stuck write cannot block the others.

## Considered Options

- **A separate checkpoint service**: rejected because it would need its own HA, and buffering to its own disk would make it a second storage system.

## Consequences

- Channels coordinate; they are not durable. Only a store acknowledgement counts.
- Shutdown stops senders before receivers: Poller and Recoverer, Runner, Checkpointer, then Heartbeater, which keeps **Lease**s alive while the last **Checkpoint**s are written.
- A step error caused by the worker's own shutdown is not a step outcome and is never recorded. Once the step has returned, the **Execution** is released to `pending` without counting an **Attempt**, so frequent deploys do not create poison pills.
