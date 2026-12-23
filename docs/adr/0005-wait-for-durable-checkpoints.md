# Wait for Durable Checkpoints, and Let the Store Decide Lease Loss

A workflow never moves past a **Checkpoint** until the store acknowledges it. When storage fails, the worker keeps the finished step's result in memory and retries until the write succeeds, the store reports the **Lease** as lost, the store rejects the write permanently, or the process shuts down. A worker does not conclude from its own clock that the **Lease** is lost, because an outage longer than the lease TTL would then discard every running step even though no other worker could have claimed them.

## Considered Options

- **Abort the turn and wait for the lease to expire**: simpler, but every storage blip re-runs a step that had already finished.
- **Continue ahead of storage and flush later**: keeps moving during an outage, but a crash re-runs side effects such as charging a card.

## Consequences

- If only one worker loses its connection, an ordinary step can run in two places, but only one result is recorded. Steps are at-least-once unless marked otherwise (ADR-0007).
- After an outage every **Lease** looks expired. A worker that starts, or goes longer than a third of the lease TTL without any successful storage call, therefore waits one lease TTL before recovering expired **Lease**s, which gives live holders time to renew first. Isolated errors do not restart that wait, otherwise a store with a low, constant error rate would never have its crashed **Execution**s recovered.
- A claim response can arrive when most of the **Lease** has already passed. A worker therefore measures a **Lease**'s age from when it sent the request, and before it runs a step on one older than half the TTL, it renews and waits for the store's answer. Its clock decides only when to ask.
- `Engine.ProcessOnce` is a deliberate exception: it recovers expired **Lease**s without that wait, because `durabletest` drives it with a virtual clock and expects recovery as soon as the clock moves. Do not use it as a production worker loop next to `Engine.Run`: after an outage it can take over an **Execution** whose live worker has not renewed yet, which costs an **Attempt** and can repeat an ordinary step.
- Only errors that may pass are retried. A write the store can never accept, such as an oversized payload, fails the **Execution** with that error instead of holding its **Lease** forever. An unclassified error counts as one that may pass.
- Workers stop claiming new **Execution**s while storage is failing.
