# Tolerate Mixed Code Versions During Deploys

During a rolling deploy, old and new workers share one **Queue**. A worker therefore claims only workflows it has registered, and a journal that does not match its code releases the **Execution** back to `pending` with a growing delay and counts an **Attempt**, instead of failing it at once. Another worker with the right code can then continue it; it fails only after `MaxAttempts` without progress.

The cost is that a genuine determinism bug takes minutes rather than seconds to surface as `failed`, so every mismatch is logged with its diff immediately. An **Execution** whose workflow no worker has registered stays `pending`.

An old worker can claim the same **Execution** repeatedly, so the protection lasts as long as the delays do. By default the fifth and last attempt comes 7.5 minutes after the first mismatch; a rolling deploy that finishes sooner cannot fail an **Execution** that had no earlier **Attempt**s. Slower deploys need a longer `MismatchBackoff`, and a low `MaxAttempts` shortens the protection: with 1, the first mismatch fails the **Execution**.

A worker treats an event type it does not know as a mismatch. An event that changes how earlier events are replayed therefore needs a new type, so that older workers let go of the **Execution** instead of ignoring it. The retry marker is `execution_retried` for this reason: workers built before it re-ran failed steps skipped the earlier `retry_marker` type and would have replayed the failure.
