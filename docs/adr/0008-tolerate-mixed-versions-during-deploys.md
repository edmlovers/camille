# Tolerate Mixed Code Versions During Deploys

During a rolling deploy, old and new workers share one **Queue**. A worker therefore claims only workflows it has registered, and a journal that does not match its code releases the **Execution** back to `pending` with a growing delay and counts an **Attempt**, instead of failing it at once. Another worker with the right code can then continue it; it fails only after `MaxAttempts` without progress.

The cost is that a genuine determinism bug takes minutes rather than seconds to surface as `failed`, so every mismatch is logged with its diff immediately. An **Execution** whose workflow no worker has registered stays `pending`.

An old worker can claim the same **Execution** repeatedly, so the protection lasts as long as the delays do. By default the fifth and last attempt comes 7.5 minutes after the first mismatch; a rolling deploy that finishes sooner cannot fail an **Execution** that had no earlier **Attempt**s. Slower deploys need a longer `MismatchBackoff`, and a low `MaxAttempts` shortens the protection: with 1, the first mismatch fails the **Execution**.

A worker treats an event type it does not know as a mismatch. An event that changes how earlier events are replayed therefore needs a new type, so that older workers let go of the **Execution** instead of ignoring it. The retry marker is `execution_retried` for this reason: workers built before it re-ran failed steps skipped the earlier `retry_marker` type and would have replayed the failure. `step_failure_handled`, `step_misused` and `step_resolved` are separate types for the same reason. A worker built before `step_resolved` releases a resolved **Execution** without running the step. Finish the deploy before resolving, otherwise old workers can use up its `MaxAttempts`; a plain **Retry** then continues from the recorded result.

`Version` lets new code continue **Execution**s that older code started: where the journal already holds another event, the change did not exist yet, and `minSupported` is returned instead of a mismatch. The guarded branch must then follow the recorded path, or the next primitive reports the mismatch.

## What Counts as a Mismatch

- Any end of the workflow function while recorded events are still unreplayed: a return, an error, a panic, or a failure such as a limit. Newer code has got further than this code, so its failure says nothing about the **Execution**. The original text is kept in the error and the log. Once the whole journal is replayed, the same panic or error fails the **Execution** at once, because then it cannot be told apart from a genuine bug.
- A workflow input that this code cannot decode. The caller may already use the new type.
- A recorded step result that this code cannot decode. The step has completed, so it is never run again. This also applies right after the step ran, when a type can be encoded but not decoded; such a bug takes `MaxAttempts` to surface, and a **Retry** after a fixed deploy continues from the recorded result.

An undecodable **Signal** payload is not a mismatch: `WaitForEvent` returns the error to the workflow. A **Signal** comes from outside and is already consumed, so no other version may ever be able to read it, and treating it as a mismatch would let one malformed message end an **Execution** that no **Retry** could save. The workflow can instead reject it and wait for the next one. The price is that an old worker can act on a payload meant for newer code. Change the type of a **Signal** compatibly, or send the new type under a new name.
