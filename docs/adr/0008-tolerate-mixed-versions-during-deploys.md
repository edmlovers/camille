# Tolerate Mixed Code Versions During Deploys

During a rolling deploy, old and new workers share one **Queue**. A worker therefore claims only workflows it has registered, and a journal that does not match its code releases the **Execution** back to `pending` with a growing delay and counts an **Attempt**, instead of failing it at once. Another worker with the right code can then continue it; it fails only after `MaxAttempts` without progress.

The cost is that a genuine determinism bug takes minutes rather than seconds to surface as `failed`, so every mismatch is logged with its diff immediately. An **Execution** whose workflow no worker has registered stays `pending`.
