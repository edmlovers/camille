# Record Step Start Only for At-Most-Once Steps

If a worker crashes after a step's side effect but before its **Checkpoint**, nobody can know whether the side effect happened. Steps therefore re-run by default. A step marked at-most-once writes a start record before it runs; if a replay finds a start without an outcome, the step is not run again and returns an "outcome unknown" error to the workflow.

Recording the start of every step was rejected: it nearly doubles storage writes, and a start record alone does not stop an ordinary step from running twice.

## What Counts as Unknown

When the side effect may have happened, the outcome is recorded as unknown and the retry policy does not apply:

- A start without an outcome, after a crash or a lost **Lease**.
- Any error returned after the step's context ended, whether through its own timeout, cancellation of the **Execution**, or worker shutdown. The error may only say that the step stopped waiting. A step that still reports success is recorded as completed, or as a lost result when that result is over the payload limit or cannot be encoded: that outcome is known too.
- An error that wraps `context.Canceled`, `context.DeadlineExceeded`, or `ErrOutcomeUnknown`. The first two usually mean that a call inside the step was cut short; the last lets the step declare the doubt itself, for example after a connection reset.
- A panic, which can happen after the side effect.
- A shutdown that interrupts the worker right after the start was recorded. The step did not run, but this is treated like any other start without an outcome.

Every other returned error is a known outcome and follows the retry policy, with a new start record per attempt. The step's author must not return a plain error when the side effect may have happened.

## Manual Retry

A **Retry** repeats a step only if nothing was recorded after its failure. For an at-most-once step whose outcome is unknown, or that started without any outcome, the store rejects the retry unless it confirms the journal sequence of that start. The confirmation is kept in the retry marker. Naming the start, rather than passing a yes/no flag, keeps a delayed or second retry from approving a later start that nobody has checked.

A step that succeeded but whose result was lost, because it is over the payload limit or cannot be encoded, is treated the same way: the outcome is known, and it is that the side effect happened, so a plain retry must not repeat it. Both cases are recorded as `step_result_lost`.

An ordinary step with a lost result also fails the **Execution** without applying the retry policy or letting the workflow catch it, since running the same code again would usually repeat the side effect and lose the result again. A plain **Retry** does run it again, as an ordinary step promises no more than at-least-once.

## Consequences

- A **Retry** offers only two choices for an unknown outcome at the end of the journal: repeat the step or leave the **Execution** as it is. It cannot record that the side effect did happen, nor hand the unknown outcome to the workflow again. A workflow that wants to survive an unknown outcome should handle it and record something, such as another step, before it can fail.
- Confirming does not stop the first run. If its worker is only stalled or partitioned, both can take effect.
- If a worker stalls or loses its **Lease** after its start was acknowledged but before the step runs, another worker can record the outcome as unknown first, and the stalled worker can then still run the step. It runs once at most, but "unknown" does not mean "finished": the side effect may still happen after the workflow has seen the error. Checking the **Lease** again would only make this window smaller. Before repeating the side effect under another step, a workflow should confirm with the external system, ideally with an idempotency key there.
- The guarantee covers one step call. A workflow that handles the error by calling the step again runs it again.
- Changing a step between ordinary and at-most-once is a journal mismatch wherever the step has recorded an event; guard the change with `Version`. An ordinary step that crashed or is still running has recorded nothing, so code that now marks it at-most-once cannot see that run and may repeat it.
- An at-most-once step costs one extra write per attempt.
