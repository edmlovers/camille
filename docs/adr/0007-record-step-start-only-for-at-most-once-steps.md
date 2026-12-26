# Record Step Start Only for At-Most-Once Steps

If a worker crashes after a step's side effect but before its **Checkpoint**, nobody can know whether the side effect happened. Steps therefore re-run by default. A step marked at-most-once writes a start record before it runs; if a replay finds a start without an outcome, the step is not run again and returns an "outcome unknown" error to the workflow.

Recording the start of every step was rejected: it nearly doubles storage writes, and a start record alone does not stop an ordinary step from running twice.

There is one exception. When a workflow has handled a step failure and goes on to an ordinary step, `step_failure_handled` is recorded first. That step is often a compensation, and if it took effect without leaving an outcome, a **Retry** would otherwise repeat the failed step as if nothing had followed it.

## What Counts as Unknown

When the side effect may have happened, the outcome is recorded as unknown and the retry policy does not apply:

- A start without an outcome, after a crash or a lost **Lease**.
- Any error returned after the step's context ended, whether through its own timeout, cancellation of the **Execution**, or worker shutdown. The error may only say that the step stopped waiting. A step that still reports success is recorded as completed, or as a lost result when that result is over the payload limit or cannot be encoded: that outcome is known too.
- An error that wraps `context.Canceled`, `context.DeadlineExceeded`, or `ErrOutcomeUnknown`. The first two usually mean that a call inside the step was cut short; the last lets the step declare the doubt itself, for example after a connection reset.
- A panic, which can happen after the side effect.
- A workflow primitive refused while the step ran, whatever the step returned: the work it stands for did not happen.
- A shutdown that interrupts the worker right after the start was recorded. The step did not run, but this is treated like any other start without an outcome.

A start whose step provably never ran, because the **Execution** was canceled before that start was recorded, is not unknown. It is followed by `step_retry_scheduled` with the previous attempt number, so a plain **Retry** runs the step without confirmation.

Every other returned error is a known outcome and follows the retry policy, with a new start record per attempt. The step's author must not return a plain error when the side effect may have happened.

## Manual Retry

A **Retry** repeats a step only if nothing was recorded after its failure, including that the workflow handled it. For an at-most-once step whose outcome is unknown, or that started without any outcome, the store rejects the retry unless it confirms the journal sequence of that start. The confirmation is kept in the retry marker. Naming the start, rather than passing a yes/no flag, keeps a delayed or second retry from approving a later start that nobody has checked.

A step that succeeded but whose result was lost, because it is over the payload limit or cannot be encoded, is treated the same way: the outcome is known, and it is that the side effect happened, so a plain retry must not repeat it. Both cases are recorded as `step_result_lost`.

An ordinary step with a lost result also fails the **Execution** without applying the retry policy or letting the workflow catch it, since running the same code again would usually repeat the side effect and lose the result again. A plain **Retry** does run it again, as an ordinary step promises no more than at-least-once.

## Resolution

When an operator knows that the side effect did happen, neither repeating the step nor leaving the **Execution** stopped is right. A **Resolution** names the start in the same way and supplies the step's result, which is recorded as `step_resolved` and replayed like a completed step.

- It is refused once anything follows the step in the journal, because the workflow has then acted on another outcome.
- It is final for repeats: no **Retry** can run a resolved start again. The result itself can be replaced until the workflow records its next event, because a caller that has only encoded bytes can supply a value that no worker can decode, and must be able to correct it. The replacement has to name the result it replaces, for the same reason that a confirmation names a start.
- The store cannot know the step's Go type, so it does not check the result. `sdk.ResolveStep` checks it by replaying the workflow in the caller's process. The alternative, recording a type name with every start, would break when a type is renamed or moved.
- It does not stop a stalled worker, which can still run the step late. Fencing only keeps that run out of the journal.

## Consequences

- An operator has three choices for an unknown outcome at the end of the journal: repeat the step, resolve it, or leave the **Execution** as it is. There is no way to hand the unknown outcome to the workflow again, nor to record that the side effect did not happen without repeating it. A workflow that wants to survive an unknown outcome should handle it and go on to another primitive before it can fail; from then on, the outcome is replayed and no retry can repeat the step.
- Confirming does not stop the first run. If its worker is only stalled or partitioned, both can take effect.
- If a worker stalls or loses its **Lease** after its start was acknowledged but before the step runs, another worker can record the outcome as unknown first, and the stalled worker can then still run the step. It runs once at most, but "unknown" does not mean "finished": the side effect may still happen after the workflow has seen the error. Checking the **Lease** again would only make this window smaller. Before repeating the side effect under another step, a workflow should confirm with the external system, ideally with an idempotency key there.
- The guarantee covers one step call. A workflow that handles the error by calling the step again runs it again.
- Changing a step between ordinary and at-most-once is a journal mismatch wherever the step has recorded an event; guard the change with `Version`. An ordinary step that crashed or is still running has recorded nothing, so code that now marks it at-most-once cannot see that run and may repeat it.

  ```go
  opts := []sdk.StepOption{}
  if sdk.Version(ctx, "charge-at-most-once", 0, 1) >= 1 {
  	opts = append(opts, sdk.WithAtMostOnce())
  }
  receipt, err := sdk.Step(ctx, "charge", charge, opts...)
  ```

  An **Execution** that has already recorded an event of `charge` gets 0 and keeps the ordinary step. Every other one records 1 and keeps it, in every later call and after every **Retry**. Give each change its own ID, and keep the call and the old branch until no **Execution** needs them.
- An at-most-once step costs one extra write per attempt, and an ordinary step costs one only directly after a handled step failure.
