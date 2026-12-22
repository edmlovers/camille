# Record Step Start Only for At-Most-Once Steps

If a worker crashes after a step's side effect but before its **Checkpoint**, nobody can know whether the side effect happened. Steps therefore re-run by default. A step marked at-most-once writes a start record before it runs; if a replay finds a start without an outcome, the step is not run again and returns an "outcome unknown" error to the workflow.

Recording the start of every step was rejected: it nearly doubles storage writes, and a start record alone does not stop an ordinary step from running twice.
