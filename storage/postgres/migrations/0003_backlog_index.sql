CREATE INDEX camille_executions_backlog_idx
    ON camille_executions (queue, workflow_name, wakeup_at, created_at)
    WHERE status = 'pending' OR (status = 'waiting' AND wakeup_at IS NOT NULL);
