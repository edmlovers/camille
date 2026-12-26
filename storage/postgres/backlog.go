package postgres

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

const (
	maxBacklogWorkflows = 1000

	canBecomeReady = "(status = 'pending' OR (status = 'waiting' AND wakeup_at IS NOT NULL))"

	readInIndexOrder = "SET LOCAL enable_sort = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_seqscan = off; SET LOCAL jit = off"
)

func (s *Store) MeasureBacklog(ctx context.Context, queue string, limit int) ([]storage.WorkflowBacklog, error) {
	if err := storage.ValidateName(storage.NameQueue, queue); err != nil {
		return nil, describe("measure backlog", err)
	}
	if queue == "" {
		queue = storage.DefaultQueue
	}
	if limit <= 0 {
		return nil, nil
	}
	var backlogs []storage.WorkflowBacklog
	err := s.inTx(ctx, "measure backlog", func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, readInIndexOrder); err != nil {
			return err
		}
		var err error
		backlogs, err = readyByWorkflow(ctx, tx, queue, s.now(), limit)
		return err
	})
	if err != nil || len(backlogs) == 0 {
		return nil, err
	}
	for i := range backlogs {
		backlogs[i].OldestReadySince = toStoredTime(backlogs[i].OldestReadySince)
	}
	slices.SortFunc(backlogs, func(a, b storage.WorkflowBacklog) int { return strings.Compare(a.WorkflowName, b.WorkflowName) })
	return backlogs, nil
}

func readyByWorkflow(ctx context.Context, q querier, queue string, now time.Time, limit int) ([]storage.WorkflowBacklog, error) {
	rows, err := q.Query(ctx, `
		WITH RECURSIVE workflow (name, position) AS (
			SELECT (
				SELECT workflow_name FROM camille_executions
				WHERE queue = $1 AND `+canBecomeReady+`
				ORDER BY workflow_name LIMIT 1
			), 1
			UNION ALL
			SELECT (
				SELECT workflow_name FROM camille_executions
				WHERE queue = $1 AND `+canBecomeReady+` AND workflow_name > workflow.name
				ORDER BY workflow_name LIMIT 1
			), position + 1
			FROM workflow WHERE name IS NOT NULL AND position < $4
		)
		SELECT workflow.name, LEAST(count(*), $3), min(ready.since)
		FROM workflow CROSS JOIN LATERAL (
			(SELECT updated_at AS since FROM camille_executions
			WHERE queue = $1 AND workflow_name = workflow.name AND status = 'pending' AND wakeup_at IS NULL
			ORDER BY wakeup_at, created_at LIMIT $3)
			UNION ALL
			(SELECT wakeup_at FROM camille_executions
			WHERE queue = $1 AND workflow_name = workflow.name AND `+canBecomeReady+` AND wakeup_at <= $2
			ORDER BY wakeup_at LIMIT $3)
		) AS ready
		GROUP BY workflow.name`, queue, now, int64(limit), maxBacklogWorkflows)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[storage.WorkflowBacklog])
}
