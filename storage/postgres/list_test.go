package postgres_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

func TestListExecutions(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		ctx := context.Background()
		empty, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{})
		if err != nil || empty == nil || len(empty) != 0 {
			t.Fatalf("expected an empty non-nil list, got %#v err=%v", empty, err)
		}

		for _, exec := range []storage.Execution{
			{ID: "oldest", Queue: "orders", WorkflowName: "ship", Status: storage.StatusFailed, CreatedAt: *at(-2 * time.Hour)},
			{ID: "tie-a", Queue: "orders", WorkflowName: "bill"},
			{ID: "tie-B", Queue: "orders", WorkflowName: "ship"},
			{ID: "tie_c", Queue: "emails", WorkflowName: "ship", Status: storage.StatusFailed},
			{ID: "newest", WorkflowName: "ship", CreatedAt: *at(time.Hour)},
		} {
			mustCreate(t, store, exec)
		}

		for name, tc := range map[string]struct {
			filter storage.ListExecutionsFilter
			want   []string
		}{
			"all newest first, ties by descending bytewise ID": {storage.ListExecutionsFilter{}, []string{"newest", "tie_c", "tie-a", "tie-B", "oldest"}},
			"queue":          {storage.ListExecutionsFilter{Queue: "orders"}, []string{"tie-a", "tie-B", "oldest"}},
			"default queue":  {storage.ListExecutionsFilter{Queue: storage.DefaultQueue}, []string{"newest"}},
			"status":         {storage.ListExecutionsFilter{Status: storage.StatusFailed}, []string{"tie_c", "oldest"}},
			"workflow":       {storage.ListExecutionsFilter{WorkflowName: "ship"}, []string{"newest", "tie_c", "tie-B", "oldest"}},
			"combined":       {storage.ListExecutionsFilter{Queue: "orders", Status: storage.StatusFailed, WorkflowName: "ship", Limit: 5}, []string{"oldest"}},
			"limit":          {storage.ListExecutionsFilter{Limit: 2}, []string{"newest", "tie_c"}},
			"filtered limit": {storage.ListExecutionsFilter{Queue: "orders", Limit: 1}, []string{"tie-a"}},
			"negative limit": {storage.ListExecutionsFilter{Queue: "orders", Limit: -1}, []string{"tie-a", "tie-B", "oldest"}},
			"no match":       {storage.ListExecutionsFilter{Queue: "none"}, []string{}},
		} {
			t.Run(name, func(t *testing.T) {
				executions, err := store.ListExecutions(ctx, tc.filter)
				if err != nil {
					t.Fatalf("ListExecutions: %v", err)
				}
				ids := make([]string, 0, len(executions))
				for _, exec := range executions {
					ids = append(ids, exec.ID)
					expectExecution(t, exec, mustGet(t, store, exec.ID))
				}
				if !reflect.DeepEqual(ids, tc.want) {
					t.Fatalf("expected %v, got %v", tc.want, ids)
				}
			})
		}
	})
}
