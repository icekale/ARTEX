package db

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestListTasksBulkHydratesTaskContext(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Skipf("postgres unavailable (%v) - skipping", err)
	}
	defer d.Close()

	stamp := time.Now().UnixNano()
	profileID, err := d.SaveProfile(&LLMProfile{
		Name: fmt.Sprintf("bulk-list-profile-%d", stamp), Format: "openai", Model: "test", APIKey: "test-key",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.DeleteProfile(profileID) })
	source, err := d.CreateTask(fmt.Sprintf("bulk-list-source-%d", stamp), "goal", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.DeleteTask(source.ID) })
	companyID, _, err := d.Companies().UpsertCompany(fmt.Sprintf("Bulk List Company %d", stamp), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Companies().DeleteCompany(companyID) })
	child, err := d.CreateTaskWithOptions("bulk-list-child", "goal", TaskCreateOptions{
		LLMProfileIDs: []int64{profileID},
		SourceTaskIDs: []int64{source.ID},
		CompanyIDs:    []int64{companyID},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.DeleteTask(child.ID) })

	tasks, err := d.ListTasks()
	if err != nil {
		t.Fatal(err)
	}
	var got *Task
	for _, task := range tasks {
		if task.ID == child.ID {
			got = task
			break
		}
	}
	if got == nil {
		t.Fatalf("task %d missing from list", child.ID)
	}
	if len(got.LLMProfileIDs) != 1 || got.LLMProfileIDs[0] != profileID ||
		got.ActiveLLMProfileID == nil || *got.ActiveLLMProfileID != profileID || got.LLMFailoverState != "ready" {
		t.Fatalf("LLM context was not bulk hydrated: %+v", got)
	}
	if len(got.SourceTaskIDs) != 1 || got.SourceTaskIDs[0] != source.ID {
		t.Fatalf("source task context was not bulk hydrated: %v", got.SourceTaskIDs)
	}
	if len(got.CompanyIDs) != 1 || got.CompanyIDs[0] != companyID {
		t.Fatalf("company context was not bulk hydrated: %v", got.CompanyIDs)
	}
}

func TestTaskListMetricsAll(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Skipf("postgres unavailable (%v) - skipping", err)
	}
	defer d.Close()

	task, err := d.CreateTask("task-list-metrics", "goal", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.DeleteTask(task.ID) })

	resultAt := time.Now().Add(-2 * time.Second).Truncate(time.Second)
	latestAt := resultAt.Add(time.Second).Add(750 * time.Millisecond)
	sameSecondEarlier := latestAt.Add(-400 * time.Millisecond)
	if _, err := d.Exec(`
INSERT INTO activity(
    exploration_id, kind, input_tokens, output_tokens,
    cache_read_tokens, cache_write_tokens, created_at
) VALUES ($1,'result',11,7,3,2,$2),
          ($1,'tool_result',999,999,999,999,$3),
          ($1,'thinking',1,1,1,1,$4)`,
		task.ExplorationID, resultAt, latestAt, sameSecondEarlier); err != nil {
		t.Fatal(err)
	}
	var bareEpoch, qualifiedEpoch int64
	if err := d.QueryRow(`
SELECT
    (SELECT EXTRACT(EPOCH FROM created_at)::bigint
     FROM activity WHERE exploration_id=$1 ORDER BY created_at DESC LIMIT 1),
    (SELECT EXTRACT(EPOCH FROM activity.created_at)::bigint
     FROM activity WHERE exploration_id=$1 ORDER BY activity.created_at DESC LIMIT 1)`,
		task.ExplorationID).Scan(&bareEpoch, &qualifiedEpoch); err != nil {
		t.Fatal(err)
	}
	// ::bigint rounds half away from zero. Ordering by the timestamp and
	// ordering by that rounded alias select the same returned epoch.
	if bareEpoch != qualifiedEpoch || bareEpoch != roundedEpoch(latestAt) {
		t.Fatalf("epoch bare=%d qualified=%d want %d", bareEpoch, qualifiedEpoch, roundedEpoch(latestAt))
	}
	if _, err := d.Exec(`
INSERT INTO exploration_nodes(exploration_id, kind, payload, state)
VALUES ($1,'goal','{}','met'), ($1,'goal','{}','open')`, task.ExplorationID); err != nil {
		t.Fatal(err)
	}

	all, err := d.TaskListMetricsAll()
	if err != nil {
		t.Fatal(err)
	}
	metrics, ok := all[task.ExplorationID]
	if !ok {
		t.Fatalf("metrics for exploration %d missing", task.ExplorationID)
	}
	if metrics.Tokens.InputTokens != 11 || metrics.Tokens.OutputTokens != 7 ||
		metrics.Tokens.CacheReadTokens != 3 || metrics.Tokens.CacheWriteTokens != 2 {
		t.Fatalf("unexpected token metrics: %+v", metrics.Tokens)
	}
	if metrics.LastActivity != roundedEpoch(latestAt) {
		t.Fatalf("last activity=%d, want %d", metrics.LastActivity, roundedEpoch(latestAt))
	}
	if metrics.Goals.Total != 2 || metrics.Goals.Met != 1 {
		t.Fatalf("unexpected goal metrics: %+v", metrics.Goals)
	}

	filtered, err := d.TaskListMetricsFor([]int64{task.ExplorationID})
	if err != nil {
		t.Fatal(err)
	}
	if filtered[task.ExplorationID] != metrics {
		t.Fatalf("TaskListMetricsFor=%+v, TaskListMetricsAll=%+v", filtered[task.ExplorationID], metrics)
	}
}

// TestTaskListMetricsLatestActivityUsesIndex locks the planner shape that keeps
// GET /api/tasks off a per-task sort of activity. Sorting the epoch alias cannot
// use idx_act_latest; ordering by activity.created_at can.
func TestTaskListMetricsLatestActivityUsesIndex(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Skipf("postgres unavailable (%v) - skipping", err)
	}
	defer d.Close()

	tx, err := d.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.Exec(`SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`SET LOCAL enable_bitmapscan = off`); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{"", " AND task.exploration_id = ANY($1::bigint[])"} {
		query := `EXPLAIN (FORMAT JSON) ` + taskListMetricsQuery(extra)
		var raw string
		var err error
		if strings.Contains(extra, "$1") {
			err = tx.QueryRow(query, []int64{0}).Scan(&raw)
		} else {
			err = tx.QueryRow(query).Scan(&raw)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := assertLatestActivityIndexPlan(raw); err != nil {
			t.Fatalf("%v\nplan: %s", err, raw)
		}
	}
}

// roundedEpoch matches PostgreSQL's numeric-to-bigint cast of EXTRACT(EPOCH):
// round to nearest, with ties away from zero.
func roundedEpoch(ts time.Time) int64 {
	sec := ts.Unix()
	if ts.Nanosecond() < 500_000_000 {
		return sec
	}
	if sec < 0 {
		return sec - 1
	}
	return sec + 1
}

func assertLatestActivityIndexPlan(raw string) error {
	var docs []any
	if err := json.Unmarshal([]byte(raw), &docs); err != nil {
		return err
	}
	sawIndex := false
	var walk func(any) error
	walk = func(node any) error {
		switch n := node.(type) {
		case map[string]any:
			if keys, ok := n["Sort Key"].([]any); ok {
				for _, key := range keys {
					text := strings.ToLower(fmt.Sprint(key))
					if strings.Contains(text, "extract") {
						return fmt.Errorf("sort key %q is the epoch expression, so idx_act_latest cannot provide the order", key)
					}
				}
			}
			if n["Index Name"] == "idx_act_latest" {
				sawIndex = true
			}
			for _, child := range n {
				if err := walk(child); err != nil {
					return err
				}
			}
		case []any:
			for _, child := range n {
				if err := walk(child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(docs); err != nil {
		return err
	}
	if !sawIndex {
		return fmt.Errorf("plan did not use idx_act_latest")
	}
	return nil
}
