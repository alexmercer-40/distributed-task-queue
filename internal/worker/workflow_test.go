package worker

import (
	"testing"

	"github.com/task-queue/internal/models"
)

// resolveReadySteps mirrors the workflow resolution logic from ResolveWorkflowStep
// to test the DAG dependency algorithm in isolation.
func resolveReadySteps(steps []models.WorkflowStep, completedJobID string) []int {
	for i, step := range steps {
		if step.JobID == completedJobID {
			steps[i].Status = models.StatusCompleted
			break
		}
	}

	var readyIdx []int
	for i, step := range steps {
		if step.Status != models.StatusQueued {
			continue
		}
		ready := true
		for _, dep := range step.DependsOn {
			if dep >= len(steps) || steps[dep].Status != models.StatusCompleted {
				ready = false
				break
			}
		}
		if ready {
			readyIdx = append(readyIdx, i)
		}
	}
	return readyIdx
}

func TestLinearWorkflow(t *testing.T) {
	// A → B → C (linear chain)
	steps := []models.WorkflowStep{
		{Index: 0, JobID: "job-0", Type: "task_a", Status: models.StatusProcessing},
		{Index: 1, Type: "task_b", DependsOn: []int{0}, Status: models.StatusQueued},
		{Index: 2, Type: "task_c", DependsOn: []int{1}, Status: models.StatusQueued},
	}

	// Complete step 0 → step 1 should be ready
	ready := resolveReadySteps(steps, "job-0")
	if len(ready) != 1 || ready[0] != 1 {
		t.Errorf("after step 0 completes: expected [1], got %v", ready)
	}

	// Step 2 should NOT be ready (step 1 still queued)
	for _, idx := range ready {
		if idx == 2 {
			t.Error("step 2 should not be ready yet")
		}
	}
}

func TestFanOutWorkflow(t *testing.T) {
	// A → B, A → C (fan-out: one parent, two children)
	steps := []models.WorkflowStep{
		{Index: 0, JobID: "job-0", Type: "fetch", Status: models.StatusProcessing},
		{Index: 1, Type: "process_a", DependsOn: []int{0}, Status: models.StatusQueued},
		{Index: 2, Type: "process_b", DependsOn: []int{0}, Status: models.StatusQueued},
	}

	ready := resolveReadySteps(steps, "job-0")
	if len(ready) != 2 {
		t.Errorf("expected 2 steps ready after fan-out, got %d: %v", len(ready), ready)
	}
}

func TestFanInWorkflow(t *testing.T) {
	// A, B → C (fan-in: two parents, one child)
	steps := []models.WorkflowStep{
		{Index: 0, JobID: "job-0", Type: "fetch_a", Status: models.StatusCompleted},
		{Index: 1, JobID: "job-1", Type: "fetch_b", Status: models.StatusProcessing},
		{Index: 2, Type: "merge", DependsOn: []int{0, 1}, Status: models.StatusQueued},
	}

	// Only step 0 complete — step 2 NOT ready
	ready := resolveReadySteps(steps, "job-1")
	if len(ready) != 1 || ready[0] != 2 {
		t.Errorf("expected step 2 ready after both deps complete, got %v", ready)
	}
}

func TestFanInNotReadyUntilAllDeps(t *testing.T) {
	steps := []models.WorkflowStep{
		{Index: 0, JobID: "job-0", Type: "fetch_a", Status: models.StatusProcessing},
		{Index: 1, JobID: "job-1", Type: "fetch_b", Status: models.StatusQueued},
		{Index: 2, Type: "merge", DependsOn: []int{0, 1}, Status: models.StatusQueued},
	}

	// Only step 0 completes → step 2 should NOT be ready (step 1 still queued)
	ready := resolveReadySteps(steps, "job-0")
	for _, idx := range ready {
		if idx == 2 {
			t.Error("merge step should NOT be ready when only one dependency is complete")
		}
	}
}

func TestDiamondDAG(t *testing.T) {
	//     A
	//    / \
	//   B   C
	//    \ /
	//     D
	steps := []models.WorkflowStep{
		{Index: 0, JobID: "job-0", Type: "start", Status: models.StatusCompleted},
		{Index: 1, JobID: "job-1", Type: "left", DependsOn: []int{0}, Status: models.StatusCompleted},
		{Index: 2, JobID: "job-2", Type: "right", DependsOn: []int{0}, Status: models.StatusProcessing},
		{Index: 3, Type: "merge", DependsOn: []int{1, 2}, Status: models.StatusQueued},
	}

	// Complete step 2 (right branch) → step 3 should be ready (both deps done)
	ready := resolveReadySteps(steps, "job-2")
	if len(ready) != 1 || ready[0] != 3 {
		t.Errorf("expected step 3 (merge) ready after diamond completes, got %v", ready)
	}
}

func TestNoStepsReadyInitially(t *testing.T) {
	steps := []models.WorkflowStep{
		{Index: 0, JobID: "job-0", Type: "start", Status: models.StatusProcessing},
		{Index: 1, Type: "next", DependsOn: []int{0}, Status: models.StatusQueued},
	}

	// Complete a non-existent job → nothing should happen
	ready := resolveReadySteps(steps, "nonexistent-job")
	if len(ready) != 0 {
		t.Errorf("expected no steps ready, got %v", ready)
	}
}

func TestWorkflowCompletionDetection(t *testing.T) {
	steps := []models.WorkflowStep{
		{Index: 0, Status: models.StatusCompleted},
		{Index: 1, Status: models.StatusCompleted},
		{Index: 2, Status: models.StatusCompleted},
	}

	allDone := true
	for _, step := range steps {
		if step.Status != models.StatusCompleted && step.Status != models.StatusDead {
			allDone = false
		}
	}
	if !allDone {
		t.Error("expected workflow to be detected as complete")
	}
}

func TestWorkflowNotCompleteWithPending(t *testing.T) {
	steps := []models.WorkflowStep{
		{Index: 0, Status: models.StatusCompleted},
		{Index: 1, Status: models.StatusProcessing},
		{Index: 2, Status: models.StatusQueued},
	}

	allDone := true
	for _, step := range steps {
		if step.Status != models.StatusCompleted && step.Status != models.StatusDead {
			allDone = false
		}
	}
	if allDone {
		t.Error("workflow should NOT be complete with pending steps")
	}
}
