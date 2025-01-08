package dag

import (
	"testing"
)

func TestDAGValidation(t *testing.T) {
	tests := []struct {
		name    string
		dag     *DAG
		wantErr bool
	}{
		{
			name: "valid DAG",
			dag: &DAG{
				ID:   "test_dag",
				Name: "Test DAG",
				Tasks: []Task{
					{
						ID:      "task1",
						Name:    "Task 1",
						Type:    TaskTypeShell,
						Command: "echo 'hello'",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "DAG without ID",
			dag: &DAG{
				Name: "Test DAG",
				Tasks: []Task{
					{
						ID:      "task1",
						Name:    "Task 1",
						Type:    TaskTypeShell,
						Command: "echo 'hello'",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "DAG without tasks",
			dag: &DAG{
				ID:    "test_dag",
				Name:  "Test DAG",
				Tasks: []Task{},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.dag.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("DAG.Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestDAGCycleDetection(t *testing.T) {
	dag := &DAG{
		ID:   "cycle_test",
		Name: "Cycle Test DAG",
		Tasks: []Task{
			{
				ID:        "task1",
				Name:      "Task 1",
				Type:      TaskTypeShell,
				Command:   "echo 'task1'",
				DependsOn: []string{"task2"},
			},
			{
				ID:        "task2",
				Name:      "Task 2",
				Type:      TaskTypeShell,
				Command:   "echo 'task2'",
				DependsOn: []string{"task1"},
			},
		},
	}

	err := dag.Validate()
	if err == nil {
		t.Error("Expected validation error for cyclic dependency, got nil")
	}
}

func TestGetRootTasks(t *testing.T) {
	dag := &DAG{
		ID:   "root_test",
		Name: "Root Test DAG",
		Tasks: []Task{
			{
				ID:      "root1",
				Name:    "Root Task 1",
				Type:    TaskTypeShell,
				Command: "echo 'root1'",
			},
			{
				ID:        "child1",
				Name:      "Child Task 1",
				Type:      TaskTypeShell,
				Command:   "echo 'child1'",
				DependsOn: []string{"root1"},
			},
			{
				ID:      "root2",
				Name:    "Root Task 2",
				Type:    TaskTypeShell,
				Command: "echo 'root2'",
			},
		},
	}

	roots := dag.GetRootTasks()
	if len(roots) != 2 {
		t.Errorf("Expected 2 root tasks, got %d", len(roots))
	}

	rootIDs := make(map[string]bool)
	for _, root := range roots {
		rootIDs[root.ID] = true
	}

	if !rootIDs["root1"] || !rootIDs["root2"] {
		t.Error("Root tasks not correctly identified")
	}
}
