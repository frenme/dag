// Package types defines core data structures used across the GoFlow DAG orchestration system.
package types

import (
	"encoding/json"
	"fmt"
	"time"
)

type TaskType string

const (
	TaskTypeShell TaskType = "shell"
	TaskTypeHTTP  TaskType = "http"
	TaskTypeFunc  TaskType = "function"
)

type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusSuccess   TaskStatus = "success"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusSkipped   TaskStatus = "skipped"
	TaskStatusRetrying  TaskStatus = "retrying"
)

type RunStatus string

const (
	RunStatusPending   RunStatus = "pending"
	RunStatusRunning   RunStatus = "running"
	RunStatusSuccess   RunStatus = "success"
	RunStatusFailed    RunStatus = "failed"
	RunStatusCancelled RunStatus = "cancelled"
)

type Task struct {
	ID           string            `json:"id" yaml:"id"`
	Name         string            `json:"name" yaml:"name"`
	Type         TaskType          `json:"type" yaml:"type"`
	Command      string            `json:"command,omitempty" yaml:"command,omitempty"`
	URL          string            `json:"url,omitempty" yaml:"url,omitempty"`
	Method       string            `json:"method,omitempty" yaml:"method,omitempty"`
	Headers      map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	Body         string            `json:"body,omitempty" yaml:"body,omitempty"`
	Function     string            `json:"function,omitempty" yaml:"function,omitempty"`
	DependsOn    []string          `json:"depends_on,omitempty" yaml:"depends_on,omitempty"`
	RetryCount   int               `json:"retry_count,omitempty" yaml:"retry_count,omitempty"`
	TimeoutSecs  int               `json:"timeout_seconds,omitempty" yaml:"timeout_seconds,omitempty"`
	Environment  map[string]string `json:"environment,omitempty" yaml:"environment,omitempty"`
}

type Schedule struct {
	Cron     string `json:"cron,omitempty" yaml:"cron,omitempty"`
	Interval string `json:"interval,omitempty" yaml:"interval,omitempty"`
}

type DAG struct {
	ID          string            `json:"id" yaml:"id"`
	Name        string            `json:"name" yaml:"name"`
	Description string            `json:"description,omitempty" yaml:"description,omitempty"`
	Schedule    *Schedule         `json:"schedule,omitempty" yaml:"schedule,omitempty"`
	Tags        []string          `json:"tags,omitempty" yaml:"tags,omitempty"`
	Environment map[string]string `json:"environment,omitempty" yaml:"environment,omitempty"`
	Tasks       []Task            `json:"tasks" yaml:"tasks"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

type TaskRun struct {
	ID         uint       `json:"id" gorm:"primaryKey"`
	RunID      uint       `json:"run_id"`
	TaskID     string     `json:"task_id"`
	Status     TaskStatus `json:"status"`
	StartedAt  *time.Time `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
	Output     string     `json:"output"`
	Error      string     `json:"error"`
	RetryCount int        `json:"retry_count"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

type DAGRun struct {
	ID         uint       `json:"id" gorm:"primaryKey"`
	DAGID      string     `json:"dag_id"`
	Status     RunStatus  `json:"status"`
	StartedAt  *time.Time `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
	TaskRuns   []TaskRun  `json:"task_runs" gorm:"foreignKey:RunID"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

func (d *DAG) ToJSON() ([]byte, error) {
	return json.Marshal(d)
}

func (d *DAG) GetTaskByID(taskID string) *Task {
	for i := range d.Tasks {
		if d.Tasks[i].ID == taskID {
			return &d.Tasks[i]
		}
	}
	return nil
}

func (d *DAG) GetRootTasks() []Task {
	var roots []Task
	for _, task := range d.Tasks {
		if len(task.DependsOn) == 0 {
			roots = append(roots, task)
		}
	}
	return roots
}

func (d *DAG) GetTasksByDependency(taskID string) []Task {
	var dependent []Task
	for _, task := range d.Tasks {
		for _, dep := range task.DependsOn {
			if dep == taskID {
				dependent = append(dependent, task)
				break
			}
		}
	}
	return dependent
}

func (r *DAGRun) GetEnvironment() map[string]string {
	env := make(map[string]string)
	env["GOFLOW_RUN_ID"] = fmt.Sprintf("%d", r.ID)
	env["GOFLOW_DAG_ID"] = r.DAGID
	return env
}

func (d *DAG) Validate() error {
	if d.ID == "" {
		return fmt.Errorf("DAG ID is required")
	}
	if d.Name == "" {
		return fmt.Errorf("DAG name is required")
	}
	if len(d.Tasks) == 0 {
		return fmt.Errorf("at least one task is required")
	}
	return d.validateDependencies()
}

func (d *DAG) validateDependencies() error {
	taskIDs := make(map[string]bool)
	for _, task := range d.Tasks {
		taskIDs[task.ID] = true
	}

	for _, task := range d.Tasks {
		for _, dep := range task.DependsOn {
			if !taskIDs[dep] {
				return fmt.Errorf("invalid task dependency: %s", dep)
			}
		}
	}

	if d.hasCycles() {
		return fmt.Errorf("cyclic dependency detected")
	}

	return nil
}

func (d *DAG) hasCycles() bool {
	visited := make(map[string]bool)
	recStack := make(map[string]bool)

	for _, task := range d.Tasks {
		if !visited[task.ID] {
			if d.hasCyclesUtil(task.ID, visited, recStack) {
				return true
			}
		}
	}
	return false
}

func (d *DAG) hasCyclesUtil(taskID string, visited, recStack map[string]bool) bool {
	visited[taskID] = true
	recStack[taskID] = true

	task := d.GetTaskByID(taskID)
	if task == nil {
		return false
	}

	for _, dep := range task.DependsOn {
		if !visited[dep] && d.hasCyclesUtil(dep, visited, recStack) {
			return true
		} else if recStack[dep] {
			return true
		}
	}

	recStack[taskID] = false
	return false
}