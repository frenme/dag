package dag

import (
	"fmt"
	"regexp"
	"strings"

	"goflow/internal/types"
)

type ValidationError struct {
	Field   string
	Message string
}

func (e ValidationError) Error() string {
	return fmt.Sprintf("validation error in %s: %s", e.Field, e.Message)
}

type Validator struct {
	errors []ValidationError
}

func NewValidator() *Validator {
	return &Validator{
		errors: make([]ValidationError, 0),
	}
}

func (v *Validator) AddError(field, message string) {
	v.errors = append(v.errors, ValidationError{
		Field:   field,
		Message: message,
	})
}

func (v *Validator) HasErrors() bool {
	return len(v.errors) > 0
}

func (v *Validator) GetErrors() []ValidationError {
	return v.errors
}

func (v *Validator) ValidateDAG(dag *types.DAG) error {
	v.validateDAGBasics(dag)
	v.validateTasks(dag)
	v.validateDependencies(dag)
	v.validateSchedule(dag)

	if v.HasErrors() {
		return fmt.Errorf("DAG validation failed: %d errors found", len(v.errors))
	}

	return nil
}

func (v *Validator) validateDAGBasics(dag *types.DAG) {
	if dag.ID == "" {
		v.AddError("id", "DAG ID is required")
	} else if !isValidID(dag.ID) {
		v.AddError("id", "DAG ID must contain only alphanumeric characters, hyphens, and underscores")
	}

	if dag.Name == "" {
		v.AddError("name", "DAG name is required")
	}

	if len(dag.Tasks) == 0 {
		v.AddError("tasks", "at least one task is required")
	}
}

func (v *Validator) validateTasks(dag *types.DAG) {
	taskIDs := make(map[string]bool)

	for i, task := range dag.Tasks {
		taskPrefix := fmt.Sprintf("tasks[%d]", i)

		if task.ID == "" {
			v.AddError(fmt.Sprintf("%s.id", taskPrefix), "task ID is required")
		} else {
			if !isValidID(task.ID) {
				v.AddError(fmt.Sprintf("%s.id", taskPrefix), "task ID must contain only alphanumeric characters, hyphens, and underscores")
			}

			if taskIDs[task.ID] {
				v.AddError(fmt.Sprintf("%s.id", taskPrefix), fmt.Sprintf("duplicate task ID: %s", task.ID))
			}
			taskIDs[task.ID] = true
		}

		if task.Name == "" {
			v.AddError(fmt.Sprintf("%s.name", taskPrefix), "task name is required")
		}

		v.validateTaskType(task, taskPrefix)
		v.validateTaskConfiguration(task, taskPrefix)
	}
}

func (v *Validator) validateTaskType(task types.Task, prefix string) {
		switch task.Type {
	case types.TaskTypeShell:
		if task.Command == "" {
			v.AddError(fmt.Sprintf("%s.command", prefix), "shell command is required")
		}
	case types.TaskTypeHTTP:
		if task.URL == "" {
			v.AddError(fmt.Sprintf("%s.url", prefix), "HTTP URL is required")
		} else if !isValidURL(task.URL) {
			v.AddError(fmt.Sprintf("%s.url", prefix), "invalid HTTP URL format")
		}
		
		if task.Method != "" {
			validMethods := map[string]bool{
				"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true, "HEAD": true, "OPTIONS": true,
			}
			if !validMethods[strings.ToUpper(task.Method)] {
				v.AddError(fmt.Sprintf("%s.method", prefix), "invalid HTTP method")
			}
		}
	case types.TaskTypeFunc:
		if task.Function == "" {
			v.AddError(fmt.Sprintf("%s.function", prefix), "function name is required")
		}
	default:
		v.AddError(fmt.Sprintf("%s.type", prefix), fmt.Sprintf("unsupported task type: %s", task.Type))
	}
}

func (v *Validator) validateTaskConfiguration(task types.Task, prefix string) {
	if task.TimeoutSecs < 0 {
		v.AddError(fmt.Sprintf("%s.timeout_seconds", prefix), "timeout must be non-negative")
	}

	if task.RetryCount < 0 {
		v.AddError(fmt.Sprintf("%s.retry_count", prefix), "retry count must be non-negative")
	}

	if task.RetryCount > 10 {
		v.AddError(fmt.Sprintf("%s.retry_count", prefix), "retry count should not exceed 10")
	}
}

func (v *Validator) validateDependencies(dag *types.DAG) {
	taskIDs := make(map[string]bool)
	for _, task := range dag.Tasks {
		taskIDs[task.ID] = true
	}

	for i, task := range dag.Tasks {
		for j, dep := range task.DependsOn {
			if dep == "" {
				v.AddError(fmt.Sprintf("tasks[%d].depends_on[%d]", i, j), "dependency cannot be empty")
				continue
			}

			if dep == task.ID {
				v.AddError(fmt.Sprintf("tasks[%d].depends_on[%d]", i, j), "task cannot depend on itself")
				continue
			}

			if !taskIDs[dep] {
				v.AddError(fmt.Sprintf("tasks[%d].depends_on[%d]", i, j), fmt.Sprintf("dependency references non-existent task: %s", dep))
				continue
			}
		}
	}

	if v.hasCycles(dag) {
		v.AddError("dependencies", "circular dependency detected")
	}
}

func (v *Validator) validateSchedule(dag *types.DAG) {
	if dag.Schedule == nil {
		return
	}

	if dag.Schedule.Cron == "" && dag.Schedule.Interval == "" {
		v.AddError("schedule", "either cron or interval must be specified")
		return
	}

	if dag.Schedule.Cron != "" && dag.Schedule.Interval != "" {
		v.AddError("schedule", "cannot specify both cron and interval")
		return
	}

	if dag.Schedule.Cron != "" {
		if !isValidCron(dag.Schedule.Cron) {
			v.AddError("schedule.cron", "invalid cron expression")
		}
	}
}

func (v *Validator) hasCycles(dag *types.DAG) bool {
	visited := make(map[string]bool)
	recStack := make(map[string]bool)

	for _, task := range dag.Tasks {
		if !visited[task.ID] {
			if v.hasCyclesUtil(dag, task.ID, visited, recStack) {
				return true
			}
		}
	}
	return false
}

func (v *Validator) hasCyclesUtil(dag *types.DAG, taskID string, visited, recStack map[string]bool) bool {
	visited[taskID] = true
	recStack[taskID] = true

	task := dag.GetTaskByID(taskID)
	if task == nil {
		return false
	}

	for _, dep := range task.DependsOn {
		if !visited[dep] && v.hasCyclesUtil(dag, dep, visited, recStack) {
			return true
		} else if recStack[dep] {
			return true
		}
	}

	recStack[taskID] = false
	return false
}

func isValidID(id string) bool {
	matched, _ := regexp.MatchString(`^[a-zA-Z0-9_-]+$`, id)
	return matched
}

func isValidURL(url string) bool {
	if url == "" {
		return false
	}
	matched, _ := regexp.MatchString(`^https?://[^\s]+`, url)
	return matched
}

func isValidCron(cron string) bool {
	parts := strings.Fields(cron)
	if len(parts) < 5 || len(parts) > 6 {
		return false
	}
	return true
}
