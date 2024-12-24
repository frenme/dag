package executor

import (
	"context"
	"goflow/internal/dag"
)

type ExecutionResult struct {
	Output   string
	Error    string
	ExitCode int
}

type TaskExecutor interface {
	Execute(ctx context.Context, task *dag.Task, env map[string]string) (*ExecutionResult, error)
	CanExecute(taskType dag.TaskType) bool
}

type ExecutorRegistry struct {
	executors map[dag.TaskType]TaskExecutor
}

func NewExecutorRegistry() *ExecutorRegistry {
	return &ExecutorRegistry{
		executors: make(map[dag.TaskType]TaskExecutor),
	}
}

func (r *ExecutorRegistry) Register(taskType dag.TaskType, executor TaskExecutor) {
	r.executors[taskType] = executor
}

func (r *ExecutorRegistry) GetExecutor(taskType dag.TaskType) (TaskExecutor, bool) {
	executor, exists := r.executors[taskType]
	return executor, exists
}

func (r *ExecutorRegistry) RegisterDefaults() {
	r.Register(dag.TaskTypeShell, NewShellExecutor())
	r.Register(dag.TaskTypeHTTP, NewHTTPExecutor())
	r.Register(dag.TaskTypeFunc, NewFunctionExecutor())
}