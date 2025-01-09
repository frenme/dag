// Package executor provides task execution interfaces and implementations for different task types.
package executor

import (
	"context"
	"goflow/internal/types"
)

type ExecutionResult struct {
	Output   string
	Error    string
	ExitCode int
}

type TaskExecutor interface {
	Execute(ctx context.Context, task *types.Task, env map[string]string) (*ExecutionResult, error)
	CanExecute(taskType types.TaskType) bool
}

type ExecutorRegistry struct {
	executors map[types.TaskType]TaskExecutor
}

func NewExecutorRegistry() *ExecutorRegistry {
	return &ExecutorRegistry{
		executors: make(map[types.TaskType]TaskExecutor),
	}
}

func (r *ExecutorRegistry) Register(taskType types.TaskType, executor TaskExecutor) {
	r.executors[taskType] = executor
}

func (r *ExecutorRegistry) GetExecutor(taskType types.TaskType) (TaskExecutor, bool) {
	executor, exists := r.executors[taskType]
	return executor, exists
}

func (r *ExecutorRegistry) RegisterDefaults() {
	r.Register(types.TaskTypeShell, NewShellExecutor())
	r.Register(types.TaskTypeHTTP, NewHTTPExecutor())
	r.Register(types.TaskTypeFunc, NewFunctionExecutor())
}