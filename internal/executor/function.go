package executor

import (
	"context"
	"fmt"

	"goflow/internal/types"
)

type FunctionExecutor struct {
	functions map[string]func(ctx context.Context, args map[string]string) (string, error)
}

func NewFunctionExecutor() *FunctionExecutor {
	executor := &FunctionExecutor{
		functions: make(map[string]func(ctx context.Context, args map[string]string) (string, error)),
	}
	
	executor.registerBuiltins()
	return executor
}

func (e *FunctionExecutor) CanExecute(taskType types.TaskType) bool {
	return taskType == types.TaskTypeFunc
}

func (e *FunctionExecutor) Execute(ctx context.Context, task *types.Task, env map[string]string) (*ExecutionResult, error) {
	if task.Function == "" {
		return nil, fmt.Errorf("function name is required")
	}

	fn, exists := e.functions[task.Function]
	if !exists {
		return &ExecutionResult{
			Error:    fmt.Sprintf("function '%s' not found", task.Function),
			ExitCode: 1,
		}, fmt.Errorf("function '%s' not found", task.Function)
	}

	args := make(map[string]string)
	for k, v := range env {
		args[k] = v
	}
	for k, v := range task.Environment {
		args[k] = v
	}

	output, err := fn(ctx, args)
	if err != nil {
		return &ExecutionResult{
			Error:    err.Error(),
			ExitCode: 1,
		}, fmt.Errorf("function execution failed: %w", err)
	}

	return &ExecutionResult{
		Output: output,
	}, nil
}

func (e *FunctionExecutor) RegisterFunction(name string, fn func(ctx context.Context, args map[string]string) (string, error)) {
	e.functions[name] = fn
}

func (e *FunctionExecutor) registerBuiltins() {
	e.RegisterFunction("echo", func(ctx context.Context, args map[string]string) (string, error) {
		message, exists := args["message"]
		if !exists {
			message = "Hello from GoFlow!"
		}
		return message, nil
	})

	e.RegisterFunction("sleep", func(ctx context.Context, args map[string]string) (string, error) {
		duration := args["duration"]
		if duration == "" {
			duration = "1s"
		}
		
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}
		
		return fmt.Sprintf("Slept for %s", duration), nil
	})

	e.RegisterFunction("env_check", func(ctx context.Context, args map[string]string) (string, error) {
		var result string
		for key, value := range args {
			result += fmt.Sprintf("%s=%s\n", key, value)
		}
		return result, nil
	})
}