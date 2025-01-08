package executor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"goflow/internal/types"
)

type ShellExecutor struct{}

func NewShellExecutor() *ShellExecutor {
	return &ShellExecutor{}
}

func (e *ShellExecutor) CanExecute(taskType types.TaskType) bool {
	return taskType == types.TaskTypeShell
}

func (e *ShellExecutor) Execute(ctx context.Context, task *types.Task, env map[string]string) (*ExecutionResult, error) {
	if task.Command == "" {
		return nil, fmt.Errorf("shell command is required")
	}

	timeout := 30 * time.Second
	if task.TimeoutSecs > 0 {
		timeout = time.Duration(task.TimeoutSecs) * time.Second
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "/bin/bash", "-c", task.Command)
	
	cmd.Env = os.Environ()
	for key, value := range env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", key, value))
	}
	for key, value := range task.Environment {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", key, value))
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()

	result := &ExecutionResult{
		Output: strings.TrimSpace(stdout.String()),
	}

	if err != nil {
		if exitError, ok := err.(*exec.ExitError); ok {
			result.ExitCode = exitError.ExitCode()
		} else {
			result.ExitCode = 1
		}

		stderrStr := strings.TrimSpace(stderr.String())
		if stderrStr != "" {
			result.Error = stderrStr
		} else {
			result.Error = err.Error()
		}

		if ctx.Err() == context.DeadlineExceeded {
			result.Error = fmt.Sprintf("command timed out after %v: %s", timeout, result.Error)
		}

		return result, fmt.Errorf("shell command failed: %s", result.Error)
	}

	return result, nil
}