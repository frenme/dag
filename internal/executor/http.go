package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"goflow/internal/types"
)

type HTTPExecutor struct {
	client *http.Client
}

func NewHTTPExecutor() *HTTPExecutor {
	return &HTTPExecutor{
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (e *HTTPExecutor) CanExecute(taskType types.TaskType) bool {
	return taskType == types.TaskTypeHTTP
}

func (e *HTTPExecutor) Execute(ctx context.Context, task *types.Task, env map[string]string) (*ExecutionResult, error) {
	if task.URL == "" {
		return nil, fmt.Errorf("HTTP URL is required")
	}

	method := task.Method
	if method == "" {
		method = "GET"
	}

	timeout := 30 * time.Second
	if task.TimeoutSecs > 0 {
		timeout = time.Duration(task.TimeoutSecs) * time.Second
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var body io.Reader
	if task.Body != "" {
		body = bytes.NewBufferString(task.Body)
	}

	req, err := http.NewRequestWithContext(ctx, method, task.URL, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create HTTP request: %w", err)
	}

	for key, value := range task.Headers {
		req.Header.Set(key, value)
	}

	if req.Header.Get("Content-Type") == "" && body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := e.client.Do(req)
	if err != nil {
		result := &ExecutionResult{
			Error:    err.Error(),
			ExitCode: 1,
		}

		if ctx.Err() == context.DeadlineExceeded {
			result.Error = fmt.Sprintf("HTTP request timed out after %v: %s", timeout, result.Error)
		}

		return result, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return &ExecutionResult{
			Error:    fmt.Sprintf("failed to read response body: %v", err),
			ExitCode: 1,
		}, fmt.Errorf("failed to read response body: %w", err)
	}

	result := &ExecutionResult{
		Output: strings.TrimSpace(string(responseBody)),
	}

	if resp.StatusCode >= 400 {
		result.ExitCode = resp.StatusCode
		result.Error = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, resp.Status)
		return result, fmt.Errorf("HTTP request failed with status %d", resp.StatusCode)
	}

	return result, nil
}