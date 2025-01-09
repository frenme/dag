// Package dag provides the core DAG execution engine and workflow orchestration logic.
package dag

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"goflow/internal/executor"
	"goflow/internal/storage"
	"goflow/internal/types"
)

type Engine struct {
	repository *storage.Repository
	registry   *executor.ExecutorRegistry
	workers    int
	logger     *log.Logger
}

type WorkerPool struct {
	workers   int
	taskQueue chan *TaskExecution
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
}

type TaskExecution struct {
	Run        *types.DAGRun
	Task       *types.Task
	TaskRun    *types.TaskRun
	Engine     *Engine
	ResultChan chan *TaskExecutionResult
}

type TaskExecutionResult struct {
	TaskRun *types.TaskRun
	Error   error
}

func NewEngine(repository *storage.Repository, registry *executor.ExecutorRegistry, workers int, logger *log.Logger) *Engine {
	return &Engine{
		repository: repository,
		registry:   registry,
		workers:    workers,
		logger:     logger,
	}
}

func (e *Engine) ExecuteDAG(ctx context.Context, dagID string) (*types.DAGRun, error) {
	dag, err := e.repository.GetDAG(dagID)
	if err != nil {
		return nil, fmt.Errorf("failed to get DAG: %w", err)
	}

	run, err := e.repository.CreateDAGRun(dagID)
	if err != nil {
		return nil, fmt.Errorf("failed to create DAG run: %w", err)
	}

	e.logger.Printf("Starting DAG run %d for DAG %s", run.ID, dagID)

	go func() {
		defer func() {
			if r := recover(); r != nil {
				e.logger.Printf("DAG run %d panicked: %v", run.ID, r)
				e.repository.UpdateDAGRunStatus(run.ID, types.RunStatusFailed, &time.Time{})
			}
		}()

		err := e.executeDAGRun(ctx, dag, run)
		if err != nil {
			e.logger.Printf("DAG run %d failed: %v", run.ID, err)
			finishedAt := time.Now()
			e.repository.UpdateDAGRunStatus(run.ID, types.RunStatusFailed, &finishedAt)
		} else {
			e.logger.Printf("DAG run %d completed successfully", run.ID)
			finishedAt := time.Now()
			e.repository.UpdateDAGRunStatus(run.ID, types.RunStatusSuccess, &finishedAt)
		}
	}()

	return run, nil
}

func (e *Engine) executeDAGRun(ctx context.Context, dag *types.DAG, run *types.DAGRun) error {
	e.repository.UpdateDAGRunStatus(run.ID, types.RunStatusRunning, nil)

	pool := e.createWorkerPool(ctx)
	defer pool.Stop()

	taskStatus := make(map[string]types.TaskStatus)
	taskRuns := make(map[string]*types.TaskRun)
	var mu sync.Mutex

	for _, task := range dag.Tasks {
		taskRun, err := e.repository.CreateTaskRun(run.ID, task.ID)
		if err != nil {
			return fmt.Errorf("failed to create task run for %s: %w", task.ID, err)
		}

		mu.Lock()
		taskStatus[task.ID] = types.TaskStatusPending
		taskRuns[task.ID] = taskRun
		mu.Unlock()
	}

	for {
		readyTasks := e.getReadyTasks(dag, taskStatus)
		if len(readyTasks) == 0 {
			if e.isDAGComplete(taskStatus) {
				break
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}

		var wg sync.WaitGroup
		for _, task := range readyTasks {
			wg.Add(1)

			mu.Lock()
			taskStatus[task.ID] = types.TaskStatusRunning
			taskRun := taskRuns[task.ID]
			mu.Unlock()

			go func(t types.Task, tr *types.TaskRun) {
				defer wg.Done()

				execution := &TaskExecution{
					Run:        run,
					Task:       &t,
					TaskRun:    tr,
					Engine:     e,
					ResultChan: make(chan *TaskExecutionResult, 1),
				}

				pool.Submit(execution)
				result := <-execution.ResultChan

				mu.Lock()
				if result.Error != nil {
					taskStatus[t.ID] = types.TaskStatusFailed
				} else {
					taskStatus[t.ID] = types.TaskStatusSuccess
				}
				mu.Unlock()
			}(task, taskRun)
		}
		wg.Wait()

		if e.hasFailedTasks(taskStatus) {
			return fmt.Errorf("DAG execution failed due to task failures")
		}
	}

	return nil
}

func (e *Engine) getReadyTasks(dag *types.DAG, taskStatus map[string]types.TaskStatus) []types.Task {
	var ready []types.Task

	for _, task := range dag.Tasks {
		if taskStatus[task.ID] != types.TaskStatusPending {
			continue
		}

		allDepsComplete := true
		for _, dep := range task.DependsOn {
			if taskStatus[dep] != types.TaskStatusSuccess {
				allDepsComplete = false
				break
			}
		}

		if allDepsComplete {
			ready = append(ready, task)
		}
	}

	return ready
}

func (e *Engine) isDAGComplete(taskStatus map[string]types.TaskStatus) bool {
	for _, status := range taskStatus {
		if status == types.TaskStatusPending || status == types.TaskStatusRunning {
			return false
		}
	}
	return true
}

func (e *Engine) hasFailedTasks(taskStatus map[string]types.TaskStatus) bool {
	for _, status := range taskStatus {
		if status == types.TaskStatusFailed {
			return true
		}
	}
	return false
}

func (e *Engine) createWorkerPool(ctx context.Context) *WorkerPool {
	poolCtx, cancel := context.WithCancel(ctx)
	pool := &WorkerPool{
		workers:   e.workers,
		taskQueue: make(chan *TaskExecution, e.workers*2),
		ctx:       poolCtx,
		cancel:    cancel,
	}

	for i := 0; i < e.workers; i++ {
		pool.wg.Add(1)
		go pool.worker(i)
	}

	return pool
}

func (pool *WorkerPool) Submit(execution *TaskExecution) {
	select {
	case pool.taskQueue <- execution:
	case <-pool.ctx.Done():
		execution.ResultChan <- &TaskExecutionResult{
			TaskRun: execution.TaskRun,
			Error:   pool.ctx.Err(),
		}
	}
}

func (pool *WorkerPool) Stop() {
	pool.cancel()
	pool.wg.Wait()
	close(pool.taskQueue)
}

func (pool *WorkerPool) worker(id int) {
	defer pool.wg.Done()

	for {
		select {
		case execution := <-pool.taskQueue:
			if execution == nil {
				return
			}
			pool.executeTask(execution)
		case <-pool.ctx.Done():
			return
		}
	}
}

func (pool *WorkerPool) executeTask(execution *TaskExecution) {
	engine := execution.Engine
	task := execution.Task
	taskRun := execution.TaskRun

	engine.logger.Printf("Worker executing task %s", task.ID)

	err := engine.repository.UpdateTaskRun(taskRun.ID, types.TaskStatusRunning, "", "", nil)
	if err != nil {
		engine.logger.Printf("Failed to update task run status: %v", err)
	}

	executor, exists := engine.registry.GetExecutor(task.Type)
	if !exists {
		result := &TaskExecutionResult{
			TaskRun: taskRun,
			Error:   fmt.Errorf("no executor found for task type %s", task.Type),
		}
		execution.ResultChan <- result
		return
	}

	execCtx, cancel := context.WithCancel(pool.ctx)
	defer cancel()

	execResult, err := executor.Execute(execCtx, task, execution.Run.GetEnvironment())

	finishedAt := time.Now()
	if err != nil {
		errorMsg := err.Error()
		if execResult != nil && execResult.Error != "" {
			errorMsg = execResult.Error
		}

		engine.repository.UpdateTaskRun(taskRun.ID, types.TaskStatusFailed, "", errorMsg, &finishedAt)
		execution.ResultChan <- &TaskExecutionResult{
			TaskRun: taskRun,
			Error:   err,
		}
		return
	}

	output := ""
	if execResult != nil {
		output = execResult.Output
	}

	engine.repository.UpdateTaskRun(taskRun.ID, types.TaskStatusSuccess, output, "", &finishedAt)
	execution.ResultChan <- &TaskExecutionResult{
		TaskRun: taskRun,
		Error:   nil,
	}
}
