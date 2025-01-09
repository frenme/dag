// Package types provides common error definitions used throughout the GoFlow system.
package types

import "errors"

var (
	ErrInvalidDAGID       = errors.New("invalid DAG ID")
	ErrInvalidDAGName     = errors.New("invalid DAG name")
	ErrNoTasks            = errors.New("no tasks defined in DAG")
	ErrInvalidDependency  = errors.New("invalid task dependency")
	ErrCyclicDependency   = errors.New("cyclic dependency detected")
	ErrTaskNotFound       = errors.New("task not found")
	ErrDAGNotFound        = errors.New("DAG not found")
	ErrRunNotFound        = errors.New("run not found")
	ErrInvalidTaskType    = errors.New("invalid task type")
	ErrExecutionTimeout   = errors.New("task execution timeout")
	ErrExecutionFailed    = errors.New("task execution failed")
	ErrInvalidSchedule    = errors.New("invalid schedule format")
)