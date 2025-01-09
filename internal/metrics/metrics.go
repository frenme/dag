package metrics

import (
	"sync"
	"time"
)

type Metrics struct {
	mu sync.RWMutex

	DAGsTotal     int64
	RunsTotal     int64
	RunsSuccess   int64
	RunsFailed    int64
	TasksTotal    int64
	TasksSuccess  int64
	TasksFailed   int64
	ScheduledJobs int64
	ActiveWorkers int64

	LastRunTime    time.Time
	AverageRunTime time.Duration

	StartTime time.Time
}

var globalMetrics = &Metrics{
	StartTime: time.Now(),
}

func GetGlobalMetrics() *Metrics {
	return globalMetrics
}

func (m *Metrics) IncrementDAGs() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.DAGsTotal++
}

func (m *Metrics) IncrementRuns() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.RunsTotal++
}

func (m *Metrics) IncrementRunsSuccess() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.RunsSuccess++
}

func (m *Metrics) IncrementRunsFailed() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.RunsFailed++
}

func (m *Metrics) IncrementTasks() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.TasksTotal++
}

func (m *Metrics) IncrementTasksSuccess() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.TasksSuccess++
}

func (m *Metrics) IncrementTasksFailed() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.TasksFailed++
}

func (m *Metrics) SetScheduledJobs(count int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ScheduledJobs = count
}

func (m *Metrics) SetActiveWorkers(count int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ActiveWorkers = count
}

func (m *Metrics) UpdateRunTime(duration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.LastRunTime = time.Now()

	if m.AverageRunTime == 0 {
		m.AverageRunTime = duration
	} else {
		m.AverageRunTime = (m.AverageRunTime + duration) / 2
	}
}

func (m *Metrics) GetSuccessRate() float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.RunsTotal == 0 {
		return 0.0
	}

	return float64(m.RunsSuccess) / float64(m.RunsTotal) * 100.0
}

func (m *Metrics) GetTaskSuccessRate() float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.TasksTotal == 0 {
		return 0.0
	}

	return float64(m.TasksSuccess) / float64(m.TasksTotal) * 100.0
}

func (m *Metrics) GetUptime() time.Duration {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return time.Since(m.StartTime)
}

func (m *Metrics) ToMap() map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return map[string]interface{}{
		"dags_total":        m.DAGsTotal,
		"runs_total":        m.RunsTotal,
		"runs_success":      m.RunsSuccess,
		"runs_failed":       m.RunsFailed,
		"tasks_total":       m.TasksTotal,
		"tasks_success":     m.TasksSuccess,
		"tasks_failed":      m.TasksFailed,
		"scheduled_jobs":    m.ScheduledJobs,
		"active_workers":    m.ActiveWorkers,
		"success_rate":      m.GetSuccessRate(),
		"task_success_rate": m.GetTaskSuccessRate(),
		"uptime_seconds":    int64(m.GetUptime().Seconds()),
		"last_run_time":     m.LastRunTime.Unix(),
		"average_run_time":  int64(m.AverageRunTime.Seconds()),
		"start_time":        m.StartTime.Unix(),
	}
}

func (m *Metrics) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	m.DAGsTotal = 0
	m.RunsTotal = 0
	m.RunsSuccess = 0
	m.RunsFailed = 0
	m.TasksTotal = 0
	m.TasksSuccess = 0
	m.TasksFailed = 0
	m.AverageRunTime = 0
	m.LastRunTime = time.Time{}
}
