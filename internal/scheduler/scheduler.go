package scheduler

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"goflow/internal/dag"
	"goflow/internal/storage"
	"goflow/internal/types"
)

type Scheduler struct {
	cron       *cron.Cron
	repository *storage.Repository
	engine     *dag.Engine
	logger     *log.Logger
	jobs       map[string]cron.EntryID
	mu         sync.RWMutex
	ctx        context.Context
	cancel     context.CancelFunc
}

type ScheduleJob struct {
	DAGID    string
	Schedule *types.Schedule
}

func NewScheduler(repository *storage.Repository, engine *dag.Engine, logger *log.Logger) *Scheduler {
	ctx, cancel := context.WithCancel(context.Background())
	
	return &Scheduler{
		cron:       cron.New(cron.WithSeconds()),
		repository: repository,
		engine:     engine,
		logger:     logger,
		jobs:       make(map[string]cron.EntryID),
		ctx:        ctx,
		cancel:     cancel,
	}
}

func (s *Scheduler) Start() error {
	s.logger.Println("Starting scheduler...")
	
	dags, err := s.repository.ListDAGs()
	if err != nil {
		return fmt.Errorf("failed to load DAGs: %w", err)
	}

	for _, dag := range dags {
		if dag.Schedule != nil {
			if err := s.ScheduleDAG(dag.ID, dag.Schedule); err != nil {
				s.logger.Printf("Failed to schedule DAG %s: %v", dag.ID, err)
			}
		}
	}

	s.cron.Start()
	s.logger.Println("Scheduler started")
	return nil
}

func (s *Scheduler) Stop() {
	s.logger.Println("Stopping scheduler...")
	s.cancel()
	s.cron.Stop()
	s.logger.Println("Scheduler stopped")
}

func (s *Scheduler) ScheduleDAG(dagID string, schedule *types.Schedule) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if entryID, exists := s.jobs[dagID]; exists {
		s.cron.Remove(entryID)
		delete(s.jobs, dagID)
	}

	var cronSpec string
	if schedule.Cron != "" {
		cronSpec = schedule.Cron
	} else if schedule.Interval != "" {
		duration, err := time.ParseDuration(schedule.Interval)
		if err != nil {
			return fmt.Errorf("invalid interval format: %w", err)
		}
		cronSpec = fmt.Sprintf("@every %s", duration.String())
	} else {
		return fmt.Errorf("no valid schedule found")
	}

	entryID, err := s.cron.AddFunc(cronSpec, func() {
		s.executeScheduledDAG(dagID)
	})
	if err != nil {
		return fmt.Errorf("failed to add cron job: %w", err)
	}

	s.jobs[dagID] = entryID
	s.logger.Printf("Scheduled DAG %s with spec: %s", dagID, cronSpec)
	return nil
}

func (s *Scheduler) UnscheduleDAG(dagID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if entryID, exists := s.jobs[dagID]; exists {
		s.cron.Remove(entryID)
		delete(s.jobs, dagID)
		s.logger.Printf("Unscheduled DAG %s", dagID)
	}
}

func (s *Scheduler) executeScheduledDAG(dagID string) {
	s.logger.Printf("Executing scheduled DAG: %s", dagID)

	run, err := s.engine.ExecuteDAG(s.ctx, dagID)
	if err != nil {
		s.logger.Printf("Failed to execute scheduled DAG %s: %v", dagID, err)
		return
	}

	s.logger.Printf("Started scheduled execution of DAG %s, run ID: %d", dagID, run.ID)
}

func (s *Scheduler) GetScheduledJobs() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	jobs := make(map[string]string)
	for dagID := range s.jobs {
		dag, err := s.repository.GetDAG(dagID)
		if err != nil {
			continue
		}
		
		if dag.Schedule != nil {
			if dag.Schedule.Cron != "" {
				jobs[dagID] = dag.Schedule.Cron
			} else if dag.Schedule.Interval != "" {
				jobs[dagID] = fmt.Sprintf("@every %s", dag.Schedule.Interval)
			}
		}
	}

	return jobs
}

func (s *Scheduler) TriggerDAG(dagID string) (*types.DAGRun, error) {
	s.logger.Printf("Manually triggering DAG: %s", dagID)
	
	run, err := s.engine.ExecuteDAG(s.ctx, dagID)
	if err != nil {
		return nil, fmt.Errorf("failed to trigger DAG %s: %w", dagID, err)
	}

	s.logger.Printf("Manually triggered DAG %s, run ID: %d", dagID, run.ID)
	return run, nil
}

func (s *Scheduler) IsScheduled(dagID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	_, exists := s.jobs[dagID]
	return exists
}

func (s *Scheduler) GetNextRunTime(dagID string) (*time.Time, error) {
	s.mu.RLock()
	entryID, exists := s.jobs[dagID]
	s.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("DAG %s is not scheduled", dagID)
	}

	entry := s.cron.Entry(entryID)
	if entry.ID == 0 {
		return nil, fmt.Errorf("cron entry not found for DAG %s", dagID)
	}

	nextRun := entry.Next
	return &nextRun, nil
}