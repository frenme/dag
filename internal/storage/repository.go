package storage

import (
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"
	"goflow/internal/dag"
)

type Repository struct {
	db *gorm.DB
}

func NewRepository(db *gorm.DB) *Repository {
	return &Repository{db: db}
}

func (r *Repository) SaveDAG(d *dag.DAG) error {
	content, err := d.ToJSON()
	if err != nil {
		return fmt.Errorf("failed to serialize DAG: %w", err)
	}

	tagsJSON, _ := json.Marshal(d.Tags)
	envJSON, _ := json.Marshal(d.Environment)
	scheduleJSON, _ := json.Marshal(d.Schedule)

	record := DAGRecord{
		ID:          d.ID,
		Name:        d.Name,
		Description: d.Description,
		Content:     string(content),
		Schedule:    string(scheduleJSON),
		Tags:        string(tagsJSON),
		Environment: string(envJSON),
		IsActive:    true,
	}

	return r.db.Create(&record).Error
}

func (r *Repository) GetDAG(id string) (*dag.DAG, error) {
	var record DAGRecord
	if err := r.db.Where("id = ? AND is_active = ?", id, true).First(&record).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			return nil, dag.ErrDAGNotFound
		}
		return nil, err
	}

	return record.ToDAG()
}

func (r *Repository) ListDAGs() ([]*dag.DAG, error) {
	var records []DAGRecord
	if err := r.db.Where("is_active = ?", true).Find(&records).Error; err != nil {
		return nil, err
	}

	var dags []*dag.DAG
	for _, record := range records {
		d, err := record.ToDAG()
		if err != nil {
			continue
		}
		dags = append(dags, d)
	}

	return dags, nil
}

func (r *Repository) DeleteDAG(id string) error {
	return r.db.Model(&DAGRecord{}).Where("id = ?", id).Update("is_active", false).Error
}

func (r *Repository) CreateDAGRun(dagID string) (*dag.DAGRun, error) {
	record := DAGRunRecord{
		DAGID:     dagID,
		Status:    string(dag.RunStatusPending),
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	if err := r.db.Create(&record).Error; err != nil {
		return nil, err
	}

	return record.ToDAGRun(), nil
}

func (r *Repository) GetDAGRun(runID uint) (*dag.DAGRun, error) {
	var record DAGRunRecord
	if err := r.db.Preload("TaskRuns").Where("id = ?", runID).First(&record).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			return nil, dag.ErrRunNotFound
		}
		return nil, err
	}

	return record.ToDAGRun(), nil
}

func (r *Repository) UpdateDAGRunStatus(runID uint, status dag.RunStatus, finishedAt *time.Time) error {
	updates := map[string]interface{}{
		"status":     string(status),
		"updated_at": time.Now(),
	}

	if status == dag.RunStatusRunning {
		updates["started_at"] = time.Now()
	}

	if finishedAt != nil {
		updates["finished_at"] = finishedAt
	}

	return r.db.Model(&DAGRunRecord{}).Where("id = ?", runID).Updates(updates).Error
}

func (r *Repository) CreateTaskRun(runID uint, taskID string) (*dag.TaskRun, error) {
	record := TaskRunRecord{
		RunID:     runID,
		TaskID:    taskID,
		Status:    string(dag.TaskStatusPending),
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	if err := r.db.Create(&record).Error; err != nil {
		return nil, err
	}

	return record.ToTaskRun(), nil
}

func (r *Repository) UpdateTaskRun(taskRunID uint, status dag.TaskStatus, output, errorMsg string, finishedAt *time.Time) error {
	updates := map[string]interface{}{
		"status":     string(status),
		"output":     output,
		"error":      errorMsg,
		"updated_at": time.Now(),
	}

	if status == dag.TaskStatusRunning {
		updates["started_at"] = time.Now()
	}

	if finishedAt != nil {
		updates["finished_at"] = finishedAt
	}

	return r.db.Model(&TaskRunRecord{}).Where("id = ?", taskRunID).Updates(updates).Error
}

func (r *Repository) GetDAGRuns(dagID string, limit int) ([]*dag.DAGRun, error) {
	var records []DAGRunRecord
	query := r.db.Preload("TaskRuns").Where("dag_id = ?", dagID).Order("created_at DESC")
	
	if limit > 0 {
		query = query.Limit(limit)
	}

	if err := query.Find(&records).Error; err != nil {
		return nil, err
	}

	var runs []*dag.DAGRun
	for _, record := range records {
		runs = append(runs, record.ToDAGRun())
	}

	return runs, nil
}

func (r *Repository) GetActiveDAGRuns() ([]*dag.DAGRun, error) {
	var records []DAGRunRecord
	if err := r.db.Preload("TaskRuns").Where("status IN ?", []string{
		string(dag.RunStatusPending),
		string(dag.RunStatusRunning),
	}).Find(&records).Error; err != nil {
		return nil, err
	}

	var runs []*dag.DAGRun
	for _, record := range records {
		runs = append(runs, record.ToDAGRun())
	}

	return runs, nil
}