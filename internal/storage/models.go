package storage

import (
	"time"

	"goflow/internal/types"
	"gopkg.in/yaml.v3"
)

type DAGRecord struct {
	ID          string    `gorm:"primaryKey;type:varchar(255)"`
	Name        string    `gorm:"not null;type:varchar(255)"`
	Description string    `gorm:"type:text"`
	Content     string    `gorm:"not null;type:text"`
	Schedule    string    `gorm:"type:varchar(255)"`
	Tags        string    `gorm:"type:text"`
	Environment string    `gorm:"type:text"`
	IsActive    bool      `gorm:"default:true"`
	CreatedAt   time.Time `gorm:"autoCreateTime"`
	UpdatedAt   time.Time `gorm:"autoUpdateTime"`
}

func (DAGRecord) TableName() string {
	return "dags"
}

type DAGRunRecord struct {
	ID         uint      `gorm:"primaryKey;autoIncrement"`
	DAGID      string    `gorm:"not null;type:varchar(255);index"`
	Status     string    `gorm:"not null;type:varchar(50)"`
	StartedAt  *time.Time
	FinishedAt *time.Time
	CreatedAt  time.Time `gorm:"autoCreateTime"`
	UpdatedAt  time.Time `gorm:"autoUpdateTime"`

	TaskRuns []TaskRunRecord `gorm:"foreignKey:RunID;constraint:OnDelete:CASCADE"`
	DAG      DAGRecord       `gorm:"foreignKey:DAGID;references:ID"`
}

func (DAGRunRecord) TableName() string {
	return "dag_runs"
}

type TaskRunRecord struct {
	ID         uint      `gorm:"primaryKey;autoIncrement"`
	RunID      uint      `gorm:"not null;index"`
	TaskID     string    `gorm:"not null;type:varchar(255)"`
	Status     string    `gorm:"not null;type:varchar(50)"`
	StartedAt  *time.Time
	FinishedAt *time.Time
	Output     string    `gorm:"type:text"`
	Error      string    `gorm:"type:text"`
	RetryCount int       `gorm:"default:0"`
	CreatedAt  time.Time `gorm:"autoCreateTime"`
	UpdatedAt  time.Time `gorm:"autoUpdateTime"`

	Run DAGRunRecord `gorm:"foreignKey:RunID"`
}

func (TaskRunRecord) TableName() string {
	return "task_runs"
}

func (d *DAGRecord) ToDAG() (*types.DAG, error) {
	var dag types.DAG
	if err := yaml.Unmarshal([]byte(d.Content), &dag); err != nil {
		return nil, err
	}
	return &dag, nil
}

func (r *DAGRunRecord) ToDAGRun() *types.DAGRun {
	dagRun := &types.DAGRun{
		ID:         r.ID,
		DAGID:      r.DAGID,
		Status:     types.RunStatus(r.Status),
		StartedAt:  r.StartedAt,
		FinishedAt: r.FinishedAt,
		CreatedAt:  r.CreatedAt,
		UpdatedAt:  r.UpdatedAt,
	}

	for _, tr := range r.TaskRuns {
		dagRun.TaskRuns = append(dagRun.TaskRuns, *tr.ToTaskRun())
	}

	return dagRun
}

func (t *TaskRunRecord) ToTaskRun() *types.TaskRun {
	return &types.TaskRun{
		ID:         t.ID,
		RunID:      t.RunID,
		TaskID:     t.TaskID,
		Status:     types.TaskStatus(t.Status),
		StartedAt:  t.StartedAt,
		FinishedAt: t.FinishedAt,
		Output:     t.Output,
		Error:      t.Error,
		RetryCount: t.RetryCount,
		CreatedAt:  t.CreatedAt,
		UpdatedAt:  t.UpdatedAt,
	}
}