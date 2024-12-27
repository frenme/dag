-- Initialize GoFlow database

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_dags_active ON dags(is_active);
CREATE INDEX IF NOT EXISTS idx_dag_runs_dag_id ON dag_runs(dag_id);
CREATE INDEX IF NOT EXISTS idx_dag_runs_status ON dag_runs(status);
CREATE INDEX IF NOT EXISTS idx_task_runs_run_id ON task_runs(run_id);
CREATE INDEX IF NOT EXISTS idx_task_runs_status ON task_runs(status);

-- Insert a sample data for testing
INSERT INTO dags (id, name, description, content, schedule, tags, environment, is_active, created_at, updated_at)
VALUES (
  'test_pipeline',
  'Test Pipeline',
  'A test pipeline for verification',
  '{"id":"test_pipeline","name":"Test Pipeline","description":"A test pipeline for verification","tasks":[{"id":"hello","name":"Hello Task","type":"shell","command":"echo \"Hello from GoFlow!\""}]}',
  '{"cron":"*/5 * * * *"}',
  '["test","example"]',
  '{}',
  true,
  NOW(),
  NOW()
) ON CONFLICT (id) DO NOTHING;