A small workflow engine. You describe a pipeline as a DAG in YAML or JSON. Tasks run as shell commands, HTTP calls or Go functions, with timeouts and retries, and a pipeline can run on a cron schedule or be triggered by hand.

Pipelines are read from a folder, examples has five. Runs and tasks are stored in Postgres. The daemon is goflowd. It serves a REST API for pipelines, runs, tasks, status and metrics, and there is a web page in webui.

    docker compose up

starts Postgres and goflowd on port 8080.
