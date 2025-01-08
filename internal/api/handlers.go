package api

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"goflow/internal/dag"
	"goflow/internal/metrics"
	"goflow/internal/scheduler"
	"goflow/internal/storage"
	"goflow/internal/types"
	"goflow/internal/version"

	"github.com/gorilla/mux"
)

type Server struct {
	repository *storage.Repository
	scheduler  *scheduler.Scheduler
	engine     *dag.Engine
	logger     *log.Logger
	router     *mux.Router
}

type APIResponse struct {
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
	Message string      `json:"message,omitempty"`
}

func NewServer(repository *storage.Repository, scheduler *scheduler.Scheduler, engine *dag.Engine, logger *log.Logger) *Server {
	s := &Server{
		repository: repository,
		scheduler:  scheduler,
		engine:     engine,
		logger:     logger,
		router:     mux.NewRouter(),
	}

	s.setupRoutes()
	return s
}

func (s *Server) setupRoutes() {
	api := s.router.PathPrefix("/api/v1").Subrouter()

	api.HandleFunc("/pipelines", s.listDAGs).Methods("GET")
	api.HandleFunc("/pipelines/{id}", s.getDAG).Methods("GET")
	api.HandleFunc("/pipelines/{id}", s.deleteDAG).Methods("DELETE")
	api.HandleFunc("/pipelines/{id}/trigger", s.triggerDAG).Methods("POST")
	api.HandleFunc("/pipelines/{id}/schedule", s.scheduleDAG).Methods("POST")
	api.HandleFunc("/pipelines/{id}/unschedule", s.unscheduleDAG).Methods("POST")

	api.HandleFunc("/runs", s.listRuns).Methods("GET")
	api.HandleFunc("/runs/{id}", s.getRun).Methods("GET")
	api.HandleFunc("/runs/{id}/tasks", s.getRunTasks).Methods("GET")

	api.HandleFunc("/tasks/{id}", s.getTask).Methods("GET")

	api.HandleFunc("/status", s.getStatus).Methods("GET")
	api.HandleFunc("/scheduled", s.getScheduledJobs).Methods("GET")
	api.HandleFunc("/metrics", s.getMetrics).Methods("GET")

	s.router.PathPrefix("/").Handler(http.FileServer(http.Dir("./webui/")))

	s.router.Use(s.recoveryMiddleware)
	s.router.Use(s.metricsMiddleware)
	s.router.Use(s.corsMiddleware)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

func (s *Server) listDAGs(w http.ResponseWriter, r *http.Request) {
	dags, err := s.repository.ListDAGs()
	if err != nil {
		s.sendError(w, http.StatusInternalServerError, "Failed to list DAGs", err)
		return
	}

	s.sendResponse(w, http.StatusOK, dags)
}

func (s *Server) getDAG(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	dagID := vars["id"]

	dag, err := s.repository.GetDAG(dagID)
	if err != nil {
		if err == types.ErrDAGNotFound {
			s.sendError(w, http.StatusNotFound, "DAG not found", err)
		} else {
			s.sendError(w, http.StatusInternalServerError, "Failed to get DAG", err)
		}
		return
	}

	s.sendResponse(w, http.StatusOK, dag)
}

func (s *Server) deleteDAG(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	dagID := vars["id"]

	s.scheduler.UnscheduleDAG(dagID)

	err := s.repository.DeleteDAG(dagID)
	if err != nil {
		s.sendError(w, http.StatusInternalServerError, "Failed to delete DAG", err)
		return
	}

	s.sendResponse(w, http.StatusOK, map[string]string{"message": "DAG deleted successfully"})
}

func (s *Server) triggerDAG(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	dagID := vars["id"]

	run, err := s.scheduler.TriggerDAG(dagID)
	if err != nil {
		s.sendError(w, http.StatusInternalServerError, "Failed to trigger DAG", err)
		return
	}

	s.sendResponse(w, http.StatusCreated, run)
}

func (s *Server) scheduleDAG(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	dagID := vars["id"]

	dag, err := s.repository.GetDAG(dagID)
	if err != nil {
		s.sendError(w, http.StatusNotFound, "DAG not found", err)
		return
	}

	if dag.Schedule == nil {
		s.sendError(w, http.StatusBadRequest, "DAG has no schedule defined", nil)
		return
	}

	err = s.scheduler.ScheduleDAG(dagID, dag.Schedule)
	if err != nil {
		s.sendError(w, http.StatusInternalServerError, "Failed to schedule DAG", err)
		return
	}

	s.sendResponse(w, http.StatusOK, map[string]string{"message": "DAG scheduled successfully"})
}

func (s *Server) unscheduleDAG(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	dagID := vars["id"]

	s.scheduler.UnscheduleDAG(dagID)
	s.sendResponse(w, http.StatusOK, map[string]string{"message": "DAG unscheduled successfully"})
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	dagID := r.URL.Query().Get("dag_id")
	limitStr := r.URL.Query().Get("limit")

	limit := 50
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	var runs []*types.DAGRun
	var err error

	if dagID != "" {
		runs, err = s.repository.GetDAGRuns(dagID, limit)
	} else {
		runs, err = s.repository.GetActiveDAGRuns()
	}

	if err != nil {
		s.sendError(w, http.StatusInternalServerError, "Failed to list runs", err)
		return
	}

	s.sendResponse(w, http.StatusOK, runs)
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	runIDStr := vars["id"]

	runID, err := strconv.ParseUint(runIDStr, 10, 32)
	if err != nil {
		s.sendError(w, http.StatusBadRequest, "Invalid run ID", err)
		return
	}

	run, err := s.repository.GetDAGRun(uint(runID))
	if err != nil {
		if err == types.ErrRunNotFound {
			s.sendError(w, http.StatusNotFound, "Run not found", err)
		} else {
			s.sendError(w, http.StatusInternalServerError, "Failed to get run", err)
		}
		return
	}

	s.sendResponse(w, http.StatusOK, run)
}

func (s *Server) getRunTasks(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	runIDStr := vars["id"]

	runID, err := strconv.ParseUint(runIDStr, 10, 32)
	if err != nil {
		s.sendError(w, http.StatusBadRequest, "Invalid run ID", err)
		return
	}

	run, err := s.repository.GetDAGRun(uint(runID))
	if err != nil {
		if err == types.ErrRunNotFound {
			s.sendError(w, http.StatusNotFound, "Run not found", err)
		} else {
			s.sendError(w, http.StatusInternalServerError, "Failed to get run", err)
		}
		return
	}

	s.sendResponse(w, http.StatusOK, run.TaskRuns)
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	taskIDStr := vars["id"]

	taskID, err := strconv.ParseUint(taskIDStr, 10, 32)
	if err != nil {
		s.sendError(w, http.StatusBadRequest, "Invalid task ID", err)
		return
	}

	s.sendResponse(w, http.StatusOK, map[string]interface{}{
		"id":      taskID,
		"message": "Task details endpoint - implementation pending",
	})
}

func (s *Server) getStatus(w http.ResponseWriter, r *http.Request) {
	versionInfo := version.GetVersion()

	status := map[string]interface{}{
		"status":    "healthy",
		"version":   versionInfo,
		"timestamp": s.getCurrentTimestamp(),
		"components": map[string]string{
			"database":  "connected",
			"scheduler": "running",
			"engine":    "running",
		},
	}

	s.sendResponse(w, http.StatusOK, status)
}

func (s *Server) getScheduledJobs(w http.ResponseWriter, r *http.Request) {
	jobs := s.scheduler.GetScheduledJobs()
	s.sendResponse(w, http.StatusOK, jobs)
}

func (s *Server) getMetrics(w http.ResponseWriter, r *http.Request) {
	m := metrics.GetGlobalMetrics()
	s.sendResponse(w, http.StatusOK, m.ToMap())
}

func (s *Server) sendResponse(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	response := APIResponse{Data: data}
	json.NewEncoder(w).Encode(response)
}

func (s *Server) sendError(w http.ResponseWriter, status int, message string, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	response := APIResponse{
		Error:   message,
		Message: message,
	}

	if err != nil {
		s.logger.Printf("API Error: %s - %v", message, err)
	}

	json.NewEncoder(w).Encode(response)
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.logger.Printf("%s %s %s", r.Method, r.URL.Path, r.RemoteAddr)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) getCurrentTimestamp() string {
	return fmt.Sprintf("%d", s.getCurrentTime())
}

func (s *Server) getCurrentTime() int64 {
	return time.Now().Unix()
}
