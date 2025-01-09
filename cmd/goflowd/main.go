package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"goflow/internal/api"
	"goflow/internal/dag"
	"goflow/internal/executor"
	"goflow/internal/scheduler"
	"goflow/internal/storage"
	"goflow/internal/version"
	"goflow/pkg/config"
)

var (
	port     = flag.String("port", "8080", "HTTP server port")
	dbHost   = flag.String("db-host", "localhost", "Database host")
	dbPort   = flag.Int("db-port", 5432, "Database port")
	dbUser   = flag.String("db-user", "goflow", "Database user")
	dbPass   = flag.String("db-password", "goflow123", "Database password")
	dbName   = flag.String("db-name", "goflow", "Database name")
	workers  = flag.Int("workers", 4, "Number of worker goroutines")
	dagsDir  = flag.String("dags-dir", "./examples", "Directory containing DAG files")
	logLevel = flag.String("log-level", "info", "Log level (debug, info, warn, error)")
)

func main() {
	flag.Parse()

	cfg := config.LoadFromEnv()

	if *port != "8080" {
		cfg.Port = *port
	}
	if *workers != 4 {
		cfg.Workers = *workers
	}
	if *dagsDir != "./examples" {
		cfg.DAGsDir = *dagsDir
	}
	if *dbHost != "localhost" {
		cfg.Database.Host = *dbHost
	}
	if *dbPort != 5432 {
		cfg.Database.Port = *dbPort
	}
	if *dbUser != "goflow" {
		cfg.Database.User = *dbUser
	}
	if *dbPass != "goflow123" {
		cfg.Database.Password = *dbPass
	}
	if *dbName != "goflow" {
		cfg.Database.DBName = *dbName
	}

	logger := log.New(os.Stdout, "[GoFlow] ", log.LstdFlags|log.Lshortfile)
	logger.Printf("Starting %s", version.GetVersion().String())

	dbConfig := &storage.Config{
		Host:     cfg.Database.Host,
		Port:     cfg.Database.Port,
		User:     cfg.Database.User,
		Password: cfg.Database.Password,
		DBName:   cfg.Database.DBName,
		SSLMode:  cfg.Database.SSLMode,
	}

	db, err := storage.NewDatabase(dbConfig)
	if err != nil {
		logger.Fatalf("Failed to connect to database: %v", err)
	}
	logger.Println("Connected to database")

	repository := storage.NewRepository(db)

	registry := executor.NewExecutorRegistry()
	registry.RegisterDefaults()

	engine := dag.NewEngine(repository, registry, cfg.Workers, logger)

	scheduler := scheduler.NewScheduler(repository, engine, logger)

	server := api.NewServer(repository, scheduler, engine, logger)

	if cfg.DAGsDir != "" {
		loadDAGsFromDirectory(cfg.DAGsDir, repository, scheduler, logger)
	}

	if err := scheduler.Start(); err != nil {
		logger.Fatalf("Failed to start scheduler: %v", err)
	}

	httpServer := &http.Server{
		Addr:    ":" + cfg.Port,
		Handler: server,
	}

	go func() {
		logger.Printf("Starting HTTP server on port %s", cfg.Port)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("HTTP server failed: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Println("Shutting down gracefully...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Printf("HTTP server shutdown error: %v", err)
	}

	scheduler.Stop()
	logger.Println("GoFlow stopped")
}

func loadDAGsFromDirectory(dir string, repository *storage.Repository, scheduler *scheduler.Scheduler, logger *log.Logger) {
	parser := dag.NewParser()
	dags, err := parser.LoadFromDirectory(dir)
	if err != nil {
		logger.Printf("Failed to load DAGs from directory %s: %v", dir, err)
		return
	}

	logger.Printf("Loading %d DAGs from %s", len(dags), dir)

	for _, d := range dags {
		existing, err := repository.GetDAG(d.ID)
		if err == nil && existing != nil {
			logger.Printf("DAG %s already exists, skipping", d.ID)
			continue
		}

		if err := repository.SaveDAG(d); err != nil {
			logger.Printf("Failed to save DAG %s: %v", d.ID, err)
			continue
		}

		if d.Schedule != nil {
			if err := scheduler.ScheduleDAG(d.ID, d.Schedule); err != nil {
				logger.Printf("Failed to schedule DAG %s: %v", d.ID, err)
			}
		}

		logger.Printf("Loaded DAG: %s", d.ID)
	}
}
