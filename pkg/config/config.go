package config

import (
	"os"
	"strconv"
	"time"
)

const (
	DefaultPort           = "8080"
	DefaultWorkers        = 4
	DefaultDBHost         = "localhost"
	DefaultDBPort         = 5432
	DefaultDBUser         = "goflow"
	DefaultDBPassword     = "goflow123"
	DefaultDBName         = "goflow"
	DefaultSSLMode        = "disable"
	DefaultRequestTimeout = 30 * time.Second
	DefaultRetryCount     = 3
	DefaultSchedulerTick  = 1 * time.Second
)

type Config struct {
	Port      string
	Workers   int
	Database  DatabaseConfig
	DAGsDir   string
	LogLevel  string
	WebUIDir  string
}

type DatabaseConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	DBName   string
	SSLMode  string
}

func LoadFromEnv() *Config {
	return &Config{
		Port:     getEnv("PORT", DefaultPort),
		Workers:  getEnvInt("WORKERS", DefaultWorkers),
		DAGsDir:  getEnv("DAGS_DIR", "./examples"),
		LogLevel: getEnv("LOG_LEVEL", "info"),
		WebUIDir: getEnv("WEBUI_DIR", "./webui"),
		Database: DatabaseConfig{
			Host:     getEnv("DB_HOST", DefaultDBHost),
			Port:     getEnvInt("DB_PORT", DefaultDBPort),
			User:     getEnv("DB_USER", DefaultDBUser),
			Password: getEnv("DB_PASSWORD", DefaultDBPassword),
			DBName:   getEnv("DB_NAME", DefaultDBName),
			SSLMode:  getEnv("DB_SSLMODE", DefaultSSLMode),
		},
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}