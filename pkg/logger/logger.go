package logger

import (
	"log"
	"os"
)

type Level int

const (
	DEBUG Level = iota
	INFO
	WARN
	ERROR
)

type Logger struct {
	*log.Logger
	level Level
}

func New(level string) *Logger {
	l := &Logger{
		Logger: log.New(os.Stdout, "[GoFlow] ", log.LstdFlags|log.Lshortfile),
		level:  parseLevel(level),
	}
	return l
}

func (l *Logger) Debug(v ...interface{}) {
	if l.level <= DEBUG {
		l.Logger.SetPrefix("[GoFlow/DEBUG] ")
		l.Logger.Println(v...)
	}
}

func (l *Logger) Info(v ...interface{}) {
	if l.level <= INFO {
		l.Logger.SetPrefix("[GoFlow/INFO] ")
		l.Logger.Println(v...)
	}
}

func (l *Logger) Warn(v ...interface{}) {
	if l.level <= WARN {
		l.Logger.SetPrefix("[GoFlow/WARN] ")
		l.Logger.Println(v...)
	}
}

func (l *Logger) Error(v ...interface{}) {
	if l.level <= ERROR {
		l.Logger.SetPrefix("[GoFlow/ERROR] ")
		l.Logger.Println(v...)
	}
}

func (l *Logger) Debugf(format string, v ...interface{}) {
	if l.level <= DEBUG {
		l.Logger.SetPrefix("[GoFlow/DEBUG] ")
		l.Logger.Printf(format, v...)
	}
}

func (l *Logger) Infof(format string, v ...interface{}) {
	if l.level <= INFO {
		l.Logger.SetPrefix("[GoFlow/INFO] ")
		l.Logger.Printf(format, v...)
	}
}

func (l *Logger) Warnf(format string, v ...interface{}) {
	if l.level <= WARN {
		l.Logger.SetPrefix("[GoFlow/WARN] ")
		l.Logger.Printf(format, v...)
	}
}

func (l *Logger) Errorf(format string, v ...interface{}) {
	if l.level <= ERROR {
		l.Logger.SetPrefix("[GoFlow/ERROR] ")
		l.Logger.Printf(format, v...)
	}
}

func parseLevel(level string) Level {
	switch level {
	case "debug":
		return DEBUG
	case "info":
		return INFO
	case "warn":
		return WARN
	case "error":
		return ERROR
	default:
		return INFO
	}
}
