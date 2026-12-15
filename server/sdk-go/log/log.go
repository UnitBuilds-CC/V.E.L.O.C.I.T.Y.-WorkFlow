// Package log provides structured logging for the Velocity SDK.
package log

import (
	"fmt"
	"log"
	"os"
)

// Logger is the SDK logger interface.
type Logger interface {
	Debug(msg string, keyvals ...interface{})
	Info(msg string, keyvals ...interface{})
	Warn(msg string, keyvals ...interface{})
	Error(msg string, keyvals ...interface{})
	With(keyvals ...interface{}) Logger
}

// NewDefaultLogger creates a logger that writes to stderr.
func NewDefaultLogger() Logger {
	return &defaultLogger{l: log.New(os.Stderr, "", log.LstdFlags)}
}

type defaultLogger struct {
	l *log.Logger
}

func (d *defaultLogger) Debug(msg string, keyvals ...interface{}) {
	d.l.Printf("DEBUG %s%s", msg, formatKV(keyvals))
}
func (d *defaultLogger) Info(msg string, keyvals ...interface{}) {
	d.l.Printf("INFO  %s%s", msg, formatKV(keyvals))
}
func (d *defaultLogger) Warn(msg string, keyvals ...interface{}) {
	d.l.Printf("WARN  %s%s", msg, formatKV(keyvals))
}
func (d *defaultLogger) Error(msg string, keyvals ...interface{}) {
	d.l.Printf("ERROR %s%s", msg, formatKV(keyvals))
}
func (d *defaultLogger) With(keyvals ...interface{}) Logger {
	return &defaultLogger{l: d.l}
}

func formatKV(keyvals []interface{}) string {
	if len(keyvals) == 0 {
		return ""
	}
	s := ""
	for i := 0; i+1 < len(keyvals); i += 2 {
		s += fmt.Sprintf(" %v=%v", keyvals[i], keyvals[i+1])
	}
	return s
}

// fields is a helper to create structured log fields.
func fields(keyvals ...interface{}) []interface{} {
	return keyvals
}

// DefaultLogger is the package-level default logger.
var DefaultLogger Logger = NewDefaultLogger()

// With creates a child logger with additional key-value pairs.
func With(logger Logger, keyvals ...interface{}) Logger {
	if logger == nil {
		return DefaultLogger
	}
	return logger.With(keyvals...)
}
