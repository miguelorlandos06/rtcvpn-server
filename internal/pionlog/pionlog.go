// pionlog — Factory de logging de pion (ICE/TURN/PC) integrado con slog,
// activable por variable de entorno:
//
//	PION_LOG=debug|info|warn   PION_SCOPES=ice,turnc,pc
//
// Sin PION_LOG solo se emiten los errores.
package pionlog

import (
	"fmt"
	"log/slog"
	"os"
	"strings"

	plog "github.com/pion/logging"
)

var level = func() plog.LogLevel {
	switch os.Getenv("PION_LOG") {
	case "debug":
		return plog.LogLevelDebug
	case "info":
		return plog.LogLevelInfo
	case "warn":
		return plog.LogLevelWarn
	default:
		return plog.LogLevelError
	}
}()

func enabled(scope string) bool {
	scopes := os.Getenv("PION_SCOPES")
	if scopes == "" {
		return true
	}
	for _, s := range strings.Split(scopes, ",") {
		if strings.HasPrefix(scope, strings.TrimSpace(s)) {
			return true
		}
	}
	return false
}

// Factory implementa plog.LoggerFactory.
type Factory struct{}

// Logger implementa plog.LeveledLogger escribiendo en slog.
type Logger struct{ scope string }

func (l *Logger) emit(lvl, msg string) {
	slog.Info("pion", "scope", l.scope, "lvl", lvl, "msg", msg)
}

func (l *Logger) Trace(string)                  {}
func (l *Logger) Tracef(string, ...interface{}) {}
func (l *Logger) Debug(msg string) {
	if level <= plog.LogLevelDebug && enabled(l.scope) {
		l.emit("debug", msg)
	}
}
func (l *Logger) Debugf(format string, a ...interface{}) {
	if level <= plog.LogLevelDebug && enabled(l.scope) {
		l.emit("debug", fmt.Sprintf(format, a...))
	}
}
func (l *Logger) Info(msg string) {
	if level <= plog.LogLevelInfo && enabled(l.scope) {
		l.emit("info", msg)
	}
}
func (l *Logger) Infof(format string, a ...interface{}) {
	if level <= plog.LogLevelInfo && enabled(l.scope) {
		l.emit("info", fmt.Sprintf(format, a...))
	}
}
func (l *Logger) Warn(msg string) {
	if level <= plog.LogLevelWarn && enabled(l.scope) {
		l.emit("warn", msg)
	}
}
func (l *Logger) Warnf(format string, a ...interface{}) {
	if level <= plog.LogLevelWarn && enabled(l.scope) {
		l.emit("warn", fmt.Sprintf(format, a...))
	}
}
func (l *Logger) Error(msg string) {
	if level <= plog.LogLevelError && enabled(l.scope) {
		l.emit("error", msg)
	}
}
func (l *Logger) Errorf(format string, a ...interface{}) {
	if level <= plog.LogLevelError && enabled(l.scope) {
		l.emit("error", fmt.Sprintf(format, a...))
	}
}

// NewLogger implementa LoggerFactory.
func (f *Factory) NewLogger(scope string) plog.LeveledLogger {
	return &Logger{scope: scope}
}
