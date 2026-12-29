package log

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

const (
	defaultMaxSizeMB                 = 20
	defaultMaxAge                    = 7
	timeLayout                       = "2006/01/02 15:04:05 MST"
	bufferedWriteSyncerSize          = 32 * 1024
	bufferedWriteSyncerFlushInterval = time.Second
)

const criticalLevel zapcore.Level = zapcore.FatalLevel + 1

var Logger = newNopLogger()

func newNopLogger() *ZapLogger {
	l := &ZapLogger{}
	l.state.Store(&loggerState{sugared: zap.NewNop().Sugar()})
	return l
}

var logLevelMap = map[string]zapcore.Level{
	"all":     zapcore.DebugLevel,
	"debug":   zapcore.DebugLevel,
	"info":    zapcore.InfoLevel,
	"warn":    zapcore.WarnLevel,
	"warning": zapcore.WarnLevel,
	"error":   zapcore.ErrorLevel,
}

// ZapLogger is installed once in the package-level Logger and never replaced.
// Re-initialisation swaps one immutable state value atomically, so goroutines
// that are already logging cannot race with a later InitialLogger call, and a
// concurrent Close can never see a new logger paired with the previous closers.
type ZapLogger struct {
	state atomic.Pointer[loggerState]
}

type loggerState struct {
	sugared *zap.SugaredLogger
	closers *closeState
}

type closeState struct {
	stop []func() error
	once sync.Once
}

// generation counts successful New calls. The Logger pointer is stable by
// design, so tests that need to detect re-initialisation compare this instead.
var generation atomic.Uint64

func Generation() uint64 { return generation.Load() }

// sugared returns nil for a nil receiver or an uninitialised logger.
func (l *ZapLogger) sugared() *zap.SugaredLogger {
	if l == nil {
		return nil
	}
	if s := l.state.Load(); s != nil {
		return s.sugared
	}
	return nil
}

func New(logLevel, logDir, logFile string,
	logFlush bool, maxSizeMB, maxAge, verbose int) error {
	level := parseLogLevel(logLevel)
	maxSizeMB = normalizeMaxSize(maxSizeMB)
	maxAge = normalizeMaxAge(maxAge)

	encoderConfig := zapcore.EncoderConfig{
		TimeKey:          "time",
		LevelKey:         "level",
		NameKey:          zapcore.OmitKey,
		CallerKey:        zapcore.OmitKey,
		FunctionKey:      zapcore.OmitKey,
		MessageKey:       "msg",
		StacktraceKey:    zapcore.OmitKey,
		LineEnding:       zapcore.DefaultLineEnding,
		ConsoleSeparator: " ",
		EncodeTime:       encodeTime,
		EncodeLevel:      encodeLevel,
	}
	encoder := zapcore.NewConsoleEncoder(encoderConfig)

	var (
		cores               []zapcore.Core
		stopBufferedWriters []func() error
	)

	if verbose == 0 || verbose == 1 {
		if logFile == "" {
			return fmt.Errorf("log.file is empty")
		}

		fileWriter := &lumberjack.Logger{
			Filename: filepath.Join(logDir, logFile),
			MaxSize:  maxSizeMB,
			MaxAge:   maxAge,
			Compress: false,
		}
		sink := &fileSink{w: fileWriter}
		fileSyncer, stopFile := guardedWriteSyncer(sink, logFlush, sink.Close)
		stopBufferedWriters = append(stopBufferedWriters, stopFile)
		cores = append(cores, zapcore.NewCore(encoder, fileSyncer, level))
	}

	if verbose == 1 || verbose == 2 {
		consoleSyncer, stopConsole := guardedWriteSyncer(zapcore.AddSync(os.Stdout), logFlush, nil)
		stopBufferedWriters = append(stopBufferedWriters, stopConsole)
		cores = append(cores, zapcore.NewCore(encoder, consoleSyncer, level))
	}

	if len(cores) == 0 {
		return fmt.Errorf("verbose[%d] is invalid", verbose)
	}

	// Reclaim the previous instance so re-initialisation does not leak its
	// buffered flush goroutines or leave its file open. Done after the new
	// logger is built so a failed New leaves the old instance intact.
	if old := Logger.state.Load(); old != nil && old.closers != nil {
		old.closers.once.Do(func() {
			for _, stop := range old.closers.stop {
				_ = stop()
			}
		})
	}

	baseLogger := zap.New(zapcore.NewTee(cores...)).Sugar()
	Logger.state.Store(&loggerState{
		sugared: baseLogger,
		closers: &closeState{stop: stopBufferedWriters},
	})
	generation.Add(1)
	return nil
}

func buildWriteSyncer(
	target zapcore.WriteSyncer,
	logFlush bool,
) (zapcore.WriteSyncer, func() error) {
	if logFlush {
		return target, nil
	}

	buffered := &zapcore.BufferedWriteSyncer{
		WS:            target,
		Size:          bufferedWriteSyncerSize,
		FlushInterval: bufferedWriteSyncerFlushInterval,
	}
	return buffered, buffered.Stop
}

// fileSink adapts a lumberjack logger to zapcore.WriteSyncer. Write/close
// guarding lives in the outer guardedSyncer so it also covers the buffer.
type fileSink struct {
	w *lumberjack.Logger
}

func (f *fileSink) Write(p []byte) (int, error) { return f.w.Write(p) }

func (f *fileSink) Sync() error {
	// lumberjack writes straight to the file and exposes no Sync; match the
	// no-op Sync that zapcore.AddSync gives a non-Sync writer.
	return nil
}

func (f *fileSink) Close() error { return f.w.Close() }

// guardedSyncer wraps the (possibly buffered) write syncer with a close guard at
// the OUTER layer. A mutex makes the closed-check and the underlying Write one
// atomic step relative to Close: an admitted write finishes before Close marks
// closed, and any later write sees closed and is dropped before reaching the
// buffer (so it cannot start a flushLoop that escapes shutdown, nor reopen the
// file). The lock covers only the sink write, not formatting callbacks.
type guardedSyncer struct {
	mu     sync.Mutex
	ws     zapcore.WriteSyncer
	closed bool
}

func (g *guardedSyncer) Write(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return len(p), nil
	}
	return g.ws.Write(p)
}

func (g *guardedSyncer) Sync() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil
	}
	return g.ws.Sync()
}

// guardedWriteSyncer builds the (optionally buffered) syncer wrapped in a close
// guard. The returned closer first stops accepting writes (waiting for any
// admitted write to finish), then drains/stops the buffer, then closes the target
// (e.g. the file). closeTarget may be nil (console).
func guardedWriteSyncer(target zapcore.WriteSyncer, logFlush bool, closeTarget func() error) (zapcore.WriteSyncer, func() error) {
	ws, stop := buildWriteSyncer(target, logFlush)
	g := &guardedSyncer{ws: ws}
	closer := func() error {
		g.mu.Lock()
		g.closed = true // wait for in-flight writes, then stop accepting new ones
		g.mu.Unlock()
		var err error
		if stop != nil {
			err = stop() // drain + stop the flushLoop
		}
		if closeTarget != nil {
			if cerr := closeTarget(); err == nil {
				err = cerr
			}
		}
		return err
	}
	return g, closer
}

func normalizeMaxSize(maxSizeMB int) int {
	if maxSizeMB <= 0 {
		return defaultMaxSizeMB
	}
	return maxSizeMB
}

func normalizeMaxAge(maxAge int) int {
	if maxAge <= 0 {
		return defaultMaxAge
	}
	return maxAge
}

func parseLogLevel(level string) zapcore.Level {
	if parsed, ok := logLevelMap[strings.ToLower(level)]; ok {
		return parsed
	}
	return zapcore.DebugLevel
}

func encodeTime(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
	enc.AppendString("[" + t.Format(timeLayout) + "]")
}

func encodeLevel(level zapcore.Level, enc zapcore.PrimitiveArrayEncoder) {
	switch level {
	case zapcore.DebugLevel:
		enc.AppendString("[DEBUG]")
	case zapcore.InfoLevel:
		enc.AppendString("[INFO]")
	case zapcore.WarnLevel:
		enc.AppendString("[WARNING]")
	case zapcore.ErrorLevel:
		enc.AppendString("[ERROR]")
	case criticalLevel, zapcore.DPanicLevel, zapcore.PanicLevel, zapcore.FatalLevel:
		enc.AppendString("[CRITICAL]")
	default:
		enc.AppendString("[" + strings.ToUpper(level.String()) + "]")
	}
}

func formatArgs(args ...any) string {
	if len(args) == 0 {
		return ""
	}
	return fmt.Sprintf(strings.Repeat(" %v", len(args))[1:], args...)
}

func (l *ZapLogger) log(level zapcore.Level, message string) {
	if lg := l.sugared(); lg != nil {
		lg.Desugar().Log(level, message)
	}
}

func (l *ZapLogger) Printf(format string, args ...any) {
	l.Infof(format, args...)
}

func (l *ZapLogger) Print(args ...any) {
	l.Infof("%s", formatArgs(args...))
}

func (l *ZapLogger) Println(args ...any) {
	l.Infof("%s", formatArgs(args...))
}

func (l *ZapLogger) Debugf(format string, args ...any) {
	if lg := l.sugared(); lg != nil {
		lg.Debugf(format, args...)
	}
}

func (l *ZapLogger) Infof(format string, args ...any) {
	if lg := l.sugared(); lg != nil {
		lg.Infof(format, args...)
	}
}

func (l *ZapLogger) Warnf(format string, args ...any) {
	if lg := l.sugared(); lg != nil {
		lg.Warnf(format, args...)
	}
}

func (l *ZapLogger) Errorf(format string, args ...any) {
	if lg := l.sugared(); lg != nil {
		lg.Errorf(format, args...)
	}
}

func (l *ZapLogger) Criticalf(format string, args ...any) {
	l.log(criticalLevel, fmt.Sprintf(format, args...))
}

func (l *ZapLogger) Fatalf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	l.log(criticalLevel, message)
	_ = l.Sync()
	os.Exit(1)
}

func (l *ZapLogger) Panicf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	l.log(criticalLevel, message)
	_ = l.Sync()
	panic(message)
}

func (l *ZapLogger) Debug(format string, args ...any) {
	l.Debugf(format, args...)
}

func (l *ZapLogger) Info(format string, args ...any) {
	l.Infof(format, args...)
}

func (l *ZapLogger) Warn(format string, args ...any) {
	l.Warnf(format, args...)
}

func (l *ZapLogger) Error(format string, args ...any) {
	l.Errorf(format, args...)
}

func (l *ZapLogger) Critical(format string, args ...any) {
	l.Criticalf(format, args...)
}

func (l *ZapLogger) Fatal(args ...any) {
	l.Fatalf("%s", formatArgs(args...))
}

func (l *ZapLogger) Fatalln(args ...any) {
	l.Fatalf("%s", formatArgs(args...))
}

func (l *ZapLogger) Panic(args ...any) {
	message := formatArgs(args...)
	l.log(criticalLevel, message)
	_ = l.Sync()
	panic(message)
}

func (l *ZapLogger) Crashf(format string, args ...any) {
	l.Panicf(format, args...)
}

func (l *ZapLogger) Crash(args ...any) {
	l.Panic(args...)
}

func (l *ZapLogger) Sync() error {
	if lg := l.sugared(); lg != nil {
		return lg.Sync()
	}
	return nil
}

func (l *ZapLogger) Close() error {
	if l == nil {
		return nil
	}

	// Load once so Sync and the closer stop act on the same generation; two
	// loads could Sync generation N but stop generation N+1's closers if a New
	// lands between them.
	s := l.state.Load()
	var syncErr error
	if s != nil && s.sugared != nil {
		syncErr = s.sugared.Sync()
	}
	if s != nil && s.closers != nil {
		s.closers.once.Do(func() {
			for _, stop := range s.closers.stop {
				if stopErr := stop(); syncErr == nil && stopErr != nil {
					syncErr = stopErr
				}
			}
		})
	}
	// Stop accepting new logs after Close, but only if no newer logger was
	// installed meanwhile: CompareAndSwap avoids an old Close overwriting a
	// fresh New's state (which would silently drop the new logger's output).
	l.state.CompareAndSwap(s, &loggerState{sugared: zap.NewNop().Sugar()})
	return syncErr
}
