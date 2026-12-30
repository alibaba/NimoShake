package log

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type stringArrayEncoder struct {
	values []string
}

func (e *stringArrayEncoder) AppendArray(zapcore.ArrayMarshaler) error   { return nil }
func (e *stringArrayEncoder) AppendObject(zapcore.ObjectMarshaler) error { return nil }
func (e *stringArrayEncoder) AppendReflected(interface{}) error          { return nil }
func (e *stringArrayEncoder) AppendBool(bool)                            {}
func (e *stringArrayEncoder) AppendByteString([]byte)                    {}
func (e *stringArrayEncoder) AppendComplex128(complex128)                {}
func (e *stringArrayEncoder) AppendComplex64(complex64)                  {}
func (e *stringArrayEncoder) AppendFloat64(float64)                      {}
func (e *stringArrayEncoder) AppendFloat32(float32)                      {}
func (e *stringArrayEncoder) AppendInt(int)                              {}
func (e *stringArrayEncoder) AppendInt64(int64)                          {}
func (e *stringArrayEncoder) AppendInt32(int32)                          {}
func (e *stringArrayEncoder) AppendInt16(int16)                          {}
func (e *stringArrayEncoder) AppendInt8(int8)                            {}
func (e *stringArrayEncoder) AppendString(s string)                      { e.values = append(e.values, s) }
func (e *stringArrayEncoder) AppendUint(uint)                            {}
func (e *stringArrayEncoder) AppendUint64(uint64)                        {}
func (e *stringArrayEncoder) AppendUint32(uint32)                        {}
func (e *stringArrayEncoder) AppendUint16(uint16)                        {}
func (e *stringArrayEncoder) AppendUint8(uint8)                          {}
func (e *stringArrayEncoder) AppendUintptr(uintptr)                      {}
func (e *stringArrayEncoder) AppendDuration(time.Duration)               {}
func (e *stringArrayEncoder) AppendTime(time.Time)                       {}

func TestPackageLevelWrappers(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	if err := New("debug", t.TempDir(), "wrappers.log", true, 20, 7, 0); err != nil {
		t.Fatalf("New() returned error: %v", err)
	}
	t.Cleanup(func() { _ = Logger.Close() })

	Debugf("debugf %d", 1)
	Infof("infof %d", 2)
	Warnf("warnf %d", 3)
	Errorf("errorf %d", 4)
	Criticalf("criticalf %d", 5)
	Debug("debug %d", 1)
	Info("info %d", 2)
	Warn("warn %d", 3)
	Error("error %d", 4)
	Critical("critical %d", 5)
	Printf("printf %d", 1)
	Print("print", 2)
	Println("println", 3)

	for name, call := range map[string]func(){
		"Panicf": func() { Panicf("panicf %d", 1) },
		"Crashf": func() { Crashf("crashf %d", 1) },
		"Crash":  func() { Crash("crash", 1) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			call()
		}()
	}

	if err := Sync(); err != nil {
		t.Fatalf("Sync() returned error: %v", err)
	}
	if err := Close(); err != nil {
		t.Fatalf("Close() returned error: %v", err)
	}
}

func TestZapLoggerEdgeCases(t *testing.T) {
	var nilLogger *ZapLogger
	if got := nilLogger.sugared(); got != nil {
		t.Fatalf("sugared() on nil receiver returned %v", got)
	}
	empty := &ZapLogger{}
	if got := empty.sugared(); got != nil {
		t.Fatalf("sugared() on empty logger returned %v", got)
	}
	if err := empty.Sync(); err != nil {
		t.Fatalf("Sync() on empty logger returned error: %v", err)
	}
	if err := nilLogger.Close(); err != nil {
		t.Fatalf("Close() on nil logger returned error: %v", err)
	}

	if err := New("info", t.TempDir(), "verbose.log", true, 20, 7, 3); err == nil {
		t.Fatal("expected invalid verbose to fail")
	}
	if got := parseLogLevel("not-a-level"); got != zapcore.DebugLevel {
		t.Fatalf("unexpected default level: %v", got)
	}

	var errEncoder stringArrayEncoder
	encodeLevel(zapcore.ErrorLevel, &errEncoder)
	encodeLevel(zapcore.Level(100), &errEncoder)
	if len(errEncoder.values) != 2 || errEncoder.values[0] != "[ERROR]" || errEncoder.values[1] != "[LEVEL(100)]" {
		t.Fatalf("unexpected encoded levels: %v", errEncoder.values)
	}

	buf := &bytes.Buffer{}
	ws, closer := guardedWriteSyncer(zapcore.AddSync(buf), true, nil)
	if err := closer(); err != nil {
		t.Fatalf("closer returned error: %v", err)
	}
	if err := ws.Sync(); err != nil {
		t.Fatalf("Sync() after close returned error: %v", err)
	}
}

func TestLoggerPrintMethodsAndCloseErrors(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	if err := New("info", t.TempDir(), "print.log", true, 20, 7, 0); err != nil {
		t.Fatalf("New() returned error: %v", err)
	}
	t.Cleanup(func() { _ = Logger.Close() })
	Logger.Printf("printf %d", 7)
	Logger.Print("print", 8)
	Logger.Println("println", 9)

	stopErr := errors.New("stop failed")
	l := &ZapLogger{}
	l.state.Store(&loggerState{
		sugared: zap.NewNop().Sugar(),
		closers: &closeState{stop: []func() error{func() error { return stopErr }}},
	})
	if err := l.Close(); !errors.Is(err, stopErr) {
		t.Fatalf("expected stop error, got %v", err)
	}
}
