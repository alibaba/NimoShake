package log

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// TestBufferedStopNoDeadlock reproduces uber-go/zap#1428: with a short flush
// interval, BufferedWriteSyncer.Stop must not deadlock against the flush loop.
// zap v1.27.0 held the lock while waiting for the flush loop to exit; v1.27.1
// waits outside the lock.
// TestBufferedStopNoDeadlock is a regression smoke test for uber-go/zap#1428:
// BufferedWriteSyncer.Stop with a short flush interval must complete promptly.
// zap v1.27.0 could deadlock here (Stop held the lock while waiting for the flush
// loop); v1.27.1 waits outside the lock. The deadlock is a narrow race, so this
// exercises the path rather than deterministically forcing the v1.27.0 hang.
func TestBufferedStopNoDeadlock(t *testing.T) {
	for i := 0; i < 50; i++ {
		var mu sync.Mutex
		n := 0
		ws := zapcore.AddSync(writerFunc(func(p []byte) (int, error) {
			mu.Lock()
			n += len(p)
			mu.Unlock()
			return len(p), nil
		}))
		b := &zapcore.BufferedWriteSyncer{WS: ws, Size: 1024, FlushInterval: time.Millisecond}
		_, _ = b.Write([]byte("hello"))
		done := make(chan error, 1)
		go func() { done <- b.Stop() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("BufferedWriteSyncer.Stop deadlocked (zap#1428)")
		}
	}
}

// countFlushLoops counts goroutines running zap's BufferedWriteSyncer.flushLoop.
func countFlushLoops() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "(*BufferedWriteSyncer).flushLoop")
}

// TestReinitReclaimsGoroutines ensures re-initialisation stops the previous
// instance's zap buffered flush goroutines instead of leaking one per New.
// (lumberjack v2.2.1's own millRun goroutine is not stopped by its Close — a
// library limitation outside this package's control.)
func TestReinitReclaimsGoroutines(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	dir := t.TempDir()
	for i := 0; i < 6; i++ {
		if err := New("info", dir, "reinit.log", false, 500, 7, 0); err != nil {
			t.Fatalf("New: %v", err)
		}
		Logger.Infof("message %d", i)
	}
	Logger.Close()
	// flushLoop goroutines exit asynchronously after Stop; wait for them.
	deadline := time.Now().Add(3 * time.Second)
	for countFlushLoops() > 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := countFlushLoops(); got != 0 {
		t.Fatalf("zap flushLoop goroutines leaked after re-init+Close: %d", got)
	}
}

// TestCloseClosesFileAndStopsAccepting ensures Close releases the file and that
// later logs do not reopen/append to it (unbuffered mode).
func TestCloseClosesFileAndStopsAccepting(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	dir := t.TempDir()
	if err := New("info", dir, "close.log", true, 500, 7, 0); err != nil {
		t.Fatalf("New: %v", err)
	}
	Logger.Infof("before-close")
	Logger.Close()
	Logger.Infof("after-close")

	b, err := os.ReadFile(filepath.Join(dir, "close.log"))
	assert.NoError(t, err)
	assert.Contains(t, string(b), "before-close")
	assert.NotContains(t, string(b), "after-close")
}

// blockingSyncer blocks Sync until released, to pause Close after it has loaded
// the current state.
type blockingSyncer struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingSyncer) Write(p []byte) (int, error) { return len(p), nil }
func (b *blockingSyncer) Sync() error {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return nil
}

// TestCloseDoesNotClobberNewLogger ensures an old Close, paused mid-Sync while a
// new logger is installed, does not overwrite the new state with a nop logger.
func TestCloseDoesNotClobberNewLogger(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	dir := t.TempDir()
	bs := &blockingSyncer{started: make(chan struct{}), release: make(chan struct{})}
	core := zapcore.NewCore(zapcore.NewConsoleEncoder(zapcore.EncoderConfig{MessageKey: "msg"}), bs, zapcore.InfoLevel)
	Logger.state.Store(&loggerState{sugared: zap.New(core).Sugar()})

	closeDone := make(chan error, 1)
	go func() { closeDone <- Logger.Close() }()
	<-bs.started // Close has loaded the old state and is blocked in Sync

	if err := New("info", dir, "b.log", true, 500, 7, 0); err != nil {
		t.Fatalf("New: %v", err)
	}
	Logger.Infof("new-logger-line")
	assert.NoError(t, Logger.Sync())

	close(bs.release) // let the old Close finish
	<-closeDone

	Logger.Infof("after-old-close")
	assert.NoError(t, Logger.Sync())
	b, err := os.ReadFile(filepath.Join(dir, "b.log"))
	assert.NoError(t, err)
	assert.Contains(t, string(b), "new-logger-line")
	assert.Contains(t, string(b), "after-old-close", "old Close clobbered the new logger")
}

// closeDuringString closes the logger and moves the file away mid-format.
type closeDuringString struct{ dir string }

func (c closeDuringString) String() string {
	Logger.Close()
	_ = os.Rename(filepath.Join(c.dir, "reopen.log"), filepath.Join(c.dir, "moved.log"))
	return "trigger"
}

// TestInflightLogDoesNotReopenAfterClose ensures a log call already in progress
// when Close runs cannot reopen the file afterwards via the old sink.
func TestInflightLogDoesNotReopenAfterClose(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	dir := t.TempDir()
	if err := New("info", dir, "reopen.log", true, 500, 7, 0); err != nil {
		t.Fatalf("New: %v", err)
	}
	Logger.Infof("value=%s", closeDuringString{dir})

	_, err := os.Stat(filepath.Join(dir, "reopen.log"))
	assert.True(t, os.IsNotExist(err), "in-flight log reopened the file after Close")
}

// TestBufferedCloseDuringFirstFormatNoLeak ensures that when the first log's
// formatting calls Close (before the buffer is initialised), the subsequent
// write does not start a buffered flushLoop that is never stopped.
func TestBufferedCloseDuringFirstFormatNoLeak(t *testing.T) {
	previous := Logger.state.Load()
	t.Cleanup(func() { Logger.state.Store(previous) })

	dir := t.TempDir()
	if err := New("info", dir, "reopen.log", false, 500, 7, 0); err != nil { // buffered
		t.Fatalf("New: %v", err)
	}
	before := countFlushLoops()
	Logger.Infof("value=%s", closeDuringString{dir}) // String() calls Close before any write

	deadline := time.Now().Add(2 * time.Second)
	for countFlushLoops() > before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := countFlushLoops(); got > before {
		t.Fatalf("buffered flushLoop leaked after Close during first format: before=%d now=%d", before, got)
	}
}

// blockingTarget blocks Write until released, to hold an in-flight write inside
// the guard lock.
type blockingTarget struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	writes  int32
}

func (b *blockingTarget) Write(p []byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	<-b.release
	atomic.AddInt32(&b.writes, 1)
	return len(p), nil
}
func (b *blockingTarget) Sync() error { return nil }

// TestGuardedCloseWaitsForInflightWrite ensures Close cannot return while a write
// is in flight (the closed-check and Write are one atomic step), and a write
// after Close is dropped rather than reaching the target.
func TestGuardedCloseWaitsForInflightWrite(t *testing.T) {
	bt := &blockingTarget{started: make(chan struct{}), release: make(chan struct{})}
	var closedTarget int32
	closeTarget := func() error { atomic.AddInt32(&closedTarget, 1); return nil }
	g, closer := guardedWriteSyncer(bt, true, closeTarget) // unbuffered

	writeDone := make(chan struct{})
	go func() { _, _ = g.Write([]byte("inflight")); close(writeDone) }()
	<-bt.started // write holds the guard lock, blocked in the target

	closeDone := make(chan error, 1)
	go func() { closeDone <- closer() }()
	select {
	case <-closeDone:
		t.Fatal("Close returned while a write was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(bt.release) // let the in-flight write finish
	<-writeDone
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the write completed")
	}

	_, _ = g.Write([]byte("late"))
	assert.Equal(t, int32(1), atomic.LoadInt32(&bt.writes), "late write reached the target after Close")
	assert.Equal(t, int32(1), atomic.LoadInt32(&closedTarget))
}

// TestGuardedBufferedConcurrentCloseNoLeak stresses concurrent first-write vs
// Close in buffered mode and asserts no orphan flushLoop accumulates.
func TestGuardedBufferedConcurrentCloseNoLeak(t *testing.T) {
	base := countFlushLoops()
	for iter := 0; iter < 50; iter++ {
		bt := &blockingTarget{started: make(chan struct{}), release: make(chan struct{})}
		close(bt.release)
		g, closer := guardedWriteSyncer(bt, false, nil) // buffered
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = g.Write([]byte("first")) }()
		_ = closer()
		wg.Wait()
	}
	deadline := time.Now().Add(3 * time.Second)
	for countFlushLoops() > base && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := countFlushLoops(); got > base {
		t.Fatalf("orphan flushLoop after concurrent buffered close: base=%d now=%d", base, got)
	}
}
