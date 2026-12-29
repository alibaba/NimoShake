package log4go

import (
	"fmt"
	"io/ioutil"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// Logging after Close must not panic (send on closed channel), and Close must
// drain buffered records rather than dropping the tail of the log.

func TestFileLogWriterCloseSafetyAndDrain(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.log")
	w := NewFileLogWriter(path, false)
	assert.NotNil(t, w)
	w.SetFormat("%M")

	for i := 0; i < 5; i++ {
		w.LogWrite(&LogRecord{Message: "line", Created: time.Now()})
	}
	w.Close()
	// After Close, LogWrite must be a no-op, not a panic.
	w.LogWrite(&LogRecord{Message: "after-close", Created: time.Now()})

	data, err := ioutil.ReadFile(path)
	assert.NoError(t, err)
	assert.Equal(t, 5, strings.Count(string(data), "line"))
	assert.NotContains(t, string(data), "after-close")
}

func TestConsoleLogWriterCloseSafety(t *testing.T) {
	c := NewConsoleLogWriter()
	c.LogWrite(&LogRecord{Message: "before", Created: time.Now()})
	c.Close()
	c.LogWrite(&LogRecord{Message: "after", Created: time.Now()})
}

func TestSocketLogWriterCloseSafety(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	defer l.Close()
	go func() {
		conn, err := l.Accept()
		if err == nil {
			_, _ = ioutil.ReadAll(conn)
			conn.Close()
		}
	}()

	w := NewSocketLogWriter("tcp", l.Addr().String())
	assert.NotNil(t, w)
	w.LogWrite(&LogRecord{Message: "before", Created: time.Now()})
	w.Close()
	w.LogWrite(&LogRecord{Message: "after", Created: time.Now()})
}

func TestFileLogWriterRotateStillWorks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rot.log")
	w := NewFileLogWriter(path, true)
	assert.NotNil(t, w)
	w.SetFormat("%M")
	w.SetRotateLines(2)
	for i := 0; i < 5; i++ {
		w.LogWrite(&LogRecord{Message: "x", Created: time.Now()})
	}
	w.Close()
	// rotation should have produced backup files
	entries, err := ioutil.ReadDir(dir)
	assert.NoError(t, err)
	assert.Greater(t, len(entries), 1)
	_ = os.Remove(path)
}

// TestPostCloseWriteDoesNotEnqueue checks the queue directly: once Close has
// returned, LogWrite must not enqueue records even though the buffered queue
// still has room. Checking only the file contents would miss records left
// sitting in the queue.
func TestPostCloseWriteDoesNotEnqueue(t *testing.T) {
	dir := t.TempDir()
	w := NewFileLogWriter(filepath.Join(dir, "q.log"), false)
	assert.NotNil(t, w)
	w.Close()
	for i := 0; i < 2*LogBufferLength; i++ {
		w.LogWrite(&LogRecord{Message: "after-close", Created: time.Now()})
	}
	assert.Equal(t, 0, len(w.rec), "post-Close writes must not be enqueued")
}

// TestConcurrentLogCloseNoRace exercises Close/AddFilter (filter-map writes)
// concurrently with active logging (filter-map reads). Without synchronization
// this is a fatal concurrent map read/write; run with -race to verify.
func TestConcurrentLogCloseNoRace(t *testing.T) {
	dir := t.TempDir()
	log := NewDefaultLogger(DEBUG)
	log.AddFilter("file", DEBUG, NewFileLogWriter(filepath.Join(dir, "c.log"), false))

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 300; j++ {
				log.Info("concurrent message %d", j)
			}
		}()
	}
	for k := 0; k < 20; k++ {
		log.Close()
		log.AddFilter("file", DEBUG, NewFileLogWriter(filepath.Join(dir, "c.log"), false))
	}
	wg.Wait()
	log.Close()
}

// TestLogClosureThatClosesNoPanic reproduces a closure that closes the logger
// mid-call. Dispatch must run against the current (empty) filter set afterwards,
// not a stale snapshot, so it never writes to the closed FormatLogWriter (a bare
// channel whose Close closes it; sending would panic).
func TestLogClosureThatClosesNoPanic(t *testing.T) {
	log := NewDefaultLogger(DEBUG)
	log.AddFilter("format", DEBUG, NewFormatLogWriter(ioutil.Discard, "%M"))
	log.Info(func() string {
		log.Close()
		return "after-close"
	})
}

// TestConcurrentLoadConfigurationNoRace exercises XML reload (which Close()s and
// re-registers filters) concurrently with active logging. Registration must go
// through the locked AddFilter; run with -race to verify.
func TestConcurrentLoadConfigurationNoRace(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "log.xml")
	xml := fmt.Sprintf(`<logging>
  <filter enabled="true">
    <tag>file</tag>
    <type>file</type>
    <level>DEBUG</level>
    <property name="filename">%s</property>
    <property name="rotate">false</property>
  </filter>
</logging>`, filepath.Join(dir, "out.log"))
	assert.NoError(t, ioutil.WriteFile(cfg, []byte(xml), 0600))

	log := NewDefaultLogger(DEBUG)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			log.LoadConfiguration(cfg)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			log.Info("concurrent reload message %d", i)
		}
	}()
	wg.Wait()
	log.Close()
}

// TestLoggerCloseUnblocksStoppedWriter reproduces a file writer whose run
// goroutine exited on a write error: the queue fills and a log call blocks on
// enqueue. Logger.Close must still acquire the write lock and close the writer's
// done channel to wake the blocked call (dispatch must not hold the read lock
// while waiting to enqueue). Bounded waits detect a deadlock.
func TestLoggerCloseUnblocksStoppedWriter(t *testing.T) {
	dir := t.TempDir()
	w := NewFileLogWriter(filepath.Join(dir, "err.log"), false)
	assert.NotNil(t, w)
	w.SetFormat("%M")
	log := NewDefaultLogger(DEBUG)
	log.AddFilter("file", DEBUG, w)
	// Force write errors so the run goroutine exits without closing done.
	assert.NoError(t, w.file.Close())
	time.Sleep(50 * time.Millisecond)

	sent := make(chan struct{})
	go func() {
		for i := 0; i < 2*LogBufferLength; i++ {
			log.Info("message %d", i)
		}
		close(sent)
	}()
	time.Sleep(50 * time.Millisecond) // let the queue fill and the sender block

	closed := make(chan struct{})
	go func() { log.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Logger.Close deadlocked with a blocked log call on a stopped writer")
	}
	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked log call did not unblock after Close")
	}
}

// closeOnString calls Close from String(), exercising formatting that re-enters
// the logger. Formatting must run outside the map lock or this self-deadlocks.
type closeOnString struct{ log Logger }

func (c closeOnString) String() string {
	c.log.Close()
	return "x"
}

func TestFormatStringThatClosesNoDeadlock(t *testing.T) {
	log := NewDefaultLogger(DEBUG)
	done := make(chan struct{})
	go func() {
		log.Info("value=%s", closeOnString{log})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("formatting a String() that calls Close deadlocked")
	}
}

// legacyChannelWriter follows the original LogWriter contract: Close closes the
// channel and LogWrite must never be called after Close (it would panic).
type legacyChannelWriter chan *LogRecord

func (w legacyChannelWriter) LogWrite(rec *LogRecord) { w <- rec }
func (w legacyChannelWriter) Close()                    { close(w) }

// TestClosureCloseWithLegacyChannelWriter ensures a closure that closes the
// logger does not dispatch to a now-closed custom writer: dispatch must use the
// post-Close (empty) filter set, honoring the legacy LogWrite-after-Close contract.
func TestClosureCloseWithLegacyChannelWriter(t *testing.T) {
	log := NewDefaultLogger(DEBUG)
	w := make(legacyChannelWriter, LogBufferLength)
	go func() {
		for range w {
		}
	}()
	log.AddFilter("chan", DEBUG, w)
	log.Info(func() string {
		log.Close()
		return "x"
	})
}
