package incr_sync

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	"nimo-shake/pkg/log"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

func TestDrainReplaysAndFinishes(t *testing.T) {
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("8"), streamRow("9")}))
	assert.NoError(t, s.add([]*streams.Record{streamRow("10")}))

	d := testStreamShard(t)
	d.log = s
	d.batchChan = make(chan *streams.Record, 10)
	go d.drain()
	s.finish()

	var got []string
	for r := range d.batchChan {
		got = append(got, seqOf(r))
	}
	assert.Equal(t, []string{"8", "9", "10"}, got)
}

func TestDrainEmptySpool(t *testing.T) {
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	d := testStreamShard(t)
	d.log = s
	d.batchChan = make(chan *streams.Record, 1)
	go d.drain()
	s.finish()
	_, ok := <-d.batchChan
	assert.False(t, ok)
}

func TestWaitCapacityUnblocksOnAck(t *testing.T) {
	// Run the check in an isolated subprocess so installing a file logger does
	// not leak logger state into other tests. pkg/log swaps the logger atomically
	// (race-free), unlike the old log4go global filter map.
	if os.Getenv("NIMO_JOURNAL_CAPACITY_SUBPROC") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestWaitCapacityUnblocksOnAck$", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), "NIMO_JOURNAL_CAPACITY_SUBPROC=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated capacity check failed: %v\n%s", err, out)
		}
		return
	}

	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	// not full -> returns immediately
	assert.NoError(t, s.waitCapacity())

	assert.NoError(t, s.add([]*streams.Record{streamRow("5")}))
	s.mu.Lock()
	s.limit = 1 // force the spool to report full
	s.mu.Unlock()

	// Install an unbuffered file logger and use the synchronous "at capacity"
	// log line as a deterministic signal that the worker entered the full wait;
	// an always-nil implementation never logs and so fails the wait below.
	logDir := t.TempDir()
	if err := log.New("warn", logDir, "cap.log", true, 500, 7, 0); err != nil {
		t.Fatalf("install file logger: %v", err)
	}
	logFile := filepath.Join(logDir, "cap.log")

	done := make(chan error, 1)
	go func() { done <- s.waitCapacity() }()
	deadline := time.Now().Add(15 * time.Second)
	for {
		b, _ := os.ReadFile(logFile)
		if strings.Contains(string(b), "at capacity") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker never entered the full-capacity wait")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Having entered the full wait, it must still be blocked before the ack.
	select {
	case <-done:
		t.Fatal("waitCapacity returned before ack while the spool was full")
	default:
	}
	assert.NoError(t, s.ack(s.high))
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("waitCapacity did not unblock after ack")
	}
}

type errStreamReader struct{ err error }

func (r errStreamReader) GetShardIterator(*streams.GetShardIteratorInput) (*streams.GetShardIteratorOutput, error) {
	return nil, r.err
}
func (r errStreamReader) GetRecords(*streams.GetRecordsInput) (*streams.GetRecordsOutput, error) {
	return nil, r.err
}

type emptyIterReader struct{}

func (emptyIterReader) GetShardIterator(*streams.GetShardIteratorInput) (*streams.GetShardIteratorOutput, error) {
	return &streams.GetShardIteratorOutput{}, nil
}
func (emptyIterReader) GetRecords(*streams.GetRecordsInput) (*streams.GetRecordsOutput, error) {
	return nil, nil
}

func TestIteratorPaths(t *testing.T) {
	c := cursor{kind: checkpoint.IteratorTypeAtSequence, sequence: "9"}

	d := testStreamShard(t)
	d.dynamoStreamSession = &scriptedReader{read: func() *streams.GetRecordsOutput { return nil }}
	it, err := d.iterator(c)
	assert.NoError(t, err)
	assert.Equal(t, "renewed", it)

	d.dynamoStreamSession = errStreamReader{err: awserr.New("BadRequest", "no", nil)}
	_, err = d.iterator(c)
	assert.Error(t, err)

	d.dynamoStreamSession = emptyIterReader{}
	_, err = d.iterator(c)
	assert.Error(t, err)
}

func TestPollPaths(t *testing.T) {
	c := cursor{kind: checkpoint.IteratorTypeAtSequence, sequence: "9"}
	page := &streams.GetRecordsOutput{Records: []*streams.Record{streamRow("10")}}

	// retryable error then success
	d := testStreamShard(t)
	d.dynamoStreamSession = &scriptedReader{
		errors: []string{streams.ErrCodeLimitExceededException},
		read:   func() *streams.GetRecordsOutput { return page },
	}
	out, err := d.poll("it", c)
	assert.NoError(t, err)
	assert.Equal(t, page, out)

	// non-retryable error returns immediately
	d.dynamoStreamSession = &scriptedReader{
		errors: []string{streams.ErrCodeTrimmedDataAccessException},
		read:   func() *streams.GetRecordsOutput { return page },
	}
	_, err = d.poll("it", c)
	assert.Error(t, err)

	// empty response is an error
	d.dynamoStreamSession = &scriptedReader{read: func() *streams.GetRecordsOutput { return nil }}
	_, err = d.poll("it", c)
	assert.Error(t, err)
}

func TestSeqOfAndAfter(t *testing.T) {
	assert.Equal(t, "", seqOf(nil))
	assert.Equal(t, "", seqOf(&streams.Record{}))
	assert.Equal(t, "7", seqOf(streamRow("7")))

	assert.True(t, after("10", "9"))
	assert.True(t, after("9", ""))
	assert.False(t, after("", "9"))
	assert.False(t, after("", ""))
	assert.False(t, after("9", "10"))
	assert.True(t, after("010", "9"))
}

func TestValidatePageErrors(t *testing.T) {
	_, err := validatePage(logPage{})
	assert.Error(t, err)

	_, err = validatePage(logPage{Records: []*streams.Record{streamRow("9"), streamRow("8")}})
	assert.Error(t, err)

	incomplete := &streams.Record{EventName: aws.String("INSERT"), Dynamodb: &streams.StreamRecord{SequenceNumber: aws.String("9")}}
	_, err = validatePage(logPage{Records: []*streams.Record{incomplete}})
	assert.Error(t, err)

	end, err := validatePage(logPage{Records: []*streams.Record{streamRow("9")}})
	assert.NoError(t, err)
	assert.Equal(t, "9", end)
}

func TestResumeCursorErrors(t *testing.T) {
	_, err := resumeCursor(&checkpoint.Checkpoint{IteratorType: checkpoint.IteratorTypeAtSequence}, "")
	assert.Error(t, err) // missing sequence

	_, err = resumeCursor(&checkpoint.Checkpoint{IteratorType: "bogus", SequenceNumber: "9"}, "")
	assert.Error(t, err)

	c, err := resumeCursor(&checkpoint.Checkpoint{IteratorType: checkpoint.IteratorTypeTrimHorizon, SequenceNumber: "9"}, "")
	assert.NoError(t, err)
	assert.Equal(t, checkpoint.IteratorTypeAtSequence, c.kind)

	c, err = resumeCursor(&checkpoint.Checkpoint{IteratorType: checkpoint.IteratorTypeLatest, SequenceNumber: "9", ApproximateTime: "t"}, "20")
	assert.NoError(t, err)
	assert.Equal(t, "20", c.sequence)
	assert.Equal(t, checkpoint.IteratorTypeAfterSequence, c.kind)
}
