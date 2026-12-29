package incr_sync

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

type checkpointStub struct {
	checkpoint.Writer
	calls    int
	failures int
	saved    string
	status   string
}

func (s *checkpointStub) UpdateWithSet(_ string, fields map[string]interface{}, _ string) error {
	s.calls++
	if s.calls <= s.failures {
		return os.ErrPermission
	}
	if pos, ok := fields[checkpoint.FieldSeqNum].(string); ok {
		s.saved = pos
	}
	if status, ok := fields[checkpoint.FieldStatus].(string); ok {
		s.status = status
	}
	return nil
}

func testStreamShard(t *testing.T) *Dispatcher {
	t.Helper()
	return &Dispatcher{shard: &utils.ShardNode{Shard: &streams.Shard{ShardId: aws.String(t.Name())}, Table: t.Name(), ShardArn: "stream"},
		ns: utils.NS{Collection: t.Name()}, metric: new(utils.ReplicationMetric), ckptWriter: new(checkpointStub)}
}

func TestDurableCommitOrdering(t *testing.T) {
	d := testStreamShard(t)
	cp := d.ckptWriter.(*checkpointStub)
	cp.failures = 1
	s, err := openSpool(filepath.Join(t.TempDir(), "events"), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.add([]*streams.Record{streamRow("9")}); err != nil {
		t.Fatal(err)
	}
	d.log = s
	node := &ExecuteNode{lastSequenceNumber: "9"}
	if err := d.commit(node); err == nil || len(s.pages) != 1 || d.checkpointPosition != "" || cp.saved != "" {
		t.Fatal("failed checkpoint acknowledged")
	}
	if err := d.commit(node); err != nil || len(s.pages) != 0 || d.checkpointPosition != "9" || cp.saved != "9" {
		t.Fatal("same position not retried", err)
	}
	if err := d.commit(node); err == nil {
		t.Fatal("duplicate checkpoint")
	}
}

type blockingTarget struct {
	writer.Writer
	started, release chan struct{}
}

func (w blockingTarget) Insert([]interface{}, []interface{}) error {
	close(w.started)
	<-w.release
	return nil
}
func (w blockingTarget) Close() {}

func TestDurableParentHandoff(t *testing.T) {
	d := testStreamShard(t)
	cp := d.ckptWriter.(*checkpointStub)
	target := blockingTarget{started: make(chan struct{}), release: make(chan struct{})}
	d.targetWriter = target
	d.executorChan = make(chan *ExecuteNode, 1)
	d.executorChan <- &ExecuteNode{tp: EventInsert, lastSequenceNumber: "1", index: []interface{}{"k"}}
	close(d.executorChan)
	initial := GlobalFetcherMoreFlag[d.ns.Collection]
	done := make(chan struct{})
	go func() { d.executor(); close(done) }()
	select {
	case <-target.started:
	case <-time.After(time.Second):
		t.Fatal("no write")
	}
	if cp.calls != 0 || GlobalFetcherMoreFlag[d.ns.Collection] != initial {
		t.Fatal("premature parent completion")
	}
	close(target.release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("executor did not exit")
	}
	if cp.saved != "1" || cp.status != checkpoint.StatusDone || GlobalFetcherMoreFlag[d.ns.Collection] != initial+1 {
		t.Fatal("missing child trigger after commit")
	}
}

type scriptedReader struct {
	errors    []string
	iterators []cursor
	read      func() *streams.GetRecordsOutput
}

func (r *scriptedReader) GetShardIterator(in *streams.GetShardIteratorInput) (*streams.GetShardIteratorOutput, error) {
	r.iterators = append(r.iterators, cursor{kind: *in.ShardIteratorType, sequence: *in.SequenceNumber})
	return &streams.GetShardIteratorOutput{ShardIterator: aws.String("renewed")}, nil
}
func (r *scriptedReader) GetRecords(*streams.GetRecordsInput) (*streams.GetRecordsOutput, error) {
	if len(r.errors) > 0 {
		code := r.errors[0]
		r.errors = r.errors[1:]
		return nil, awserr.New(code, "", nil)
	}
	return r.read(), nil
}

func TestDurableCursorRetention(t *testing.T) {
	d := testStreamShard(t)
	start := &checkpoint.Checkpoint{IteratorType: checkpoint.IteratorTypeLatest, SequenceNumber: "9", ShardIt: "uncommitted-cursor", ApproximateTime: "observed"}
	c, err := resumeCursor(start, "")
	if err != nil || c.kind != checkpoint.IteratorTypeAtSequence || c.sequence != "9" {
		t.Fatal(c, err)
	}
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	d.log = s
	page := func() *streams.GetRecordsOutput {
		return &streams.GetRecordsOutput{Records: []*streams.Record{streamRow("9"), streamRow("10")}}
	}
	reader := &scriptedReader{errors: []string{streams.ErrCodeExpiredIteratorException}, read: page}
	d.dynamoStreamSession = reader
	tokens := make(chan struct{}, 1)
	tokens <- struct{}{}
	if err := d.getRecords("expired", c, tokens); err != nil {
		t.Fatal(err)
	}
	if len(reader.iterators) != 1 || reader.iterators[0].sequence != "9" || reader.iterators[0].kind != checkpoint.IteratorTypeAtSequence || s.high != "10" || d.ckptWriter.(*checkpointStub).calls != 0 {
		t.Fatal("incorrect read recovery")
	}
	c, err = resumeCursor(start, s.high)
	if err != nil || c.kind != checkpoint.IteratorTypeAfterSequence || c.sequence != "10" {
		t.Fatal(c, err)
	}
	reader.errors = []string{streams.ErrCodeTrimmedDataAccessException}
	if _, err := d.poll("trimmed", c); err == nil || len(reader.iterators) != 1 {
		t.Fatal("trim silently reset")
	}
	if checkCoverage("stream", nil, map[string]*checkpoint.Checkpoint{"9": start}) == nil {
		t.Fatal("uncommitted shard disappeared")
	}
	start.Status = checkpoint.StatusDone
	if err := checkCoverage("stream", nil, map[string]*checkpoint.Checkpoint{"9": start}); err != nil {
		t.Fatal(err)
	}
}

func TestDurableShardSlots(t *testing.T) {
	slots := make(chan struct{}, 2)
	reached := make(chan struct{}, 17)
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 17; i++ {
		d := testStreamShard(t)
		d.shard.Shard.ShardId = aws.String(fmt.Sprintf("%s-%d-%d", t.Name(), time.Now().UnixNano(), i))
		if !claimShard(d.shard) || claimShard(d.shard) {
			t.Fatal("duplicate claim")
		}
		d.readSlots = slots
		d.dynamoStreamSession = &scriptedReader{read: func() *streams.GetRecordsOutput {
			reached <- struct{}{}
			<-gate
			return &streams.GetRecordsOutput{NextShardIterator: aws.String("open")}
		}}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := d.poll("open", cursor{}); err != nil {
				t.Error(err)
			}
		}()
	}
	<-reached
	<-reached
	if len(slots) != 2 {
		t.Fatal("limit not applied")
	}
	close(gate)
	wg.Wait()
	if len(reached) != 15 || len(slots) != 0 {
		t.Fatal("open shards held slots")
	}
}

type failingReplacement struct {
	writer.Writer
}

func (failingReplacement) Insert([]interface{}, []interface{}) error { return nil }
func (failingReplacement) Update([]interface{}, []interface{}) error { return os.ErrPermission }

func TestDurableFailedReplacement(t *testing.T) {
	d := testStreamShard(t)
	d.executorChan = make(chan *ExecuteNode, 2)
	d.executorChan <- &ExecuteNode{tp: EventInsert, lastSequenceNumber: "102", index: []interface{}{"k"}}
	d.executorChan <- &ExecuteNode{tp: EventMODIFY, lastSequenceNumber: "103", index: []interface{}{"k"}}
	close(d.executorChan)
	if err := d.executeBatches(failingReplacement{}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("replacement failure lost: %v", err)
	}
	cp := d.ckptWriter.(*checkpointStub)
	if cp.calls != 1 || cp.saved != "102" || d.checkpointPosition != "102" || cp.status == checkpoint.StatusDone {
		t.Fatalf("failed replacement advanced shard: %+v, cursor %q", cp, d.checkpointPosition)
	}
}
