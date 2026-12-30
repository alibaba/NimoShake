package incr_sync

import (
	"errors"
	"io/ioutil"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

func TestPersistRetriesWithoutJournal(t *testing.T) {
	d := testStreamShard(t)
	cp := d.ckptWriter.(*checkpointStub)
	cp.failures = 10
	err := d.persist(map[string]interface{}{checkpoint.FieldSeqNum: "1"})
	assert.Error(t, err)
	assert.Equal(t, 4, cp.calls)

	d2 := testStreamShard(t)
	cp2 := d2.ckptWriter.(*checkpointStub)
	cp2.failures = 10
	err = d2.finishShard()
	assert.Error(t, err)
	assert.Equal(t, 4, cp2.calls)
}

func TestFilteredEventInvalidInputs(t *testing.T) {
	for _, rec := range []*streams.Record{
		nil,
		{EventName: aws.String(EventInsert)},
		{EventName: aws.String(EventInsert), Dynamodb: nil},
	} {
		_, err := filteredEvent(rec, nil)
		assert.Error(t, err)
	}
	match, err := utils.CompileFilter("amount > :n", "n```N```10")
	assert.NoError(t, err)
	_, err = filteredEvent(&streams.Record{
		EventName: aws.String("BOGUS"),
		Dynamodb:  &streams.StreamRecord{},
	}, match)
	assert.Error(t, err)
}

func TestIteratorUsesReadSlot(t *testing.T) {
	d := testStreamShard(t)
	d.readSlots = make(chan struct{}, 1)
	d.dynamoStreamSession = &scriptedReader{read: func() *streams.GetRecordsOutput { return nil }}
	it, err := d.iterator(cursor{kind: checkpoint.IteratorTypeAtSequence, sequence: "9"})
	assert.NoError(t, err)
	assert.Equal(t, "renewed", it)
	assert.Len(t, d.readSlots, 0)
}

type expiredThenIterErrReader struct{}

func (expiredThenIterErrReader) GetShardIterator(*streams.GetShardIteratorInput) (*streams.GetShardIteratorOutput, error) {
	return nil, errors.New("renew failed")
}
func (expiredThenIterErrReader) GetRecords(*streams.GetRecordsInput) (*streams.GetRecordsOutput, error) {
	return nil, awserr.New(streams.ErrCodeExpiredIteratorException, "expired", nil)
}

func TestPollErrorPaths(t *testing.T) {
	d := testStreamShard(t)
	d.dynamoStreamSession = errStreamReader{err: errors.New("plain poll error")}
	_, err := d.poll("it", cursor{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "plain poll error")

	d = testStreamShard(t)
	d.dynamoStreamSession = expiredThenIterErrReader{}
	_, err = d.poll("it", cursor{kind: checkpoint.IteratorTypeAtSequence, sequence: "9"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "renew failed")
}

func TestJournalValidationErrors(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	validSpool := func(dir string) conf.Configuration {
		return conf.Configuration{
			Spool:                             true,
			SyncMode:                          utils.SyncModeAll,
			TargetType:                        utils.TargetTypeMongo,
			IncrSyncParallel:                  true,
			IncreaseExecutorUpsert:            true,
			IncreaseExecutorInsertOnDupUpdate: true,
			IncreasePersistDir:                dir,
			TargetAddress:                     "synthetic",
			Id:                                "app",
			SpoolMB:                           1,
		}
	}

	// LockSpool without a journal
	conf.Options = conf.Configuration{Spool: false}
	lock, err := LockSpool()
	assert.NoError(t, err)
	assert.Nil(t, lock)

	// lock rejects a shared checkpoint database
	conf.Options = validSpool(filepath.Join(t.TempDir(), "journal"))
	conf.Options.CheckpointType = checkpoint.CheckpointWriterTypeMongo
	conf.Options.CheckpointDb = conf.Options.Id
	_, err = LockSpool()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "dedicated checkpoint database")

	// lock reports filepath.Abs failures (Go on darwin resolves a deleted cwd)
	if runtime.GOOS != "darwin" {
		conf.Options = validSpool(filepath.Join(t.TempDir(), "journal"))
		conf.Options.CheckpointType = checkpoint.CheckpointWriterTypeFile
		conf.Options.CheckpointDb = "relative-checkpoint"
		orig, err := os.Getwd()
		assert.NoError(t, err)
		gone, err := ioutil.TempDir("", "gone-cwd-")
		assert.NoError(t, err)
		assert.NoError(t, os.Chdir(gone))
		defer os.Chdir(orig)
		assert.NoError(t, os.Remove(gone))
		_, err = LockSpool()
		assert.Error(t, err)
	}

	// CheckSpool without journal and with missing directory
	conf.Options = conf.Configuration{Spool: false}
	assert.NoError(t, CheckSpool(false, nil))
	assert.NoError(t, bindSpool(map[string]*streams.Stream{}, false))
	conf.Options = conf.Configuration{Spool: true, IncreasePersistDir: filepath.Join(t.TempDir(), "missing")}
	assert.Error(t, CheckSpool(false, nil))

	// bindSpool input validation
	conf.Options = conf.Configuration{Spool: true, IncreasePersistDir: t.TempDir()}
	assert.Error(t, bindSpool(map[string]*streams.Stream{"t": nil}, true))
	assert.Error(t, bindSpool(map[string]*streams.Stream{"t": {StreamArn: aws.String("")}}, true))
	assert.Error(t, bindSpool(map[string]*streams.Stream{}, true))
}

func TestDrainJournalErrors(t *testing.T) {
	// corrupt page read error
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("9")}))
	s.notify()
	assert.NoError(t, ioutil.WriteFile(s.pages[0].file, []byte("bad"), 0600))
	d := testStreamShard(t)
	d.log = s
	d.batchChan = make(chan *streams.Record, 1)
	assertCrashContains(t, "failed reading stream journal", func() { d.drain() })

	// pending unpublished page waits for notification
	s2, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s2.add([]*streams.Record{streamRow("9")}))
	d = testStreamShard(t)
	d.log = s2
	d.batchChan = make(chan *streams.Record, 4)
	time.AfterFunc(100*time.Millisecond, s2.finish)
	d.drain()
	var got []string
	for r := range d.batchChan {
		got = append(got, seqOf(r))
	}
	assert.Equal(t, []string{"9"}, got)
}

func TestWaitCapacityWarningBranch(t *testing.T) {
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("5")}))
	s.mu.Lock()
	s.limit = 1
	s.mu.Unlock()
	errCh := make(chan error, 1)
	time.AfterFunc(100*time.Millisecond, func() { errCh <- s.ack(s.high) })
	start := time.Now()
	assert.NoError(t, s.waitCapacity())
	assert.GreaterOrEqual(t, time.Since(start), 5*time.Second)
	assert.NoError(t, <-errCh)
}

func TestOpenSpoolEdgeCases(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertions require a non-root user")
	}
	// default limit
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 0)
	assert.NoError(t, err)
	assert.Equal(t, int64(256)<<20, s.limit)

	// relative directory rejected
	_, err = openSpool("relative-cdc", "", 1)
	assert.Error(t, err)

	// unreadable directory
	unreadable := filepath.Join(t.TempDir(), "unreadable")
	assert.NoError(t, os.MkdirAll(unreadable, 0700))
	assert.NoError(t, os.Chmod(unreadable, 0000))
	defer os.Chmod(unreadable, 0700)
	_, err = openSpool(unreadable, "", 1)
	assert.Error(t, err)

	// pending temp files are ignored
	pendingDir := filepath.Join(t.TempDir(), "cdc")
	assert.NoError(t, os.MkdirAll(pendingDir, 0700))
	assert.NoError(t, ioutil.WriteFile(filepath.Join(pendingDir, ".pending-x"), []byte("x"), 0600))
	s, err = openSpool(pendingDir, "", 1)
	assert.NoError(t, err)
	assert.Len(t, s.pages, 0)

	// file name does not match its last sequence number
	badDir := filepath.Join(t.TempDir(), "cdc")
	assert.NoError(t, os.MkdirAll(badDir, 0700))
	_, err = recovery.Save(filepath.Join(badDir, "123.page"), logPage{Records: []*streams.Record{streamRow("9")}})
	assert.NoError(t, err)
	_, err = openSpool(badDir, "", 1)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "bad CDC page")

	// pages at or before the checkpoint are removed
	oldDir := filepath.Join(t.TempDir(), "cdc")
	assert.NoError(t, os.MkdirAll(oldDir, 0700))
	_, err = recovery.Save(filepath.Join(oldDir, "8.page"), logPage{Records: []*streams.Record{streamRow("8")}})
	assert.NoError(t, err)
	s, err = openSpool(oldDir, "9", 1)
	assert.NoError(t, err)
	assert.Len(t, s.pages, 0)
	assert.Equal(t, "9", s.high)

	// failure removing an old page is reported
	roDir := filepath.Join(t.TempDir(), "cdc")
	assert.NoError(t, os.MkdirAll(roDir, 0700))
	_, err = recovery.Save(filepath.Join(roDir, "8.page"), logPage{Records: []*streams.Record{streamRow("8")}})
	assert.NoError(t, err)
	assert.NoError(t, os.Chmod(roDir, 0500))
	defer os.Chmod(roDir, 0700)
	_, err = openSpool(roDir, "9", 1)
	assert.Error(t, err)
}

func TestSpoolOperationErrors(t *testing.T) {
	// add failure after the directory disappears
	dir := filepath.Join(t.TempDir(), "cdc")
	s, err := openSpool(dir, "", 1)
	assert.NoError(t, err)
	assert.NoError(t, os.RemoveAll(dir))
	assert.Error(t, s.add([]*streams.Record{streamRow("9")}))

	// unpublished pending page is not returned yet
	s, err = openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("9")}))
	rows, done, err := s.next()
	assert.NoError(t, err)
	assert.False(t, done)
	assert.Nil(t, rows)

	// next reports read errors on corrupt pages
	s, err = openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("9")}))
	s.notify()
	assert.NoError(t, ioutil.WriteFile(s.pages[0].file, []byte("bad"), 0600))
	_, _, err = s.next()
	assert.Error(t, err)

	// next reports page content that no longer matches the page name
	s, err = openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("9")}))
	s.notify()
	_, err = recovery.Save(s.pages[0].file, logPage{Records: []*streams.Record{streamRow("10")}})
	assert.NoError(t, err)
	_, _, err = s.next()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "corrupt CDC page")

	// ack reports removal failures
	s, err = openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, s.add([]*streams.Record{streamRow("9")}))
	assert.NoError(t, os.Remove(s.pages[0].file))
	assert.Error(t, s.ack("9"))
}

type fetcherStoreStub struct {
	checkpoint.Writer
	data      map[string]*checkpoint.Checkpoint
	insertErr error
	updateErr error
}

func (s *fetcherStoreStub) ExtractSingleCheckpoint(string) (map[string]*checkpoint.Checkpoint, error) {
	return s.data, nil
}
func (s *fetcherStoreStub) Insert(cp *checkpoint.Checkpoint, _ string) error {
	if s.insertErr != nil {
		return s.insertErr
	}
	s.data[cp.ShardId] = cp
	return nil
}
func (s *fetcherStoreStub) Update(id string, cp *checkpoint.Checkpoint, _ string) error {
	if s.updateErr != nil {
		return s.updateErr
	}
	s.data[id] = cp
	return nil
}

func runFetcherOnce(t *testing.T, w checkpoint.Writer, arn string) (*Fetcher, chan *utils.ShardNode, error) {
	t.Helper()
	GlobalFetcherLock.Lock()
	oldFlag, hadFlag := GlobalFetcherMoreFlag[fsTable]
	GlobalFetcherMoreFlag[fsTable] = 0
	GlobalFetcherLock.Unlock()
	defer func() {
		GlobalFetcherLock.Lock()
		if hadFlag {
			GlobalFetcherMoreFlag[fsTable] = oldFlag
		} else {
			delete(GlobalFetcherMoreFlag, fsTable)
		}
		GlobalFetcherLock.Unlock()
	}()
	stream := &streams.Stream{StreamArn: aws.String(arn), TableName: aws.String(fsTable)}
	ch := make(chan *utils.ShardNode, 10)
	metric := new(utils.ReplicationMetric)
	defer metric.Close()
	fetcher := NewFetcher(fsTable, stream, ch, w, metric)
	assert.NotNil(t, fetcher)
	qos := newTestQos()
	defer qos.Close()
	err := fetcher.runOnce(map[string]uint64{}, map[string]int{}, qos)
	return fetcher, ch, err
}

func TestFetcherRunOnceErrors(t *testing.T) {
	// DescribeStream error
	f, _, cleanup := setupIncrEnv(t)
	f.describeErr = true
	_, _, err := runFetcherOnce(t, checkpoint.NewFileWriter(t.TempDir()), streamARN())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "describe stream")
	cleanup()

	// disabled stream status
	f, _, cleanup = setupIncrEnv(t)
	f.describeStatus = "DISABLED"
	_, _, err = runFetcherOnce(t, checkpoint.NewFileWriter(t.TempDir()), streamARN())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "disabled")
	cleanup()

	// pagination collects shards from every page
	f, _, cleanup = setupIncrEnv(t)
	f.describePages = [][]map[string]interface{}{
		{shardJSON("page-shard-1", fsStart)},
		{shardJSON("page-shard-2", fsNextSeq)},
	}
	pageDir := t.TempDir()
	assert.NoError(t, ioutil.WriteFile(filepath.Join(pageDir, fsTable), []byte{}, 0644))
	w := checkpoint.NewFileWriter(pageDir)
	_, ch, err := runFetcherOnce(t, w, streamARN())
	assert.NoError(t, err)
	assert.Len(t, ch, 2)
	ckpts, err := w.ExtractSingleCheckpoint(fsTable)
	assert.NoError(t, err)
	assert.Contains(t, ckpts, "page-shard-1")
	assert.Contains(t, ckpts, "page-shard-2")
	cleanup()

	// duplicate shard ids fail inventory indexing
	f, _, cleanup = setupIncrEnv(t)
	f.shards[streamARN()] = []map[string]interface{}{
		shardJSON(fsShardID, fsStart),
		shardJSON(fsShardID, fsStart),
	}
	_, _, err = runFetcherOnce(t, checkpoint.NewFileWriter(t.TempDir()), streamARN())
	assert.Error(t, err)
	cleanup()

	// checkpoint extraction failure
	f, _, cleanup = setupIncrEnv(t)
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	_, _, err = runFetcherOnce(t, errCheckpointWriter{}, streamARN())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "extract checkpoint")
	cleanup()

	// checkpoint insert failure
	f, _, cleanup = setupIncrEnv(t)
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	stub := &fetcherStoreStub{data: map[string]*checkpoint.Checkpoint{}, insertErr: errors.New("insert failed")}
	_, _, err = runFetcherOnce(t, stub, streamARN())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "insert failed")
	cleanup()

	// checkpoint update failure for a waiting shard
	f, _, cleanup = setupIncrEnv(t)
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	stub = &fetcherStoreStub{
		data: map[string]*checkpoint.Checkpoint{
			fsShardID: {
				ShardId: fsShardID, StreamArn: streamARN(), Status: checkpoint.StatusWaitFather,
				SequenceNumber: "5", IteratorType: checkpoint.IteratorTypeAtSequence,
			},
		},
		updateErr: errors.New("update failed"),
	}
	_, _, err = runFetcherOnce(t, stub, streamARN())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "update failed")
	cleanup()

	// shards marked no-need-process are skipped
	f, _, cleanup = setupIncrEnv(t)
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	wIgnored := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, wIgnored.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, StreamArn: streamARN(), Status: checkpoint.StatusNoNeedProcess,
		SequenceNumber: fsStart, IteratorType: checkpoint.IteratorTypeAtSequence,
	}, fsTable))
	_, ch, err = runFetcherOnce(t, wIgnored, streamARN())
	assert.NoError(t, err)
	assert.Len(t, ch, 0)
	cleanup()

	// unknown checkpoint status
	f, _, cleanup = setupIncrEnv(t)
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	wUnknown := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, wUnknown.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, StreamArn: streamARN(), Status: "weird",
		SequenceNumber: fsStart, IteratorType: checkpoint.IteratorTypeAtSequence,
	}, fsTable))
	_, _, err = runFetcherOnce(t, wUnknown, streamARN())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unknown checkpoint status")
	cleanup()
}

func TestFetcherRunDiscoveryError(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	f.describeErr = true
	GlobalFetcherLock.Lock()
	oldFlag, hadFlag := GlobalFetcherMoreFlag[fsTable]
	GlobalFetcherMoreFlag[fsTable] = 0
	GlobalFetcherLock.Unlock()
	defer func() {
		GlobalFetcherLock.Lock()
		if hadFlag {
			GlobalFetcherMoreFlag[fsTable] = oldFlag
		} else {
			delete(GlobalFetcherMoreFlag, fsTable)
		}
		GlobalFetcherLock.Unlock()
	}()
	stream := &streams.Stream{StreamArn: aws.String(streamARN()), TableName: aws.String(fsTable)}
	ch := make(chan *utils.ShardNode, 1)
	metric := new(utils.ReplicationMetric)
	defer metric.Close()
	fetcher := NewFetcher(fsTable, stream, ch, checkpoint.NewFileWriter(t.TempDir()), metric)
	assert.NotNil(t, fetcher)
	assertCrashContains(t, "stream discovery", func() { fetcher.Run() })
}
