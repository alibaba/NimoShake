package run

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/filter"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

// runExtraFake builds on runFakeDynamo with stream and checkpoint controls.
type runExtraFake struct {
	mu                 sync.Mutex
	tables             []string
	items              map[string][]map[string]interface{}
	failListTables     bool
	failDescribeTable  bool
	emptyDescribeTable bool
	failListStreams    bool
	latest             map[string]string
	latestLabel        map[string]string
	streamView         string
	streams            []map[string]interface{}
	streamPage2        bool
	describe           map[string]map[string]interface{}
	hookListStreams    func(call int)
	calls              map[string]int
}

func (f *runExtraFake) count(target string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[target]
}

func (f *runExtraFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndex(target, "."); i >= 0 {
		target = target[i+1:]
	}
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[target]++
	callNum := f.calls[target]
	f.mu.Unlock()

	fail := func(code, msg string) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": code, "message": msg})
	}
	ok := func(v interface{}) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_ = json.NewEncoder(w).Encode(v)
	}

	switch target {
	case "ListTables":
		if f.failListTables {
			fail("InternalServerError", "list tables failed")
			return
		}
		f.mu.Lock()
		tables := append([]string{}, f.tables...)
		f.mu.Unlock()
		ok(map[string]interface{}{"TableNames": tables})
	case "DescribeTable":
		name, _ := req["TableName"].(string)
		if f.failDescribeTable {
			fail("InternalServerError", "describe table failed")
			return
		}
		if f.emptyDescribeTable {
			ok(map[string]interface{}{})
			return
		}
		f.mu.Lock()
		known := false
		for _, n := range f.tables {
			if n == name {
				known = true
				break
			}
		}
		arn := f.latest[name]
		label := f.latestLabel[name]
		view := f.streamView
		itemCount := len(f.items[name])
		f.mu.Unlock()
		if !known && arn == "" {
			fail("ResourceNotFoundException", "not found")
			return
		}
		table := map[string]interface{}{
			"TableName":   name,
			"TableStatus": "ACTIVE",
			"ItemCount":   itemCount,
			"KeySchema": []map[string]interface{}{
				{"AttributeName": "id", "KeyType": "HASH"},
			},
			"AttributeDefinitions": []map[string]interface{}{
				{"AttributeName": "id", "AttributeType": "S"},
			},
		}
		if arn != "" {
			table["LatestStreamArn"] = arn
			if label != "" {
				table["LatestStreamLabel"] = label
			}
		}
		if view != "" {
			table["StreamSpecification"] = map[string]interface{}{
				"StreamEnabled":  true,
				"StreamViewType": view,
			}
		}
		ok(map[string]interface{}{"Table": table})
	case "Scan":
		name, _ := req["TableName"].(string)
		f.mu.Lock()
		items := append([]map[string]interface{}{}, f.items[name]...)
		f.mu.Unlock()
		ok(map[string]interface{}{"Items": items, "Count": len(items), "ScannedCount": len(items)})
	case "UpdateTable":
		name, _ := req["TableName"].(string)
		ok(map[string]interface{}{"TableDescription": map[string]interface{}{"TableName": name}})
	case "ListStreams":
		if f.failListStreams {
			fail("InternalServerError", "list streams failed")
			return
		}
		f.mu.Lock()
		hook := f.hookListStreams
		streams := append([]map[string]interface{}{}, f.streams...)
		page2 := f.streamPage2
		f.mu.Unlock()
		if hook != nil {
			hook(callNum)
		}
		start, _ := req["ExclusiveStartStreamArn"].(string)
		if page2 {
			if start == "" {
				ok(map[string]interface{}{
					"Streams":                streams,
					"LastEvaluatedStreamArn": "arn:aws:dynamodb:us-east-1:123456789012:table/tbl1/stream/next",
				})
			} else {
				ok(map[string]interface{}{"Streams": []map[string]interface{}{}})
			}
			return
		}
		ok(map[string]interface{}{"Streams": streams})
	case "DescribeStream":
		arn, _ := req["StreamArn"].(string)
		f.mu.Lock()
		desc, exists := f.describe[arn]
		f.mu.Unlock()
		if !exists {
			fail("ResourceNotFoundException", "stream not found")
			return
		}
		ok(map[string]interface{}{"StreamDescription": desc})
	case "GetShardIterator":
		sid, _ := req["ShardId"].(string)
		ok(map[string]interface{}{"ShardIterator": "it-" + sid})
	case "GetRecords":
		ok(map[string]interface{}{"Records": []map[string]interface{}{}})
	default:
		fail("UnknownOperationException", target)
	}
}

func newRunExtraClients(t *testing.T, f *runExtraFake) (*dynamodb.DynamoDB, *dynamodbstreams.DynamoDBStreams, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Credentials: credentials.NewStaticCredentials("ak", "sk", ""),
		Endpoint:    aws.String(srv.URL),
		DisableSSL:  aws.Bool(true),
	})
	if err != nil {
		srv.Close()
		t.Fatalf("new session: %v", err)
	}
	return dynamodb.New(sess), dynamodbstreams.New(sess), srv.Close
}

func runExtraStream(table, arn, label string) map[string]interface{} {
	return map[string]interface{}{
		"TableName":      table,
		"StreamArn":      arn,
		"StreamLabel":    label,
		"StreamStatus":   "ENABLED",
		"StreamViewType": "NEW_AND_OLD_IMAGES",
	}
}

func runExtraShard(id, start string, end *string) map[string]interface{} {
	seq := map[string]interface{}{"StartingSequenceNumber": start}
	if end != nil {
		seq["EndingSequenceNumber"] = *end
	}
	return map[string]interface{}{"ShardId": id, "SequenceNumberRange": seq}
}

func runExtraStreamDesc(table, arn string, shards []map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{
		"StreamArn":      arn,
		"TableName":      table,
		"StreamStatus":   "ENABLED",
		"StreamViewType": "NEW_AND_OLD_IMAGES",
		"Shards":         shards,
	}
}

func runExtraStreamObj(table, arn, label string) *dynamodbstreams.Stream {
	return &dynamodbstreams.Stream{
		TableName:   aws.String(table),
		StreamArn:   aws.String(arn),
		StreamLabel: aws.String(label),
	}
}

// occupiedPort returns a port already bound on the wildcard address so the
// background HTTP listeners fail deterministically.
func occupiedPort(t *testing.T) int {
	t.Helper()
	for i := 0; i < 20; i++ {
		p := freePort(t)
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", p))
		if err == nil {
			t.Cleanup(func() { _ = l.Close() })
			return p
		}
	}
	t.Fatal("cannot occupy a wildcard port")
	return 0
}

func capturePanic(fn func()) (msg string, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			if s, ok := r.(string); ok {
				msg = s
			} else {
				msg = fmt.Sprint(r)
			}
		}
	}()
	fn()
	return
}

func expectPanicContains(t *testing.T, fn func(), want string) string {
	t.Helper()
	msg, panicked := capturePanic(fn)
	if !panicked {
		t.Fatalf("expected panic containing %q, got none", want)
	}
	if !strings.Contains(msg, want) {
		t.Fatalf("panic %q does not contain %q", msg, want)
	}
	return msg
}

func saveHttpApis(t *testing.T) {
	t.Helper()
	oldFull, oldIncr := utils.FullSyncHttpApi, utils.IncrSyncHttpApi
	t.Cleanup(func() {
		utils.FullSyncHttpApi, utils.IncrSyncHttpApi = oldFull, oldIncr
	})
}

func runExtraBaseConf(t *testing.T, srvURL, id, ckptDir string) conf.Configuration {
	t.Helper()
	saveHttpApis(t)
	return conf.Configuration{
		Id:                      id,
		LogLevel:                "info",
		SyncMode:                utils.SyncModeAll,
		SourceAccessKeyID:       "ak",
		SourceSecretAccessKey:   "sk",
		SourceRegion:            "us-east-1",
		SourceEndpointUrl:       srvURL,
		SourceSessionMaxRetries: 1,
		SourceSessionTimeout:    5000,
		QpsFull:                 1000,
		QpsFullBatchNum:         100,
		QpsIncr:                 1000,
		QpsIncrBatchNum:         100,
		TargetType:              utils.TargetTypeAliyunDynamoProxy,
		TargetAddress:           srvURL,
		ConvertType:             utils.ConvertMTypeChange,
		FullConcurrency:         1,
		FullReadConcurrency:     1,
		FullDocumentConcurrency: 1,
		FullDocumentWriteBatch:  10,
		FullDocumentParser:      1,
		FullEnableIndexPrimary:  true,
		FullEnableIndexUser:     true,
		IncreaseConcurrency:     1,
		CheckpointType:          checkpoint.CheckpointWriterTypeFile,
		CheckpointDb:            ckptDir,
		FullSyncHTTPListenPort:  freePort(t),
		IncrSyncHTTPListenPort:  freePort(t),
		SystemProfile:           0,
	}
}

func runExtraSeedIncrStore(t *testing.T, ckptDir, table, arn, seq string) checkpoint.Writer {
	t.Helper()
	w := checkpoint.NewWriter(checkpoint.CheckpointWriterTypeFile, "", ckptDir)
	if w == nil {
		t.Fatal("nil checkpoint writer")
	}
	if err := w.UpdateStatus(checkpoint.CheckpointStatusValueIncrSync); err != nil {
		t.Fatalf("update checkpoint status: %v", err)
	}
	if err := w.Insert(&checkpoint.Checkpoint{
		StreamArn:      arn,
		ShardId:        "shard1",
		SequenceNumber: seq,
		Status:         checkpoint.StatusInProcessing,
		IteratorType:   checkpoint.IteratorTypeAtSequence,
	}, table); err != nil {
		t.Fatalf("insert checkpoint: %v", err)
	}
	return w
}

func runExtraRegisterScope(t *testing.T, w checkpoint.Writer, table, arn, label string, target interface{}) {
	t.Helper()
	streams := map[string]*dynamodbstreams.Stream{
		table: runExtraStreamObj(table, arn, label),
	}
	if err := checkpoint.CheckScope(w, []string{table}, streams, target, true); err != nil {
		t.Fatalf("register scope: %v", err)
	}
}

func runExtraMongoURL() string {
	if v := os.Getenv("NIMO_TEST_URL"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27119"
}

func TestRunExtraValidateStreamFilterErrors(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	filter.Init("", "")
	conf.Options = conf.Configuration{
		SyncMode:                  utils.SyncModeAll,
		FullFilterExpression:      "amount > :n",
		FullFilterAttributeValues: "n```N```10",
	}

	t.Run("list tables error", func(t *testing.T) {
		f := &runExtraFake{tables: []string{"sample"}, failListTables: true}
		db, _, closeFn := newRunExtraClients(t, f)
		defer closeFn()
		if err := validateStreamFilter(db); err == nil {
			t.Fatal("expected list tables error")
		}
	})
	t.Run("describe table error", func(t *testing.T) {
		f := &runExtraFake{tables: []string{"sample"}, failDescribeTable: true}
		db, _, closeFn := newRunExtraClients(t, f)
		defer closeFn()
		if err := validateStreamFilter(db); err == nil {
			t.Fatal("expected describe table error")
		}
	})
	t.Run("missing table description", func(t *testing.T) {
		f := &runExtraFake{tables: []string{"sample"}, emptyDescribeTable: true}
		db, _, closeFn := newRunExtraClients(t, f)
		defer closeFn()
		err := validateStreamFilter(db)
		if err == nil || !strings.Contains(err.Error(), "missing table description") {
			t.Fatalf("expected missing table description error, got %v", err)
		}
	})
}

func TestRunExtraStartLockSpoolError(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	base := runExtraBaseConf(t, "", "lock-spool-err", filepath.Join(t.TempDir(), "ckpt"))
	base.Spool = true
	// Invalid spool configuration: incremental sync is not parallel.
	base.SyncMode = utils.SyncModeFull
	conf.Options = base

	expectPanicContains(t, Start, "stream journal unavailable")
}

func TestRunExtraStartLockSpoolResumeError(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	baseDir := t.TempDir()
	ckptDir := filepath.Join(baseDir, "ckpt")
	persistDir := filepath.Join(baseDir, "persist")
	if err := os.MkdirAll(persistDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(persistDir, 0700); err != nil {
		t.Fatal(err)
	}
	c := runExtraBaseConf(t, "", "lock-spool-resume", ckptDir)
	c.Spool = true
	c.SpoolMB = 1
	c.IncrSyncParallel = true
	c.TargetType = utils.TargetTypeMongo
	c.TargetAddress = "mongodb://127.0.0.1:1"
	c.IncreaseExecutorUpsert = true
	c.IncreaseExecutorInsertOnDupUpdate = true
	c.IncreasePersistDir = persistDir
	c.FullResume = true
	c.FullResumeDir = ""
	conf.Options = c

	expectPanicContains(t, Start, "resumable copy failed")

	lock, err := recovery.Lock(persistDir)
	if err != nil {
		t.Fatalf("spool lock still held after panic: %v", err)
	}
	_ = lock.Close()
}

func TestRunExtraStartInitSessionFailure(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	oldARN, hadARN := os.LookupEnv("AWS_S3_USE_ARN_REGION")
	if err := os.Setenv("AWS_S3_USE_ARN_REGION", "not-a-bool"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if hadARN {
			_ = os.Setenv("AWS_S3_USE_ARN_REGION", oldARN)
		} else {
			_ = os.Unsetenv("AWS_S3_USE_ARN_REGION")
		}
	}()
	conf.Options = runExtraBaseConf(t, "", "init-session-err", filepath.Join(t.TempDir(), "ckpt"))

	expectPanicContains(t, Start, "init global session failed")
}

func TestRunExtraStartWriterUnavailable(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	c := runExtraBaseConf(t, "", "writer-unavailable", filepath.Join(t.TempDir(), "ckpt"))
	c.TargetType = utils.TargetTypeMongo
	c.TargetAddress = "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200"
	conf.Options = c

	expectPanicContains(t, Start, "connect target type")
}

func TestRunExtraStartDynamoSetupErrors(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()

	t.Run("list source tables failed", func(t *testing.T) {
		defer func() {
			conf.Options = old
			filter.Init("", "")
		}()
		f := &runExtraFake{failListTables: true}
		srv := httptest.NewServer(http.HandlerFunc(f.serve))
		defer srv.Close()
		conf.Options = runExtraBaseConf(t, srv.URL, "dynamo-list-err", filepath.Join(t.TempDir(), "ckpt"))
		expectPanicContains(t, Start, "list source tables failed")
	})
	t.Run("invalid migration scope", func(t *testing.T) {
		defer func() {
			conf.Options = old
			filter.Init("", "")
		}()
		f := &runExtraFake{tables: []string{"tbl1"}}
		srv := httptest.NewServer(http.HandlerFunc(f.serve))
		defer srv.Close()
		c := runExtraBaseConf(t, srv.URL, "dynamo-pin-err", filepath.Join(t.TempDir(), "ckpt"))
		c.FilterCollectionWhite = "missing"
		conf.Options = c
		expectPanicContains(t, Start, "invalid migration scope")
	})
	t.Run("reserved checkpoint table name", func(t *testing.T) {
		defer func() {
			conf.Options = old
			filter.Init("", "")
		}()
		f := &runExtraFake{tables: []string{".nimo-scope"}}
		srv := httptest.NewServer(http.HandlerFunc(f.serve))
		defer srv.Close()
		conf.Options = runExtraBaseConf(t, srv.URL, "dynamo-name-err", filepath.Join(t.TempDir(), "ckpt"))
		expectPanicContains(t, Start, "reserved checkpoint name")
	})
	t.Run("filtered stream view rejected", func(t *testing.T) {
		defer func() {
			conf.Options = old
			filter.Init("", "")
		}()
		f := &runExtraFake{tables: []string{"tbl"}, streamView: dynamodb.StreamViewTypeNewImage}
		srv := httptest.NewServer(http.HandlerFunc(f.serve))
		defer srv.Close()
		c := runExtraBaseConf(t, srv.URL, "dynamo-filter-err", filepath.Join(t.TempDir(), "ckpt"))
		c.FullFilterExpression = "amount > :n"
		c.FullFilterAttributeValues = "n```N```10"
		conf.Options = c
		expectPanicContains(t, Start, "NEW_AND_OLD_IMAGES")
	})
}

func TestRunExtraStartCheckCkptError(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	f := &runExtraFake{tables: []string{"tbl"}, failDescribeTable: true}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	conf.Options = runExtraBaseConf(t, srv.URL, "ckpt-error", ckptDir)
	runExtraSeedIncrStore(t, ckptDir, "tbl", "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/stream/1", "700")

	expectPanicContains(t, Start, "check checkpoint failed")
}

func TestRunExtraStartRequireFreshStoreError(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	f := &runExtraFake{tables: []string{"tbl"}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	conf.Options = runExtraBaseConf(t, srv.URL, "fresh-store-error", ckptDir)
	w := checkpoint.NewWriter(checkpoint.CheckpointWriterTypeFile, "", ckptDir)
	if w == nil {
		t.Fatal("nil checkpoint writer")
	}
	if err := w.UpdateStatus(checkpoint.CheckpointStatusValueFullSync); err != nil {
		t.Fatalf("update status: %v", err)
	}

	expectPanicContains(t, Start, "cannot start a new full copy")
}

func TestRunExtraStartCheckScopeMissing(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/stream/1"
	f := &runExtraFake{
		tables:      []string{"tbl"},
		latest:      map[string]string{"tbl": arn},
		latestLabel: map[string]string{"tbl": "label1"},
		describe: map[string]map[string]interface{}{
			arn: runExtraStreamDesc("tbl", arn, []map[string]interface{}{
				runExtraShard("shard1", "500", nil),
			}),
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	conf.Options = runExtraBaseConf(t, srv.URL, "scope-missing", ckptDir)
	runExtraSeedIncrStore(t, ckptDir, "tbl", arn, "700")

	expectPanicContains(t, Start, "cannot reuse checkpoint")
}

func TestRunExtraStartSyncSchemaOnlyResume(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/stream/1"
	f := &runExtraFake{
		tables:      []string{"tbl"},
		latest:      map[string]string{"tbl": arn},
		latestLabel: map[string]string{"tbl": "label1"},
		describe: map[string]map[string]interface{}{
			arn: runExtraStreamDesc("tbl", arn, []map[string]interface{}{
				runExtraShard("shard1", "500", nil),
			}),
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	c := runExtraBaseConf(t, srv.URL, "schema-only-resume", ckptDir)
	conf.Options = c
	w := runExtraSeedIncrStore(t, ckptDir, "tbl", arn, "700")
	runExtraRegisterScope(t, w, "tbl", arn, "label1", nil)
	c.SyncSchemaOnly = true
	conf.Options = c

	Start()

	if got := f.count("Scan"); got != 0 {
		t.Fatalf("expected no scan in schema-only mode, got %d", got)
	}
	status, err := checkpoint.NewWriter(checkpoint.CheckpointWriterTypeFile, "", ckptDir).FindStatus()
	if err != nil {
		t.Fatalf("find status: %v", err)
	}
	if status != checkpoint.CheckpointStatusValueIncrSync {
		t.Fatalf("expected status %q, got %q", checkpoint.CheckpointStatusValueIncrSync, status)
	}
}

func TestRunExtraStartSpoolCheckError(t *testing.T) {
	mongoURL := runExtraMongoURL()
	conn, err := utils.NewMongoCommunityConn(mongoURL, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := fmt.Sprintf("test_run_extra_spool_%d", time.Now().UnixNano())
	defer func() {
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
	}()
	if err := conn.Client.Database(db).CreateCollection(context.Background(), "tbl"); err != nil {
		t.Fatalf("create collection: %v", err)
	}

	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	baseDir := t.TempDir()
	ckptDir := filepath.Join(baseDir, "ckpt")
	persistDir := filepath.Join(baseDir, "persist")
	if err := os.MkdirAll(persistDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(persistDir, 0700); err != nil {
		t.Fatal(err)
	}
	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/stream/1"
	f := &runExtraFake{
		tables:      []string{"tbl"},
		latest:      map[string]string{"tbl": arn},
		latestLabel: map[string]string{"tbl": "label1"},
		describe: map[string]map[string]interface{}{
			arn: runExtraStreamDesc("tbl", arn, []map[string]interface{}{
				runExtraShard("shard1", "500", nil),
			}),
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	c := runExtraBaseConf(t, srv.URL, db, ckptDir)
	c.TargetType = utils.TargetTypeMongo
	c.TargetAddress = mongoURL
	c.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	c.Spool = true
	c.SpoolMB = 1
	c.IncrSyncParallel = true
	c.IncreaseExecutorUpsert = true
	c.IncreaseExecutorInsertOnDupUpdate = true
	c.IncreasePersistDir = persistDir
	conf.Options = c
	w := runExtraSeedIncrStore(t, ckptDir, "tbl", arn, "700")
	runExtraRegisterScope(t, w, "tbl", arn, "label1", conn.Client)

	expectPanicContains(t, Start, "stream journal recovery failed")

	lock, err := recovery.Lock(persistDir)
	if err != nil {
		t.Fatalf("spool lock still held after panic: %v", err)
	}
	_ = lock.Close()
}

func TestRunExtraStartCheckEmptyTargetError(t *testing.T) {
	mongoURL := runExtraMongoURL()
	conn, err := utils.NewMongoCommunityConn(mongoURL, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := fmt.Sprintf("test_run_extra_empty_%d", time.Now().UnixNano())
	defer func() {
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
	}()
	if err := conn.Client.Database(db).CreateCollection(context.Background(), "tbl"); err != nil {
		t.Fatalf("create collection: %v", err)
	}

	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	f := &runExtraFake{tables: []string{"tbl"}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	c := runExtraBaseConf(t, srv.URL, db, filepath.Join(t.TempDir(), "ckpt"))
	c.TargetType = utils.TargetTypeMongo
	c.TargetAddress = mongoURL
	c.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	c.FullSyncHTTPListenPort = occupiedPort(t)
	conf.Options = c

	expectPanicContains(t, Start, "check target before preparing streams")
	time.Sleep(200 * time.Millisecond)
}

func TestRunExtraStartPrepareCkptError(t *testing.T) {
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	f := &runExtraFake{tables: []string{"tbl"}, failListStreams: true}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	c := runExtraBaseConf(t, srv.URL, "prepare-ckpt-error", filepath.Join(t.TempDir(), "ckpt"))
	c.FullSyncHTTPListenPort = occupiedPort(t)
	conf.Options = c

	expectPanicContains(t, Start, "prepare checkpoint failed")
	time.Sleep(200 * time.Millisecond)
}

func TestRunExtraStartUpdateStatusFullSyncFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertion requires a non-root user")
	}
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/tbl1/stream/1"
	end := "200"
	f := &runExtraFake{
		tables:      []string{"tbl1"},
		streams:     []map[string]interface{}{runExtraStream("tbl1", arn, "label1")},
		streamPage2: true,
		describe: map[string]map[string]interface{}{
			arn: runExtraStreamDesc("tbl1", arn, []map[string]interface{}{
				runExtraShard("shard1", "100", &end),
			}),
		},
		hookListStreams: func(call int) {
			if call == 4 {
				_ = os.Chmod(ckptDir, 0555)
			}
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	defer func() { _ = os.Chmod(ckptDir, 0700) }()
	c := runExtraBaseConf(t, srv.URL, "update-full-err", ckptDir)
	c.FullSyncHTTPListenPort = occupiedPort(t)
	conf.Options = c

	expectPanicContains(t, Start, "set checkpoint to [full_sync] failed")
	time.Sleep(200 * time.Millisecond)
	if got := f.count("ListStreams"); got < 4 {
		t.Fatalf("expected at least 4 ListStreams calls to trigger chmod, got %d", got)
	}
}

func TestRunExtraStartUpdateStatusIncrFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertion requires a non-root user")
	}
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	ckptDir := filepath.Join(t.TempDir(), "ckpt")
	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/stream/1"
	f := &runExtraFake{
		tables:      []string{"tbl"},
		latest:      map[string]string{"tbl": arn},
		latestLabel: map[string]string{"tbl": "label1"},
		describe: map[string]map[string]interface{}{
			arn: runExtraStreamDesc("tbl", arn, []map[string]interface{}{
				runExtraShard("shard1", "500", nil),
			}),
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	c := runExtraBaseConf(t, srv.URL, "update-incr-err", ckptDir)
	conf.Options = c
	w := runExtraSeedIncrStore(t, ckptDir, "tbl", arn, "700")
	runExtraRegisterScope(t, w, "tbl", arn, "label1", nil)
	if err := os.Chmod(ckptDir, 0555); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(ckptDir, 0700) }()

	expectPanicContains(t, Start, "set checkpoint to [incr_sync] failed")
}

func TestRunExtraIncrStartListenAndBindFailure(t *testing.T) {
	saveHttpApis(t)
	old := conf.Options
	defer func() {
		conf.Options = old
		filter.Init("", "")
	}()
	conf.Options = conf.Configuration{
		IncrSyncHTTPListenPort: occupiedPort(t),
		Spool:                  true,
	}
	utils.IncrSyncInitHttpApi(conf.Options.IncrSyncHTTPListenPort)
	streams := map[string]*dynamodbstreams.Stream{"tbl": {}}

	expectPanicContains(t, func() { incrStart(streams, nil) }, "bind stream journal")
	time.Sleep(200 * time.Millisecond)
}
