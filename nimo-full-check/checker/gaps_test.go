package checker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	checkUtils "nimo-full-check/common"
	conf "nimo-full-check/configure"
	shakeUtils "nimo-shake/common"
	shakeFilter "nimo-shake/filter"
	"nimo-shake/protocol"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func mustCrash(t *testing.T, name string, fn func()) {
	t.Helper()
	crashed := false
	var nonString interface{}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(string); !ok {
					nonString = r
					return
				}
				crashed = true
			}
		}()
		fn()
	}()
	if nonString != nil {
		t.Fatalf("%s: expected string crash message panic, got %T: %v", name, nonString, nonString)
	}
	if !crashed {
		t.Fatalf("%s: expected LOG.Crashf panic", name)
	}
}

// disconnectedMongoConn returns a client that fails operations immediately.
func disconnectedMongoConn(t *testing.T) *shakeUtils.MongoCommunityConn {
	t.Helper()
	client, err := mongo.NewClient(options.Client().ApplyURI("mongodb://127.0.0.1:1"))
	if err != nil {
		t.Fatalf("new mongo client: %v", err)
	}
	ctx := context.Background()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect mongo client: %v", err)
	}
	if err := client.Disconnect(ctx); err != nil {
		t.Fatalf("disconnect mongo client: %v", err)
	}
	return &shakeUtils.MongoCommunityConn{Client: client}
}

func waitForPath(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("path %s did not appear", path)
}

func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("executor did not finish")
	}
}

func TestConvertToMapInterfaceSlice(t *testing.T) {
	in := []interface{}{
		1,
		map[string]interface{}{"a": primitive.A{2}},
		primitive.Binary{Data: []byte{7}},
	}
	out, ok := convertToMap(in).([]interface{})
	assert.True(t, ok)
	assert.Equal(t, []interface{}{
		1,
		map[string]interface{}{"a": []interface{}{2}},
		[]byte{7},
	}, out)
}

func TestEqualValueMismatchedContainers(t *testing.T) {
	assert.False(t, equalValue([]interface{}{1, 2}, []interface{}{1}))
	assert.False(t, equalValue([]interface{}{1}, "not-a-slice"))
	assert.False(t, equalValue(protocol.Set{1}, []interface{}{}))
	assert.False(t, equalValue(protocol.Set{1}, "not-a-slice"))
	assert.True(t, equalValue(float32(1.5), float64(1.5)))
}

func TestKeyAttributeFloat(t *testing.T) {
	attr, err := keyAttribute(float64(1.5))
	assert.NoError(t, err)
	assert.Equal(t, "1.5", aws.StringValue(attr.N))

	attr, err = keyAttribute(float64(2))
	assert.NoError(t, err)
	assert.Equal(t, "2", aws.StringValue(attr.N))
}

func TestRunCrashesWhenOutlineFails(t *testing.T) {
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	dc := NewDocumentChecker(0, "missing-table", client, conn)
	mustCrash(t, "checkOutline", func() { dc.Run() })
}

func TestCheckOutlineRejectsUnknownKeyType(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	tbl := newTable("tbl1", nil)
	tbl.desc["KeySchema"] = []map[string]interface{}{
		{"AttributeName": "id", "KeyType": "BAD"},
	}
	f.tables["tbl1"] = tbl
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").
		InsertOne(context.Background(), bson.M{"id": "1"})
	assert.NoError(t, err)

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	err = dc.checkOutline()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "parse primary and sort key failed")
	}
}

func TestCheckOutlineMongoCountError(t *testing.T) {
	f, client, _, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", nil)
	dc := NewDocumentChecker(0, "tbl1", client, disconnectedMongoConn(t))
	err := dc.checkOutline()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "get mongo count failed")
	}
}

func TestFetcherDynamoDBWithFilterExpression(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{
		item("1", "alice", "30"),
	})
	conf.Opts.FilterExpression = "age > :min"
	conf.Opts.FilterValues = "min```N```10"

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.fetcherChan = make(chan *dynamodb.ScanOutput, 4)
	dc.fetcherDynamoDB()

	out, ok := <-dc.fetcherChan
	if assert.True(t, ok) {
		assert.Len(t, out.Items, 1)
	}
	_, ok = <-dc.fetcherChan
	assert.False(t, ok)
}

func TestFetcherDynamoDBScanErrorCrashes(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	tbl := newTable("tbl1", nil)
	tbl.scanErr = true
	f.tables["tbl1"] = tbl

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.fetcherChan = make(chan *dynamodb.ScanOutput, 1)
	mustCrash(t, "scan", func() { dc.fetcherDynamoDB() })
}

func TestFetcherDynamoDBIncompletePageCrashes(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	tbl := newTable("tbl1", nil)
	tbl.scanRaw = map[string]interface{}{
		"Items":        []map[string]interface{}{item("1", "alice", "30")},
		"Count":        0,
		"ScannedCount": 0,
	}
	f.tables["tbl1"] = tbl

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.fetcherChan = make(chan *dynamodb.ScanOutput, 1)
	mustCrash(t, "incomplete page", func() { dc.fetcherDynamoDB() })
}

func TestParserDynamoDBConversionErrorCrashes(t *testing.T) {
	dc := &DocumentChecker{
		converter: &protocol.MTypeConverter{},
		ns:        shakeUtils.NS{Database: "db", Collection: "tbl"},
	}
	dc.fetcherChan = make(chan *dynamodb.ScanOutput, 1)
	dc.fetcherChan <- &dynamodb.ScanOutput{Items: []map[string]*dynamodb.AttributeValue{
		{"id": {S: aws.String("1")}, "bad": {}},
	}}
	close(dc.fetcherChan)

	mustCrash(t, "convert", func() { dc.parserDynamoDB() })
}

func TestParserDynamoDBSamplerSkip(t *testing.T) {
	dc := &DocumentChecker{
		converter: &protocol.MTypeConverter{},
		ns:        shakeUtils.NS{Database: "db", Collection: "tbl"},
		// seed 1, first draw Int63n(3) == 2, so Hit() is false for 1/3.
		sampler: NewSample(1, 3),
	}
	dc.fetcherChan = make(chan *dynamodb.ScanOutput, 1)
	dc.parserChan = make(chan protocol.RawData, 4)
	dc.fetcherChan <- &dynamodb.ScanOutput{Items: []map[string]*dynamodb.AttributeValue{
		{"id": {S: aws.String("1")}},
	}}
	close(dc.fetcherChan)

	dc.parserDynamoDB()
	_, ok := <-dc.parserChan
	assert.False(t, ok)
}

func TestExecutorMongoCreateDiffFileCrashes(t *testing.T) {
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "missing-dir")
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	mustCrash(t, "create diff file", func() { dc.executorMongo() })
}

func TestExecutorMongoKeyErrorRecordsComparison(t *testing.T) {
	_, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.primaryKeyWithType = KeyUnion{name: "id", tp: "S"}
	dc.parserChan = make(chan protocol.RawData, 1)
	dc.parserChan <- protocol.RawData{Data: map[string]interface{}{"other": "x"}}
	close(dc.parserChan)

	dc.executorMongo()
	data, err := os.ReadFile(filepath.Join(diffDir, "tbl1"))
	assert.NoError(t, err)
	assert.Contains(t, string(data), "missing converted key")
}

func TestExecutorMongoStatFailureAfterUnlink(t *testing.T) {
	_, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.parserChan = make(chan protocol.RawData)
	done := make(chan struct{})
	go func() {
		defer close(done)
		dc.executorMongo()
	}()

	diffFile := filepath.Join(diffDir, "tbl1")
	waitForPath(t, diffFile)
	assert.NoError(t, os.Remove(diffFile))
	close(dc.parserChan)
	waitDone(t, done)
}

func TestExecutorMongoRemoveFailureWarns(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can unlink from a read-only directory")
	}
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	dir := t.TempDir()
	conf.Opts.DiffOutputFile = dir
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.parserChan = make(chan protocol.RawData)
	done := make(chan struct{})
	go func() {
		defer close(done)
		dc.executorMongo()
	}()

	diffFile := filepath.Join(dir, "tbl1")
	waitForPath(t, diffFile)
	assert.NoError(t, os.Chmod(dir, 0555))
	defer os.Chmod(dir, 0755)
	close(dc.parserChan)
	waitDone(t, done)
	assert.NoError(t, os.Chmod(dir, 0755))
	_, err := os.Stat(diffFile)
	assert.NoError(t, err, "empty diff file should stay when remove fails")
}

func TestFetcherMongoFindErrorCrashes(t *testing.T) {
	dc := &DocumentChecker{
		mongoClient:      disconnectedMongoConn(t),
		ns:               shakeUtils.NS{Database: "db", Collection: "tbl"},
		fetcherMongoChan: make(chan map[string]interface{}, 1),
	}
	mustCrash(t, "find", func() { dc.fetcherMongo() })
}

func TestParserMongoSamplerSkip(t *testing.T) {
	dc := &DocumentChecker{
		ns:               shakeUtils.NS{Database: "db", Collection: "tbl"},
		sampler:          NewSample(1, 3),
		fetcherMongoChan: make(chan map[string]interface{}, 1),
		parserChan:       make(chan protocol.RawData, 1),
	}
	dc.fetcherMongoChan <- map[string]interface{}{"id": "1"}
	close(dc.fetcherMongoChan)

	dc.parserMongo()
	_, ok := <-dc.parserChan
	assert.False(t, ok)
}

func TestExecutorDynamoDBInvalidFilterCrashes(t *testing.T) {
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	conf.Opts.FilterExpression = "age >"
	conf.Opts.FilterValues = ""
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	mustCrash(t, "invalid filter", func() { dc.executorDynamoDB() })
}

func TestExecutorDynamoDBCreateDiffFileCrashes(t *testing.T) {
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "missing-dir")
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	mustCrash(t, "create diff file", func() { dc.executorDynamoDB() })
}

func TestExecutorDynamoDBKeyErrorRecordsComparison(t *testing.T) {
	_, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()

	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.primaryKeyWithType = KeyUnion{name: "id", tp: "S"}
	dc.parserChan = make(chan protocol.RawData, 1)
	dc.parserChan <- protocol.RawData{Data: map[string]interface{}{"other": "x"}}
	close(dc.parserChan)

	dc.executorDynamoDB()
	data, err := os.ReadFile(filepath.Join(diffDir, "tbl1"))
	assert.NoError(t, err)
	assert.Contains(t, string(data), "missing document key")
}

func TestExecutorDynamoDBStatFailureAfterUnlink(t *testing.T) {
	_, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()

	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.parserChan = make(chan protocol.RawData)
	done := make(chan struct{})
	go func() {
		defer close(done)
		dc.executorDynamoDB()
	}()

	diffFile := filepath.Join(diffDir, "tbl1")
	waitForPath(t, diffFile)
	assert.NoError(t, os.Remove(diffFile))
	close(dc.parserChan)
	waitDone(t, done)
}

func TestExecutorDynamoDBRemoveFailureWarns(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can unlink from a read-only directory")
	}
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	dir := t.TempDir()
	conf.Opts.DiffOutputFile = dir
	dc := NewDocumentChecker(0, "tbl1", client, conn)
	dc.parserChan = make(chan protocol.RawData)
	done := make(chan struct{})
	go func() {
		defer close(done)
		dc.executorDynamoDB()
	}()

	diffFile := filepath.Join(dir, "tbl1")
	waitForPath(t, diffFile)
	assert.NoError(t, os.Chmod(dir, 0555))
	defer os.Chmod(dir, 0755)
	close(dc.parserChan)
	waitDone(t, done)
	assert.NoError(t, os.Chmod(dir, 0755))
	_, err := os.Stat(diffFile)
	assert.NoError(t, err, "empty diff file should stay when remove fails")
}

func TestSourceDocumentConversionError(t *testing.T) {
	dc := &DocumentChecker{converter: &protocol.MTypeConverter{}}
	_, err := dc.sourceDocument(map[string]*dynamodb.AttributeValue{
		"id":  {S: aws.String("1")},
		"bad": {},
	}, nil)
	assert.Error(t, err)
}

func TestMongoKeyMissingConvertedKey(t *testing.T) {
	dc := &DocumentChecker{primaryKeyWithType: KeyUnion{name: "id", tp: "S"}}
	_, err := dc.mongoKey(map[string]interface{}{"other": "x"})
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "missing converted key")
	}
}

func TestRecordComparisonWriteErrorCrashes(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "diff")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	assert.NoError(t, f.Close())

	mustCrash(t, "write diff", func() {
		recordComparison(f, map[string]interface{}{"a": 1}, nil, false, nil)
	})
}

func TestCheckerRunMongoModeDynamoListError(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").
		InsertOne(context.Background(), bson.M{"id": "1"})
	assert.NoError(t, err)
	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{item("1", "alice", "30")})
	f.listErr = true
	conf.Opts.CheckMode = checkUtils.CheckModeMongoDB

	err = NewChecker(client, conn).Run()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "check table exist in dynamodb failed")
	}
}

func TestCheckerRunSelectTablesError(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", nil)
	shakeFilter.Init("tbl1", "tbl1")
	defer shakeFilter.Init("", "")
	conf.Opts.CheckMode = checkUtils.CheckModeDynamoDB

	err := NewChecker(client, conn).Run()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "cannot use both")
	}
}

func TestCheckerRunTableMissingInMongo(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", nil)
	conf.Opts.CheckMode = checkUtils.CheckModeDynamoDB

	err := NewChecker(client, conn).Run()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "check table exist in mongodb failed")
	}
}

func TestCheckerRunClampsParallelToTableCount(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{item("1", "alice", "30")})
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").
		InsertOne(context.Background(), bson.M{"id": "1", "name": "alice", "age": 30})
	assert.NoError(t, err)
	conf.Opts.CheckMode = checkUtils.CheckModeDynamoDB
	conf.Opts.Parallel = 5

	assert.NoError(t, NewChecker(client, conn).Run())
}

func TestCheckerMongoListErrors(t *testing.T) {
	c := NewChecker(nil, disconnectedMongoConn(t))
	_, err := c.fetchMongoTableList()
	assert.Error(t, err)
	err = c.checkTableExistInMongoDB([]string{"tbl1"})
	assert.Error(t, err)
}

func TestCheckTableExistInDynamoDBListError(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.listErr = true
	err := NewChecker(client, conn).checkTableExistInDynamoDB([]string{"tbl1"})
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "fetch dynamodb table list error")
	}
}
