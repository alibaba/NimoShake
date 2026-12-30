package utils

import (
	"encoding/json"
	"errors"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
	"github.com/vinllen/mgo"
	"nimo-shake/pkg/log"
)

func testEndpoint(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func TestCallbackRetry(t *testing.T) {
	calls := 0
	ok := CallbackRetry(3, 1, func() bool {
		calls++
		return calls < 2
	})
	assert.True(t, ok)
	assert.Equal(t, 2, calls)

	calls = 0
	ok = CallbackRetry(2, 1, func() bool {
		calls++
		return true
	})
	assert.False(t, ok)
	assert.Equal(t, 2, calls)
}

func TestWritePid(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "test.pid")
	assert.NoError(t, WritePid(p))
	_ = os.Remove(p)

	assert.NoError(t, WritePidById("nimo", dir))
	assert.NoError(t, WritePidById("nimo2", filepath.Join(dir, "nope")))
	// using a regular file as the parent directory must fail
	badDir := filepath.Join(dir, "afile")
	assert.NoError(t, ioutil.WriteFile(badDir, []byte("x"), 0644))
	assert.Error(t, WritePidById("nimo3", badDir))
}

func TestBlockMongoUrlPassword(t *testing.T) {
	assert.Equal(t, "mongodb://127.0.0.1:27017", BlockMongoUrlPassword("mongodb://127.0.0.1:27017", "***"))
	assert.Equal(t, "mongodb://u:***@127.0.0.1:27017", BlockMongoUrlPassword("mongodb://u:pass@127.0.0.1:27017", "***"))
	assert.Equal(t, "u:***@127.0.0.1:27017", BlockMongoUrlPassword("u:pass@127.0.0.1:27017", "***"))
	assert.Equal(t, "mongodb://", BlockMongoUrlPassword("mongodb://", "***"))
	assert.Equal(t, "mongodb://u@host", BlockMongoUrlPassword("mongodb://u@host", "***"))
	assert.Equal(t, "mongodb://", BlockMongoUrlPassword("mongodb://", "***"))
	assert.Equal(t, "u:pass", BlockMongoUrlPassword("u:pass", "***"))
}

func TestInitialLogger(t *testing.T) {
	old, _ := os.Getwd()
	tmp := t.TempDir()
	assert.NoError(t, os.Chdir(tmp))
	defer os.Chdir(old)
	assert.True(t, InitialLogger("x.log", "info", true))
	log.Infof("hello %s", "world")
	assert.NoError(t, log.Sync())
	_, err := os.Stat(filepath.Join(tmp, "logs", "x.log"))
	assert.NoError(t, err)
	// console-only re-initialisation must also succeed
	assert.True(t, InitialLogger("", "info", false))
	// zap's os.Stdout.Sync returns a benign "bad file descriptor" on pipes,
	// so Close on a console logger is not asserted to be error-free.
	_ = log.Close()
}

// TestInitialLoggerUnusableFile ensures startup fails when the target log file
// cannot be opened (here logs/blocked is a regular file, so logs/blocked/run.log
// is not creatable), rather than reporting success and logging nowhere.
func TestInitialLoggerUnusableFile(t *testing.T) {
	old, _ := os.Getwd()
	tmp := t.TempDir()
	assert.NoError(t, os.Chdir(tmp))
	defer os.Chdir(old)
	assert.NoError(t, os.MkdirAll("logs", 0755))
	assert.NoError(t, os.WriteFile(filepath.Join("logs", "blocked"), []byte("x"), 0644))
	assert.False(t, InitialLogger("blocked/run.log", "info", true))
	_ = log.Close()
}

// TestInitialLoggerFileOwnerOnly ensures the startup probe creates the log file
// without group/other access (logs may contain synced record content).
func TestInitialLoggerFileOwnerOnly(t *testing.T) {
	old, _ := os.Getwd()
	tmp := t.TempDir()
	assert.NoError(t, os.Chdir(tmp))
	defer os.Chdir(old)
	assert.True(t, InitialLogger("perm.log", "info", true))
	info, err := os.Stat(filepath.Join("logs", "perm.log"))
	assert.NoError(t, err)
	assert.Zero(t, info.Mode().Perm()&0077, "log file must not be group/other accessible")
	_ = log.Close()
}

func TestMongodbDynamoIgnoreError(t *testing.T) {
	assert.True(t, MongodbIgnoreError(nil, "i", false))
	assert.False(t, MongodbIgnoreError(errors.New("plain"), "i", false))
	assert.False(t, MongodbIgnoreError(errors.New("plain"), "x", false))
	assert.True(t, MongodbIgnoreError(&mgo.QueryError{Code: 26, Message: "ns not found"}, "d", false))
	assert.True(t, MongodbIgnoreError(&mgo.QueryError{Code: 26, Message: "ns not found"}, "c", false))
	assert.True(t, MongodbIgnoreError(&mgo.QueryError{Code: 28, Message: "path not viable"}, "u", true))
	assert.False(t, MongodbIgnoreError(&mgo.QueryError{Code: 28, Message: "path not viable"}, "u", false))
	assert.False(t, MongodbIgnoreError(&mgo.QueryError{Code: 1, Message: "other"}, "d", false))

	assert.True(t, DynamoIgnoreError(nil, "i", false))
	assert.False(t, DynamoIgnoreError(errors.New("plain"), "i", false))
	assert.False(t, DynamoIgnoreError(errors.New("xxxx"), "u", false))
	assert.True(t, DynamoIgnoreError(errors.New("xxxx"), "u", true))
	assert.True(t, DynamoIgnoreError(errors.New("xxxx"), "d", false))
	assert.True(t, DynamoIgnoreError(errors.New("xxxx"), "c", false))
	assert.False(t, DynamoIgnoreError(errors.New("xxxx"), "x", false))
}

func TestFcvCompatibility(t *testing.T) {
	c := Configuration{CurrentVersion: 4, FeatureCompatibleVersion: 1}
	assert.True(t, c.IsCompatible(1))
	assert.True(t, c.IsCompatible(4))
	assert.False(t, c.IsCompatible(0))
	assert.False(t, c.IsCompatible(5))
	ck := Checkpoint{CurrentVersion: 1, FeatureCompatibleVersion: 0}
	assert.True(t, ck.IsCompatible(0))
	assert.False(t, ck.IsCompatible(2))
	assert.Equal(t, "1.0.11", LowestConfigurationVersion[4])
}

func TestStringBytesHelpers(t *testing.T) {
	s := "hello"
	b := String2Bytes(s)
	assert.Equal(t, []byte("hello"), b)
	assert.Equal(t, "hello", Bytes2String(b))
	assert.NotNil(t, StringPointer(s))
	assert.NotNil(t, BytesPointer(b))
	assert.Equal(t, Md5([]byte("abc")), Md5([]byte("abc")))
	assert.Equal(t, Md5In64([]byte("abc")), Md5In64([]byte("abc")))
}

func TestShardTreeExtra(t *testing.T) {
	assert.Nil(t, TraverseShard(nil, func(*ShardNode) error { return nil }))
	assert.Equal(t, uint64(0), CalMd5(nil))

	root := &ShardNode{Sons: map[string]*ShardNode{}}
	out, err := PrintShardTree(root)
	assert.NoError(t, err)
	assert.Equal(t, "", out)

	// callback error propagation
	node := &ShardNode{Shard: &dynamodbstreams.Shard{ShardId: aws.String("s1")}}
	err = TraverseShard(node, func(*ShardNode) error { return errors.New("boom") })
	assert.Error(t, err)
	// stop sentinel is swallowed
	err = TraverseShard(node, func(*ShardNode) error { return StopTraverseSonErr })
	assert.NoError(t, err)
}

func TestDynamoHelpers(t *testing.T) {
	m := ParseIndexType([]*dynamodb.AttributeDefinition{
		{AttributeName: aws.String("id"), AttributeType: aws.String("S")},
		{AttributeName: aws.String("num"), AttributeType: aws.String("N")},
	})
	assert.Equal(t, map[string]string{"id": "S", "num": "N"}, m)

	pk, sk, err := ParsePrimaryAndSortKey([]*dynamodb.KeySchemaElement{
		{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
		{AttributeName: aws.String("ts"), KeyType: aws.String("RANGE")},
	}, m)
	assert.NoError(t, err)
	assert.Equal(t, "id", pk)
	assert.Equal(t, "ts", sk)

	_, _, err = ParsePrimaryAndSortKey([]*dynamodb.KeySchemaElement{
		{AttributeName: aws.String("a"), KeyType: aws.String("HASH")},
		{AttributeName: aws.String("b"), KeyType: aws.String("HASH")},
	}, m)
	assert.Error(t, err)
	_, _, err = ParsePrimaryAndSortKey([]*dynamodb.KeySchemaElement{
		{AttributeName: aws.String("a"), KeyType: aws.String("RANGE")},
		{AttributeName: aws.String("b"), KeyType: aws.String("RANGE")},
	}, m)
	assert.Error(t, err)
	_, _, err = ParsePrimaryAndSortKey([]*dynamodb.KeySchemaElement{
		{AttributeName: aws.String("a"), KeyType: aws.String("BAD")},
	}, m)
	assert.Error(t, err)

	av := ParseAttributes("begin```N```1~~~end```S```x~~~bad")
	assert.Equal(t, "1", *av[":begin"].N)
	assert.Equal(t, "x", *av[":end"].S)
	assert.Len(t, av, 2)
}

func TestFetchTableListAndSessions(t *testing.T) {
	page := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		if r.Header.Get("X-Amz-Target") != "DynamoDB_20120810.ListTables" {
			w.WriteHeader(400)
			return
		}
		page++
		if page == 1 {
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"TableNames":             []string{"table1"},
				"LastEvaluatedTableName": "table1",
			})
		} else {
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"TableNames": []string{"table2"},
			})
		}
	}))
	defer srv.Close()

	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Credentials: credentials.NewStaticCredentials("ak", "sk", ""),
		Endpoint:    aws.String(srv.URL),
	})
	assert.NoError(t, err)
	svc := dynamodb.New(sess)
	list, err := FetchTableList(svc)
	assert.NoError(t, err)
	assert.Equal(t, []string{"table1", "table2"}, list)

	assert.NoError(t, InitSession("ak", "sk", "", "us-east-1", srv.URL, 1, 1000))
	ds, err := CreateDynamoSession("info")
	assert.NoError(t, err)
	assert.NotNil(t, ds)
	dsDebug, err := CreateDynamoSession("debug")
	assert.NoError(t, err)
	assert.NotNil(t, dsDebug)
	ss, err := CreateDynamoStreamSession("info")
	assert.NoError(t, err)
	assert.NotNil(t, ss)
	ssDebug, err := CreateDynamoStreamSession("debug")
	assert.NoError(t, err)
	assert.NotNil(t, ssDebug)
}

func TestMongoConnections(t *testing.T) {
	url := testEndpoint("NIMO_TEST_URL", "mongodb://127.0.0.1:27119")
	conn, err := NewMongoConn(url, ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable at %s: %v", url, err)
	}
	assert.True(t, conn.IsGood())
	assert.Equal(t, NS{Database: "db", Collection: "c"}.Str(), "db.c")
	assert.NotEmpty(t, conn.AcquireReplicaSetName())
	_ = conn.HasOplogNs()
	_ = conn.HasUniqueIndex()
	conn.Close()

	conn2, err := NewMongoConn(url, ConnectModeStandalone, false)
	assert.NoError(t, err)
	conn2.Close()
	conn3, err := NewMongoConn(url, ConnectModeSecondaryPreferred, true)
	assert.NoError(t, err)
	conn3.Close()

	_, err = NewMongoConn(url, "unknown-mode", true)
	assert.Error(t, err)

	mc, err := NewMongoCommunityConn(url, ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable at %s: %v", url, err)
	}
	mc.Close()
	_, err = NewMongoCommunityConn(url, "bad-mode", true)
	assert.Error(t, err)
	_, err = NewMongoCommunityConn("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200",
		ConnectModePrimary, false)
	assert.Error(t, err)
}
