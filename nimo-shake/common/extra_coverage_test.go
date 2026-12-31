package utils

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
	"github.com/vinllen/mgo"
)

func TestCompileFilterEdgeErrors(t *testing.T) {
	// Too long expression or bindings.
	if _, err := CompileFilter(strings.Repeat("a", 4097), "v```S```1"); err == nil {
		t.Fatal("oversized expression must fail")
	}
	if _, err := CompileFilter("pk = :v", strings.Repeat("x", 8193)); err == nil {
		t.Fatal("oversized bindings must fail")
	}
	// Depth limit.
	deepParen := strings.Repeat("(", 33) + "pk = :v" + strings.Repeat(")", 33)
	if _, err := CompileFilter(deepParen, "v```S```1"); err == nil {
		t.Fatal("deep nesting must fail")
	}
	// Deep path.
	if _, err := CompileFilter(strings.Repeat("a.", 33)+"b = :v", "v```S```1"); err == nil {
		t.Fatal("deep path must fail")
	}
	// Malformed NOT operand.
	if _, err := CompileFilter("NOT foo", "v```S```1"); err == nil {
		t.Fatal("incomplete NOT must fail")
	}
	// begins_with without an opening parenthesis.
	if _, err := CompileFilter("begins_with x, :v", "v```S```1"); err == nil {
		t.Fatal("begins_with without '(' must fail")
	}
	// begins_with with a non-comma operator.
	if _, err := CompileFilter("begins_with(pk = :v)", "v```S```1"); err == nil {
		t.Fatal("begins_with with '=' must fail")
	}
	// BETWEEN operands with mismatched types.
	if _, err := CompileFilter("x BETWEEN :a AND :b", "a```N```1~~~b```S```x"); err == nil {
		t.Fatal("mixed BETWEEN operands must fail")
	}
	// Unknown operator.
	if _, err := CompileFilter("pk , :v", "v```S```1"); err == nil {
		t.Fatal("unknown operator must fail")
	}
}

func TestPredicateEvaluationEdgeCases(t *testing.T) {
	badNumber, err := CompileFilter("n = :v", "v```N```1")
	if err != nil {
		t.Fatal(err)
	}
	if badNumber(image{"n": {N: aws.String("bad")}}) {
		t.Fatal("malformed stored number must not match")
	}
	typeMismatch, err := CompileFilter("n <> :v", "v```N```1")
	if err != nil {
		t.Fatal(err)
	}
	if !typeMismatch(image{"n": {S: aws.String("x")}}) {
		t.Fatal("mismatched types with <> should compare unequal")
	}
	if typeMismatch(image{}) {
		t.Fatal("missing path must not match")
	}
	eqMismatch, err := CompileFilter("n = :v", "v```N```1")
	if err != nil {
		t.Fatal(err)
	}
	if eqMismatch(image{"n": {S: aws.String("x")}}) {
		t.Fatal("mismatched types with = must not match")
	}

	missingIndex, err := CompileFilter("arr[5] = :v", "v```N```1")
	if err != nil {
		t.Fatal(err)
	}
	row := image{"arr": {L: []*dynamodb.AttributeValue{{N: aws.String("1")}}}}
	if missingIndex(row) {
		t.Fatal("out of range list index must not match")
	}

	ops := []struct {
		expr string
		num  string
		want bool
	}{
		{"n < :v", "2", true},
		{"n > :v", "4", true},
		{"n <> :v", "2", true},
		{"n <= :v", "3", true},
		{"n >= :v", "3", true},
	}
	for _, tc := range ops {
		match, err := CompileFilter(tc.expr, "v```N```3")
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		got := match(image{"n": {N: aws.String(tc.num)}})
		if got != tc.want {
			t.Errorf("%s with %s: got %v want %v", tc.expr, tc.num, got, tc.want)
		}
	}
}

func TestMetricReporterStartup(t *testing.T) {
	m := NewMetric(TypeIncr, METRIC_CKPT_TIMES|METRIC_TUNNEL_TRAFFIC|METRIC_TPS|
		METRIC_SUCCESS|METRIC_FULLSYNC_WRITE|METRIC_FILTER)
	m.AddGet(1)
	m.AddFilter(1)
	m.AddSuccess(2)
	m.AddCheckpoint(3)
	m.AddTunnelTraffic(KB + 1)
	m.AddWriteFailed(4)
	// Give the reporter enough time to execute its 5-second log tick.
	time.Sleep(5200 * time.Millisecond)
	m.Close()
	// Wait for the next 1-second tick to observe Close and log its exit.
	time.Sleep(1100 * time.Millisecond)
	assert.Equal(t, "stage[incr]", m.String())
}

func TestMongoMgoErrorPaths(t *testing.T) {
	// Unsupported URL option fails in ParseURL before any network I/O.
	if _, err := NewMongoConn("mongodb://127.0.0.1:27119/?bogus=1", ConnectModePrimary, true); err == nil {
		t.Fatal("invalid connection option must fail")
	}

	url := testEndpoint("NIMO_TEST_URL", "mongodb://127.0.0.1:27119")
	conn, err := NewMongoConn(url, ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable at %s: %v", url, err)
	}
	// Make every subsequent operation time out immediately so the error and
	// false-return branches are deterministic.
	conn.Session.SetSocketTimeout(time.Nanosecond)
	if conn.IsGood() {
		t.Error("ping with tiny timeout should fail")
	}
	if name := conn.AcquireReplicaSetName(); name != "" {
		t.Errorf("unexpected replica set name with tiny timeout: %q", name)
	}
	if conn.HasOplogNs() {
		t.Error("HasOplogNs should fail with tiny timeout")
	}
	if conn.HasUniqueIndex() {
		t.Error("HasUniqueIndex should fail with tiny timeout")
	}
	conn.Close()
}

func TestMongoCommunityErrorAndMigrationConn(t *testing.T) {
	if _, err := NewMongoCommunityConn("://bad", ConnectModePrimary, true); err == nil {
		t.Fatal("invalid MongoDB URI must fail client creation")
	}
	url := testEndpoint("NIMO_TEST_URL", "mongodb://127.0.0.1:27119")
	conn, err := NewMigrationConn(url, false)
	if err != nil {
		t.Skipf("local mongo not reachable at %s: %v", url, err)
	}
	conn.Close()
}

func TestMixErrorPaths(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertion requires a non-root user")
	}
	if err := WritePid("relative.pid"); err == nil {
		t.Fatal("relative pid path must fail")
	}
	Welcome()

	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = os.Chmod(dir, 0755)
		_ = os.Chdir(old)
	}()
	if err := os.Chmod(dir, 0); err != nil {
		t.Fatal(err)
	}
	if err := WritePidById("x", ""); err == nil {
		t.Fatal("Getwd error should be returned")
	}
	if err := WritePidById("x", "relative-dir"); err == nil {
		t.Fatal("Abs error should be returned")
	}
}

func TestInitialLoggerMkdirFailure(t *testing.T) {
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "logs"), []byte("not a directory"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	if InitialLogger("x.log", "info", true) {
		t.Fatal("InitialLogger must fail when logs path is a regular file")
	}
}

func TestBlockMongoUrlPasswordEdges(t *testing.T) {
	assert.Equal(t, "nocolon", BlockMongoUrlPassword("nocolon", "***"))
	assert.Equal(t, "abc:", BlockMongoUrlPassword("abc:", "***"))
}

func TestOperatorHelpers(t *testing.T) {
	mp := StringListToMap([]string{"a", "b", "a"})
	assert.Equal(t, map[string]struct{}{"a": {}, "b": {}}, mp)

	idx, msg, ok := FindFirstErrorIndexAndMessage("plain")
	assert.Equal(t, -1, idx)
	assert.Equal(t, "", msg)
	assert.False(t, ok)

	idx, msg, ok = FindFirstErrorIndexAndMessage("msg[only]")
	assert.Equal(t, -1, idx)
	assert.Equal(t, "", msg)
	assert.False(t, ok)

	idx, msg, ok = FindFirstErrorIndexAndMessage("index[3]")
	assert.Equal(t, 3, idx)
	assert.Equal(t, "", msg)
	assert.False(t, ok)
}

func TestShardTraverseChildAndPrint(t *testing.T) {
	root := &ShardNode{Sons: map[string]*ShardNode{
		"c": {Shard: &dynamodbstreams.Shard{ShardId: aws.String("c")}},
	}}
	if err := TraverseShard(root, func(*ShardNode) error { return errors.New("boom") }); err == nil {
		t.Fatal("child callback error must propagate")
	}

	n1 := &ShardNode{
		Shard: &dynamodbstreams.Shard{ShardId: aws.String("1")},
		Sons:  map[string]*ShardNode{},
	}
	n2 := &ShardNode{Shard: &dynamodbstreams.Shard{
		ShardId:       aws.String("2"),
		ParentShardId: aws.String("1"),
	}}
	n1.Sons["2"] = n2
	tree := &ShardNode{Sons: map[string]*ShardNode{"1": n1}}
	out, err := PrintShardTree(tree)
	assert.NoError(t, err)
	assert.Equal(t, "nil->1\n1->2", out)
}

func TestMongodbIgnoreErrorUnknownOp(t *testing.T) {
	if MongodbIgnoreError(&mgo.QueryError{Code: 1, Message: "other"}, "z", false) {
		t.Fatal("unknown op must not be ignored")
	}
}

func TestInitHttpApis(t *testing.T) {
	oldFull, oldIncr := FullSyncHttpApi, IncrSyncHttpApi
	defer func() {
		FullSyncHttpApi, IncrSyncHttpApi = oldFull, oldIncr
	}()
	FullSyncInitHttpApi(0)
	IncrSyncInitHttpApi(0)
	assert.NotNil(t, FullSyncHttpApi)
	assert.NotNil(t, IncrSyncHttpApi)
}

func TestInitSessionAndFetchTableListErrors(t *testing.T) {
	old, had := os.LookupEnv("AWS_CA_BUNDLE")
	restore := func() {
		if had {
			_ = os.Setenv("AWS_CA_BUNDLE", old)
		} else {
			_ = os.Unsetenv("AWS_CA_BUNDLE")
		}
	}
	_ = os.Setenv("AWS_CA_BUNDLE", "/nonexistent/ca.pem")
	err := InitSession("ak", "sk", "", "us-east-1", "http://127.0.0.1:1", 1, 1000)
	restore()
	if err == nil {
		t.Fatal("unreadable CA bundle must fail InitSession")
	}
	// Restore a usable global session for any later tests.
	if err := InitSession("ak", "sk", "", "us-east-1", "http://127.0.0.1:1", 1, 1000); err != nil {
		t.Fatalf("restore session: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(400)
		_, _ = w.Write([]byte(`{"__type":"ResourceNotFoundException","message":"missing"}`))
	}))
	defer srv.Close()
	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Credentials: credentials.NewStaticCredentials("ak", "sk", ""),
		Endpoint:    aws.String(srv.URL),
		MaxRetries:  aws.Int(0),
	})
	if err != nil {
		t.Fatal(err)
	}
	list, err := FetchTableList(dynamodb.New(sess))
	if err == nil || list != nil {
		t.Fatalf("expected ListTables error, got list=%v err=%v", list, err)
	}
}
