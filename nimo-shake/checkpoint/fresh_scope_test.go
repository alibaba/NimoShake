package checkpoint

import (
	"context"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
)

// freshRunID makes every destructive test target a database unique to this run
// (full nanosecond timestamp + pid). Uniqueness alone is not the safety guarantee:
// each test also confirms the database is empty before registering any cleanup.
// Names stay well under MongoDB's 64-byte limit.
var freshRunID = fmt.Sprintf("%d_%d", time.Now().UnixNano(), os.Getpid())

// ckptMongoURL requires an explicitly configured disposable fixture endpoint for
// destructive tests; it skips rather than falling back to a default address that
// might point at a shared server.
func ckptMongoURL(t *testing.T) string {
	t.Helper()
	if v := os.Getenv("NIMO_TEST_CHECKPOINT_TARGET"); v != "" {
		return v
	}
	if v := os.Getenv("NIMO_TEST_URL"); v != "" {
		return v
	}
	t.Skip("destructive checkpoint fixture requires NIMO_TEST_CHECKPOINT_TARGET or NIMO_TEST_URL to be set explicitly")
	return ""
}

// ownFixtureDB aborts the test (registering no cleanup) unless db is empty, so a
// destructive test can never drop a database it did not create.
func ownFixtureDB(t *testing.T, url, db string) {
	t.Helper()
	if err := RequireFreshStore(NewMongoWriter(url, db)); err != nil {
		t.Fatalf("fixture database %q is not empty; refusing destructive cleanup: %v", db, err)
	}
}

func TestRequireFreshStoreFile(t *testing.T) {
	dir := t.TempDir()
	w := NewFileWriter(dir)
	assert.NoError(t, RequireFreshStore(w))

	assert.NoError(t, ioutil.WriteFile(filepath.Join(dir, "leftover"), []byte("x"), 0600))
	assert.Error(t, RequireFreshStore(w))

	assert.NoError(t, os.RemoveAll(dir))
	assert.Error(t, RequireFreshStore(w))

	assert.Error(t, RequireFreshStore(nil))
}

func TestRequireFreshStoreMongo(t *testing.T) {
	url := ckptMongoURL(t)
	conn, err := utils.NewMongoCommunityConn(url, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()
	db := "test_fresh_" + freshRunID

	w := NewMongoWriter(url, db)
	// Fatal (not assert): if the store is nonempty the test must stop here,
	// before any cleanup is registered, so pre-existing data is never dropped.
	if err := RequireFreshStore(w); err != nil {
		t.Fatalf("fixture database %q is not empty; refusing destructive cleanup: %v", db, err)
	}
	if err := conn.Client.Database(db).CreateCollection(context.Background(), "tbl1"); err != nil {
		t.Fatalf("create fixture collection in %q: %v", db, err)
	}
	// Only drop the database once this test has confirmed ownership and created it.
	defer conn.Client.Database(db).Drop(context.Background())
	assert.Error(t, RequireFreshStore(w))
}

// TestDestructiveFixturePreservesForeignData reproduces a name collision: a
// database that already holds data must be rejected by the ownership guard and
// survive. The destructive tests turn this rejection into t.Fatalf before
// registering any Drop, so foreign data is never deleted.
func TestDestructiveFixturePreservesForeignData(t *testing.T) {
	url := ckptMongoURL(t)
	conn, err := utils.NewMongoCommunityConn(url, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()
	ctx := context.Background()
	sentinel := "test_foreign_" + freshRunID
	// Apply the same ownership rule as the destructive tests: abort before
	// touching a database that is not empty, registering no cleanup.
	if err := RequireFreshStore(NewMongoWriter(url, sentinel)); err != nil {
		t.Fatalf("fixture database %q is not empty; refusing to seed: %v", sentinel, err)
	}
	if _, err := conn.Client.Database(sentinel).Collection("c").InsertOne(ctx, bson.M{"x": 1}); err != nil {
		t.Fatalf("seed foreign data: %v", err)
	}
	// Clean up only the collection this test created, never the whole database.
	defer conn.Client.Database(sentinel).Collection("c").Drop(ctx)

	assert.Error(t, RequireFreshStore(NewMongoWriter(url, sentinel)),
		"ownership guard must reject a nonempty (foreign) database")
	n, err := conn.Client.Database(sentinel).Collection("c").CountDocuments(ctx, bson.M{})
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n, "foreign data must survive the ownership check")
}

func TestValidateTableNamesAndSequence(t *testing.T) {
	assert.NoError(t, ValidateTableNames([]string{"a", "b"}))
	for _, bad := range []string{CheckpointStatusTable, scopeFile, ".pending-x", ".", ".."} {
		assert.Error(t, ValidateTableNames([]string{bad}))
	}
	assert.True(t, sequenceAfter("100", "99"))
	assert.True(t, sequenceAfter("0100", "99"))
	assert.False(t, sequenceAfter("99", "100"))
	assert.False(t, sequenceAfter("100", "100"))
}

func testStreams() map[string]*dynamodbstreams.Stream {
	return map[string]*dynamodbstreams.Stream{
		"tbl1": {
			StreamArn: aws.String("arn:aws:dynamodb:us-east-1:123456789012:table/tbl1/stream/1"),
			TableName: aws.String("tbl1"),
		},
	}
}

func TestCheckScopeMongo(t *testing.T) {
	url := ckptMongoURL(t)
	conn, err := utils.NewMongoCommunityConn(url, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	db := "test_scope_" + freshRunID
	storeDB := "test_scope_store_" + freshRunID
	// Confirm both databases are empty before creating anything or registering
	// cleanup; a nonempty fixture aborts the test without dropping any data.
	ownFixtureDB(t, url, db)
	ownFixtureDB(t, url, storeDB)
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.Id = db
	if err := conn.Client.Database(db).CreateCollection(context.Background(), "tbl1"); err != nil {
		t.Fatalf("create fixture collection in %q: %v", db, err)
	}
	defer conn.Client.Database(db).Drop(context.Background())

	w := NewMongoWriter(url, storeDB)
	streams := testStreams()

	if err := CheckScope(w, []string{"tbl1"}, streams, conn.Client, true); err != nil {
		t.Fatalf("register scope: %v", err)
	}
	defer conn.Client.Database(storeDB).Drop(context.Background())
	assert.NoError(t, CheckScope(w, []string{"tbl1"}, streams, conn.Client, false))
	conf.Options.ConvertId = "changed"
	assert.Error(t, CheckScope(w, []string{"tbl1"}, streams, conn.Client, false))

	// invalid session
	conf.Options.ConvertId = ""
	assert.Error(t, CheckScope(w, []string{"tbl1"}, streams, nil, false))
	// unsupported storage
	assert.Error(t, CheckScope(nil, []string{"tbl1"}, streams, conn.Client, false))
}

func TestCheckScopeMongoRegisterDuplicate(t *testing.T) {
	url := ckptMongoURL(t)
	conn, err := utils.NewMongoCommunityConn(url, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()
	old := conf.Options
	defer func() { conf.Options = old }()
	db := "test_scope_dup_" + freshRunID
	storeDB := "test_scope_dup_store_" + freshRunID
	ownFixtureDB(t, url, db)
	ownFixtureDB(t, url, storeDB)
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.Id = db
	if err := conn.Client.Database(db).CreateCollection(context.Background(), "tbl1"); err != nil {
		t.Fatalf("create fixture collection in %q: %v", db, err)
	}
	defer conn.Client.Database(db).Drop(context.Background())

	w := NewMongoWriter(url, storeDB)
	streams := testStreams()
	if err := CheckScope(w, []string{"tbl1"}, streams, conn.Client, true); err != nil {
		t.Fatalf("register scope: %v", err)
	}
	defer conn.Client.Database(storeDB).Drop(context.Background())
	assert.Error(t, CheckScope(w, []string{"tbl1"}, streams, conn.Client, true))
}
