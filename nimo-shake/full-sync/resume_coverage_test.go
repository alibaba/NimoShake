package full_sync

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func newResumeStateDir(t *testing.T, base, name string) string {
	t.Helper()
	dir := filepath.Join(base, name)
	assert.NoError(t, recovery.Private(dir))
	return dir
}

func saveResumeManifest(t *testing.T, dir, scope string) {
	t.Helper()
	_, err := recovery.Save(filepath.Join(dir, "scan.json"), scanJob{Format: protocol.MChangeFormat, Scope: scope})
	assert.NoError(t, err)
}

func saveResumePages(t *testing.T, dir, scope, table string, segments int, done bool) {
	t.Helper()
	for n := 0; n < segments; n++ {
		p := pageState{Scope: scope, Table: table, Segment: int64(n), Done: done}
		_, err := recovery.Save(p.path(dir), p)
		assert.NoError(t, err)
	}
}

func currentResumeScope(t *testing.T, names []string, db *mongo.Database) string {
	t.Helper()
	src, err := utils.CreateDynamoSession("info")
	assert.NoError(t, err)
	tables, err := describeSources(src, names)
	assert.NoError(t, err)
	ids, err := collectionIDs(db)
	assert.NoError(t, err)
	return scanScope(conf.Options, tables, ids)
}

func TestResumeTablesValidation(t *testing.T) {
	o := resumeOptions(t)
	for _, change := range []func(*conf.Configuration){
		func(c *conf.Configuration) { c.FullReadConcurrency = 0 },
		func(c *conf.Configuration) { c.FullDocumentConcurrency = 0 },
		func(c *conf.Configuration) { c.FullDocumentWriteBatch = 0 },
		func(c *conf.Configuration) { c.QpsFull = 0 },
		func(c *conf.Configuration) { c.FilterCollectionWhite = "" },
		func(c *conf.Configuration) { c.FilterCollectionBlack = "orders" },
	} {
		x := o
		change(&x)
		if _, err := resumeTables(x); err == nil {
			t.Fatal("accepted unsafe concurrency, batch, qps or filter")
		}
	}
}

func TestDescribeSourcesExtraErrors(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	src, err := utils.CreateDynamoSession("info")
	assert.NoError(t, err)

	f.tables["tbl1"] = &fsTable{desc: nil}
	_, err = describeSources(src, []string{"tbl1"})
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "missing source table")
	}

	bad := resumableDesc("tbl1")
	bad["KeySchema"] = []map[string]interface{}{}
	bad["AttributeDefinitions"] = []map[string]interface{}{}
	f.tables["tbl1"] = &fsTable{desc: bad}
	_, err = describeSources(src, []string{"tbl1"})
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "invalid or colliding primary key")
	}
}

func TestCollectionIDsAndInitCollectionsErrors(t *testing.T) {
	_, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	db := conn.Client.Database(conf.Options.Id)
	ctx := context.Background()

	// A view is not a resumable destination collection.
	_, err = db.Collection("base").InsertOne(ctx, bson.M{"id": "1"})
	assert.NoError(t, err)
	err = db.RunCommand(ctx, bson.D{{Key: "create", Value: "view1"}, {Key: "viewOn", Value: "base"}}).Err()
	assert.NoError(t, err)
	_, err = collectionIDs(db)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "cannot identify destination collection")
	}

	// An invalid collection name fails CreateCollection.
	fresh := conn.Client.Database(conf.Options.Id + "_fresh")
	defer func() { _ = fresh.Drop(context.Background()) }()
	err = initCollections(fresh, []*dynamodb.TableDescription{{TableName: aws.String("bad$name")}})
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "create destination collection")
	}

	// Listing on a disconnected client fails.
	closedDB := conn.Client.Database("closed_db")
	assert.NoError(t, conn.Client.Disconnect(context.Background()))
	_, err = collectionIDs(closedDB)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "list destination collections failed")
	}
	err = initCollections(closedDB, []*dynamodb.TableDescription{{TableName: aws.String("x")}})
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "list destination collections failed")
	}
}

func TestResumeLifecycleErrors(t *testing.T) {
	t.Run("invalid resume scope", func(t *testing.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		o := resumeOptions(t)
		o.FullResume = false
		conf.Options = o
		err := Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "full.resume requires")
		}
	})

	t.Run("non private directory", func(t *testing.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		o := resumeOptions(t)
		dir := filepath.Join(t.TempDir(), "public")
		assert.NoError(t, os.Mkdir(dir, 0755))
		assert.NoError(t, os.Chmod(dir, 0755))
		o.FullResumeDir = dir
		conf.Options = o
		err := Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "private")
		}
	})
}

func TestResumeSourceAndConnectionErrors(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	enableResume(t, filepath.Join(t.TempDir(), "missing_source"))
	err := Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "describe table tbl1 failed")
	}

	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	conf.Options.FullResumeDir = filepath.Join(t.TempDir(), "bad_target")
	conf.Options.TargetAddress = fsInvalidMongoURL
	err = Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "destination connection failed")
	}
}

func TestResumeDestinationChecks(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	base := t.TempDir()
	enableResume(t, filepath.Join(base, "initial"))
	ctx := context.Background()

	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	db := conn.Client.Database(conf.Options.Id)

	t.Run("list collections error", func(t *testing.T) {
		_ = db.Drop(ctx)
		_, err := db.Collection("base").InsertOne(ctx, bson.M{"id": "1"})
		assert.NoError(t, err)
		err = db.RunCommand(ctx, bson.D{{Key: "create", Value: "view1"}, {Key: "viewOn", Value: "base"}}).Err()
		assert.NoError(t, err)
		dir := newResumeStateDir(t, base, "list_error")
		conf.Options.FullResumeDir = dir
		saveResumeManifest(t, dir, "scope")
		err = Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "cannot identify destination collection")
		}
	})

	t.Run("collection list changed", func(t *testing.T) {
		_ = db.Drop(ctx)
		dir := newResumeStateDir(t, base, "list_changed")
		conf.Options.FullResumeDir = dir
		saveResumeManifest(t, dir, "scope")
		err := Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "destination collection list changed")
		}
	})

	t.Run("missing collection", func(t *testing.T) {
		_ = db.Drop(ctx)
		assert.NoError(t, db.CreateCollection(ctx, "other"))
		dir := newResumeStateDir(t, base, "missing_collection")
		conf.Options.FullResumeDir = dir
		saveResumeManifest(t, dir, "scope")
		err := Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "missing collection tbl1")
		}
	})

	t.Run("scope mismatch", func(t *testing.T) {
		_ = db.Drop(ctx)
		assert.NoError(t, db.CreateCollection(ctx, "tbl1"))
		dir := newResumeStateDir(t, base, "scope_mismatch")
		conf.Options.FullResumeDir = dir
		saveResumeManifest(t, dir, "stale scope")
		err := Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "scan configuration, source or destination changed")
		}
	})

	t.Run("missing page checkpoint", func(t *testing.T) {
		_ = db.Drop(ctx)
		assert.NoError(t, db.CreateCollection(ctx, "tbl1"))
		dir := newResumeStateDir(t, base, "missing_page")
		conf.Options.FullResumeDir = dir
		scope := currentResumeScope(t, []string{"tbl1"}, db)
		saveResumeManifest(t, dir, scope)
		err := Resume()
		assert.Error(t, err)
		if err != nil {
			assert.Contains(t, err.Error(), "missing or invalid checkpoint for tbl1 segment 0")
		}
	})
}

func TestResumePageStateSaveError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertion requires a non-root user")
	}
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}

	dir := filepath.Join(t.TempDir(), "readonly")
	assert.NoError(t, os.Mkdir(dir, 0700))
	assert.NoError(t, os.Chmod(dir, 0500))
	defer os.Chmod(dir, 0700)
	enableResume(t, dir)

	err := Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "permission denied")
	}
}

func TestResumeCopyScanError(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	f.scanErr = true
	enableResume(t, filepath.Join(t.TempDir(), "scan_error"))

	err := Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "copy tbl1:")
	}
}

func TestResumePostCopyDescribeError(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	f.describeFailAfter = 1
	enableResume(t, filepath.Join(t.TempDir(), "describe_error"))

	err := Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "describe table tbl1 failed")
	}
}

func TestResumePostCopyIdentityMismatch(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	f.mu.Lock()
	f.onScan = func() {
		f.mu.Lock()
		f.tables["tbl1"].desc["TableId"] = "recreated-table"
		f.mu.Unlock()
	}
	f.mu.Unlock()
	enableResume(t, filepath.Join(t.TempDir(), "identity_changed"))

	err := Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "cannot confirm source and destination identities after copy")
	}
}

func TestResumeIndexCreationError(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	base := t.TempDir()
	enableResume(t, filepath.Join(base, "initial"))

	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	ctx := context.Background()
	db := conn.Client.Database(conf.Options.Id)
	coll := db.Collection("tbl1")
	_, err = coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "id", Value: 1}}})
	assert.NoError(t, err)

	dir := newResumeStateDir(t, base, "index_conflict")
	conf.Options.FullResumeDir = dir
	scope := currentResumeScope(t, []string{"tbl1"}, db)
	saveResumeManifest(t, dir, scope)
	saveResumePages(t, dir, scope, "tbl1", int(conf.Options.FullReadConcurrency), true)

	err = Resume()
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "index creation failed for tbl1")
	}
}
