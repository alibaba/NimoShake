package full_sync

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
)

func resumableDesc(name string) map[string]interface{} {
	d := fsTableDesc(name, 1)
	d["TableArn"] = "arn:aws:dynamodb:us-east-1:123456789012:table/" + name
	d["TableId"] = "id-" + name
	d["CreationDateTime"] = float64(time.Now().Unix())
	return d
}

func enableResume(t *testing.T, dir string) {
	t.Helper()
	conf.Options.FullResume = true
	conf.Options.FullResumeDir = dir
	conf.Options.SyncMode = utils.SyncModeFull
	conf.Options.TargetDBExist = ""
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.ConvertId = "pre"
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullExecutorInsertOnDupUpdate = true
	conf.Options.FullReadConcurrency = 1
	conf.Options.FullDocumentConcurrency = 1
	conf.Options.FullDocumentWriteBatch = 1
	conf.Options.QpsFull = 1000
	conf.Options.QpsFullBatchNum = 10
	conf.Options.FilterCollectionWhite = "tbl1"
	conf.Options.FilterCollectionBlack = ""
}

func TestResumeEndToEnd(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	f.tables["tbl1"] = &fsTable{
		desc: resumableDesc("tbl1"),
		items: []map[string]interface{}{
			{
				"id":   map[string]interface{}{"S": "1"},
				"name": map[string]interface{}{"S": "alice"},
			},
		},
	}
	dir := filepath.Join(t.TempDir(), "state")
	enableResume(t, dir)

	assert.NoError(t, Resume())

	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	n, err := conn.Client.Database(conf.Options.Id).Collection("tbl1").CountDocuments(context.Background(), bson.M{})
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)

	var job scanJob
	assert.NoError(t, recovery.Read(filepath.Join(dir, "scan.json"), &job))
	assert.True(t, job.Complete)
	assert.NotEmpty(t, job.Scope)

	// A completed manifest must not be silently re-run.
	err = Resume()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "corrupt or completed scan manifest")
}

func TestResumeRejectsNonEmptyDestination(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	enableResume(t, filepath.Join(t.TempDir(), "state"))

	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	_, err = conn.Client.Database(conf.Options.Id).Collection("tbl1").InsertOne(context.Background(), bson.M{"id": "x"})
	assert.NoError(t, err)

	assert.Error(t, Resume())
}

func TestDescribeSources(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	src, err := utils.CreateDynamoSession("info")
	assert.NoError(t, err)

	// missing table
	_, err = describeSources(src, []string{"absent"})
	assert.Error(t, err)

	// valid table
	f.tables["tbl1"] = &fsTable{desc: resumableDesc("tbl1")}
	tables, err := describeSources(src, []string{"tbl1"})
	assert.NoError(t, err)
	assert.Len(t, tables, 1)

	// inactive table
	bad := resumableDesc("tbl1")
	bad["TableStatus"] = "CREATING"
	f.tables["tbl1"].desc = bad
	_, err = describeSources(src, []string{"tbl1"})
	assert.Error(t, err)

	// missing identity
	bad = resumableDesc("tbl1")
	delete(bad, "TableArn")
	f.tables["tbl1"].desc = bad
	_, err = describeSources(src, []string{"tbl1"})
	assert.Error(t, err)

	// unsafe selector (key contains a dot after mapping)
	bad = resumableDesc("tbl1")
	bad["KeySchema"] = []map[string]interface{}{{"AttributeName": "a.b", "KeyType": "HASH"}}
	bad["AttributeDefinitions"] = []map[string]interface{}{{"AttributeName": "a.b", "AttributeType": "S"}}
	f.tables["tbl1"].desc = bad
	_, err = describeSources(src, []string{"tbl1"})
	assert.Error(t, err)
}

func TestCollectionIDsAndInitCollections(t *testing.T) {
	_, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	db := conn.Client.Database(conf.Options.Id)

	ids, err := collectionIDs(db)
	assert.NoError(t, err)
	assert.Empty(t, ids)

	tables := []*dynamodb.TableDescription{
		{TableName: aws.String("tbl1")},
		{TableName: aws.String("tbl2")},
	}
	assert.NoError(t, initCollections(db, tables))
	ids, err = collectionIDs(db)
	assert.NoError(t, err)
	assert.Len(t, ids, 2)
	assert.NotEmpty(t, ids["tbl1"])

	// second init must reject a non-empty destination
	assert.Error(t, initCollections(db, tables))
}
