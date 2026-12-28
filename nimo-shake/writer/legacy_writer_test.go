package writer

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/vinllen/mgo/bson"
)

func legacyMongoURL() string {
	if v := os.Getenv("NIMO_TEST_URL"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27119"
}

func legacyTableDesc(name string) *dynamodb.TableDescription {
	return &dynamodb.TableDescription{
		TableName: aws.String(name),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("pid"), AttributeType: aws.String("S")},
			{AttributeName: aws.String("sid"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("pid"), KeyType: aws.String("HASH")},
			{AttributeName: aws.String("sid"), KeyType: aws.String("RANGE")},
		},
		GlobalSecondaryIndexes: []*dynamodb.GlobalSecondaryIndexDescription{
			{
				IndexName: aws.String("gsi"),
				KeySchema: []*dynamodb.KeySchemaElement{
					{AttributeName: aws.String("pid"), KeyType: aws.String("HASH")},
				},
				Projection: &dynamodb.Projection{ProjectionType: aws.String("ALL")},
			},
		},
	}
}

func TestLegacyMongoWriter(t *testing.T) {
	conn, err := utils.NewMongoCommunityConn(legacyMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	db := fmt.Sprintf("test_legacy_writer_%d", time.Now().UnixNano())
	table := "legacy_tbl"
	ns := utils.NS{Database: db, Collection: table}
	defer conn.Client.Database(db).Drop(context.Background())

	conf.Options.Id = db
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	conf.Options.ConvertType = utils.ConvertTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true
	conf.Options.FullExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorUpsert = true

	mw := NewMongoWriter("legacy", legacyMongoURL(), ns)
	assert.NotNil(t, mw)
	assert.Equal(t, "legacy", mw.String())
	assert.NotNil(t, mw.GetSession())

	// fetchKey branches
	conf.Options.ConvertType = utils.ConvertTypeChange
	assert.Equal(t, "pid", mw.fetchKey("pid", "S"))
	conf.Options.ConvertType = utils.ConvertTypeSame
	assert.Equal(t, "pid", mw.fetchKey("pid", "S"))
	conf.Options.ConvertType = utils.ConvertTypeRaw
	assert.Equal(t, "pid.S", mw.fetchKey("pid", "S"))
	conf.Options.ConvertType = "other"
	assert.Equal(t, "", mw.fetchKey("pid", "S"))
	conf.Options.ConvertType = utils.ConvertTypeChange

	// CreateTable: empty key schema and too many keys
	assert.NoError(t, mw.CreateTable(&dynamodb.TableDescription{TableName: aws.String(table)}))
	assert.Error(t, mw.CreateTable(&dynamodb.TableDescription{
		TableName: aws.String(table),
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("a"), KeyType: aws.String("HASH")},
			{AttributeName: aws.String("b"), KeyType: aws.String("RANGE")},
			{AttributeName: aws.String("c"), KeyType: aws.String("HASH")},
		},
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("a"), AttributeType: aws.String("S")},
			{AttributeName: aws.String("b"), AttributeType: aws.String("S")},
			{AttributeName: aws.String("c"), AttributeType: aws.String("S")},
		},
	}))

	assert.NoError(t, mw.CreateTable(legacyTableDesc(table)))
	// verify indexes via mgo session
	idxs, err := mw.conn.Session.DB(db).C(table).Indexes()
	assert.NoError(t, err)
	names := map[string]bool{}
	for _, i := range idxs {
		names[i.Name] = true
	}
	assert.True(t, names["pid_1_sid_1"])
	assert.True(t, names["pid_1"])
	assert.Contains(t, names, "pid_1")

	// WriteBulk
	assert.NoError(t, mw.WriteBulk(nil))
	docs := []interface{}{
		bson.M{"pid": "1", "sid": "a", "v": 1},
		bson.M{"pid": "2", "sid": "b", "v": 2},
	}
	assert.NoError(t, mw.WriteBulk(docs))
	// duplicate -> updateOnInsert
	assert.NoError(t, mw.WriteBulk([]interface{}{
		bson.M{"pid": "1", "sid": "a", "v": 10},
	}))
	var out bson.M
	assert.NoError(t, mw.conn.Session.DB(db).C(table).Find(bson.M{"pid": "1", "sid": "a"}).One(&out))
	assert.Equal(t, 10, out["v"])

	// duplicate with flag off returns error
	conf.Options.FullExecutorInsertOnDupUpdate = false
	assert.Error(t, mw.WriteBulk([]interface{}{bson.M{"pid": "1", "sid": "a", "v": 11}}))
	conf.Options.FullExecutorInsertOnDupUpdate = true

	// Insert normal + duplicate fallback
	assert.NoError(t, mw.Insert([]interface{}{bson.M{"pid": "3", "sid": "c", "v": 3}}, []interface{}{bson.M{"pid": "3", "sid": "c"}}))
	assert.NoError(t, mw.Insert([]interface{}{bson.M{"pid": "3", "sid": "c", "v": 33}}, []interface{}{bson.M{"pid": "3", "sid": "c"}}))
	assert.NoError(t, mw.conn.Session.DB(db).C(table).Find(bson.M{"pid": "3", "sid": "c"}).One(&out))
	assert.Equal(t, 33, out["v"])
	conf.Options.IncreaseExecutorInsertOnDupUpdate = false
	assert.Error(t, mw.Insert([]interface{}{bson.M{"pid": "3", "sid": "c", "v": 34}}, []interface{}{bson.M{"pid": "3", "sid": "c"}}))
	conf.Options.IncreaseExecutorInsertOnDupUpdate = true

	// Update with upsert
	assert.NoError(t, mw.Update([]interface{}{bson.M{"pid": "4", "sid": "d", "v": 4}}, []interface{}{bson.M{"pid": "4", "sid": "d"}}))
	assert.NoError(t, mw.conn.Session.DB(db).C(table).Find(bson.M{"pid": "4", "sid": "d"}).One(&out))
	assert.Equal(t, 4, out["v"])
	conf.Options.IncreaseExecutorUpsert = false
	assert.NoError(t, mw.Update([]interface{}{bson.M{"pid": "4", "sid": "d", "v": 44}}, []interface{}{bson.M{"pid": "4", "sid": "d"}}))
	conf.Options.IncreaseExecutorUpsert = true

	// Delete existing + missing key + missing collection branch
	assert.NoError(t, mw.Delete([]interface{}{bson.M{"pid": "4", "sid": "d"}}))
	assert.NoError(t, mw.Delete([]interface{}{bson.M{"pid": "nope", "sid": "nope"}}))

	// DropTable twice: second hits ns not found handling
	assert.NoError(t, mw.DropTable())
	assert.NoError(t, mw.DropTable())

	mw.Close()
}
