package writer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/vinllen/mgo"
	"github.com/vinllen/mgo/bson"
	bson2 "go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func writerShardingURL() string {
	if v := os.Getenv("NIMO_TEST_URL_SHARDING"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27118"
}

func TestWriterFactoryErrors(t *testing.T) {
	ns := utils.NS{Database: "db", Collection: "tbl"}

	// unknown writer name crashes
	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("expected Crashf panic for unknown writer")
			}
			assert.Contains(t, fmt.Sprint(r), "unknown writer")
		}()
		NewWriter("unknown_writer_name", "mongodb://127.0.0.1:1", ns, "info")
	}()

	// mongo writer connection failure returns nil instead of crashing
	assert.Nil(t, NewWriter(utils.TargetTypeMongo,
		"mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200", ns, "info"))
}

func TestJournalWriterInputValidation(t *testing.T) {
	w := JournalWriter{&MongoCommunityWriter{ns: utils.NS{Database: "d", Collection: "c"}}}
	singleDoc := []interface{}{bson2.M{"pk": "a"}}

	// empty keys / length mismatch are rejected before any database access
	assert.Error(t, w.Insert(nil, nil))
	assert.Error(t, w.Insert(singleDoc, nil))
	assert.Error(t, w.Insert(singleDoc, []interface{}{bson2.M{"pk": "a"}, bson2.M{"pk": "b"}}))
	assert.Error(t, w.Update(singleDoc, nil))
	assert.Error(t, w.Update(singleDoc, []interface{}{bson2.M{"pk": "a"}, bson2.M{"pk": "b"}}))
	assert.Error(t, w.Delete(nil))

	// nil key in a batch is rejected
	assert.Error(t, w.Insert(singleDoc, []interface{}{nil}))
	assert.Error(t, w.Update(singleDoc, []interface{}{nil}))
	assert.Error(t, w.Delete([]interface{}{nil}))
}

func TestDynamoProxyErrorBranches(t *testing.T) {
	// invalid AWS env config makes session.NewSession fail inside NewDynamoProxyWriter
	t.Setenv("AWS_STS_REGIONAL_ENDPOINTS", "invalid")
	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("expected Crashf panic when session creation fails")
			}
			assert.Contains(t, fmt.Sprint(r), "create dynamo connection error")
		}()
		NewDynamoProxyWriter("proxy", "http://127.0.0.1:1",
			utils.NS{Database: "db", Collection: "tbl"}, "info")
	}()
	t.Setenv("AWS_STS_REGIONAL_ENDPOINTS", "")

	// craft an error whose Error() is exactly "xxxx" to exercise the ignored
	// update error branch (utils.DynamoIgnoreError matches that exact string)
	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-2"),
		Endpoint:    aws.String("http://127.0.0.1:1"),
		Credentials: credentials.NewStaticCredentials("ak", "sk", ""),
		MaxRetries:  aws.Int(0),
		DisableSSL:  aws.Bool(true),
		HTTPClient:  &http.Client{},
	})
	assert.NoError(t, err)
	svc := dynamodb.New(sess)
	svc.Handlers.Send.Clear()
	svc.Handlers.Send.PushBack(func(r *request.Request) {
		r.Error = errors.New("xxxx")
	})
	dpw := &DynamoProxyWriter{Name: "proxy", svc: svc, ns: utils.NS{Database: "db", Collection: "tbl"}}
	vals := []interface{}{
		map[string]*dynamodb.AttributeValue{"id": {S: aws.String("1")}},
	}
	assert.NoError(t, dpw.Update(vals, vals))
	// op "i" is never ignored
	assert.Error(t, dpw.Insert(vals, vals))
}

func TestLegacyMongoWriterErrorBranches(t *testing.T) {
	url := legacyMongoURL()
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	conf.Options.ConvertType = utils.ConvertTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true
	conf.Options.FullExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorUpsert = true

	// malformed URL fails in ParseURL without dialing
	assert.Nil(t, NewMongoWriter("legacy-bad", "mongodb://127.0.0.1:27119/?foo=bar",
		utils.NS{Database: "d", Collection: "c"}))

	db := fmt.Sprintf("test_mgo_err_%d", time.Now().UnixNano())
	mw := NewMongoWriter("legacy", url, utils.NS{Database: db, Collection: "tbl"})
	if mw == nil {
		t.Skipf("local mongo not reachable: %s", url)
	}
	defer func() {
		mw.conn.Session.DB(db).DropDatabase()
		mw.Close()
	}()
	preConn, err := utils.NewMongoConn(url, utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	if preConn == nil {
		t.Skip("cannot create separate mgo connection for index pre-creation")
	}
	defer preConn.Close()

	// CreateTable: invalid primary key type
	badPrimary := &dynamodb.TableDescription{
		TableName: aws.String("tbl"),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: aws.String("BAD")},
		},
	}
	err = mw.CreateTable(badPrimary)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "parse primary and sort key failed")

	// CreateTable: valid primary but invalid GSI key type
	badUser := legacyTableDesc("tbl")
	badUser.GlobalSecondaryIndexes = []*dynamodb.GlobalSecondaryIndexDescription{
		{
			IndexName: aws.String("gsi_bad"),
			KeySchema: []*dynamodb.KeySchemaElement{
				{AttributeName: aws.String("gpk"), KeyType: aws.String("BAD")},
			},
		},
	}
	err = mw.CreateTable(badUser)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "parse primary and sort key failed")

	assert.NoError(t, mw.CreateTable(legacyTableDesc("tbl")))

	// Bulk insert error that is not a duplicate key error
	err = mw.WriteBulk([]interface{}{bson.M{"$bad": 1}})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "insert docs")

	// Duplicate insert with missing primary key fields
	dupNS := utils.NS{Database: db, Collection: "tbl_dup"}
	coll := mw.conn.Session.DB(db).C(dupNS.Collection)
	assert.NoError(t, coll.EnsureIndex(mgo.Index{Key: []string{"u"}, Name: "u_1", Unique: true}))
	dupWriter := *mw
	dupWriter.ns = dupNS
	dupWriter.primaryIndexes = legacyTableDesc(dupNS.Collection).KeySchema
	assert.NoError(t, dupWriter.WriteBulk([]interface{}{bson.M{"u": "x"}}))
	assert.NoError(t, dupWriter.WriteBulk([]interface{}{bson.M{"u": "x", "v": 1}}))
	var dupOut bson.M
	assert.NoError(t, coll.Find(bson.M{"u": "x"}).One(&dupOut))
	assert.Equal(t, 1, dupOut["v"])

	// updateOnInsert ignored error (PathNotViable code 28)
	assert.NoError(t, mw.WriteBulk([]interface{}{
		bson.M{"pid": "1", "sid": "a", "a": 5},
		bson.M{"pid": "2", "sid": "b", "u": "x"},
	}))
	assert.NoError(t, mw.conn.Session.DB(db).C("tbl").EnsureIndex(
		mgo.Index{Key: []string{"u"}, Name: "u_1", Unique: true}))
	assert.NoError(t, mw.updateOnInsert(
		[]interface{}{bson.M{"$set": bson.M{"a.b": 1}}},
		[]interface{}{bson.M{"pid": "1", "sid": "a"}}))

	// updateOnInsert returns non-ignored error (immutable _id)
	err = mw.updateOnInsert(
		[]interface{}{bson.M{"$set": bson.M{"_id": "other"}}},
		[]interface{}{bson.M{"pid": "1", "sid": "a"}})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "immutable")

	// Update: PathNotViable is ignored by falling back to updateOnInsert
	assert.NoError(t, mw.Update(
		[]interface{}{bson.M{"$set": bson.M{"a.b": 1}}},
		[]interface{}{bson.M{"pid": "1", "sid": "a"}}))

	// Update: duplicate key error triggers updateOnInsert on the remaining docs
	assert.NoError(t, mw.Update(
		[]interface{}{bson.M{"pid": "9", "sid": "z", "u": "x"}},
		[]interface{}{bson.M{"pid": "9", "sid": "z"}}))

	// Update: non-duplicate non-ignored error (immutable _id)
	err = mw.Update(
		[]interface{}{bson.M{"_id": bson.NewObjectId(), "pid": "1", "sid": "a"}},
		[]interface{}{bson.M{"pid": "1", "sid": "a"}})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "immutable")

	// Update: error text without "index[" returns the raw error
	err = mw.Update(nil, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid BulkError instance")

	// Delete: non-namespace-not-found error is returned
	err = mw.Delete([]interface{}{bson.M{"$bad": 1}})
	assert.Error(t, err)

	// createSingleIndex: union unique index conflict
	unionColl := "tbl_union_conflict"
	assert.NoError(t, preConn.Session.DB(db).C(unionColl).EnsureIndex(
		mgo.Index{Key: []string{"pid", "sid"}, Name: "pid_1_sid_1", Unique: false}))
	mw.ns.Collection = unionColl
	unionDesc := legacyTableDesc(unionColl)
	unionDesc.GlobalSecondaryIndexes = nil
	err = mw.CreateTable(unionDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "create primary union unique")

	// createSingleIndex: single unique index conflict
	singleColl := "tbl_single_conflict"
	assert.NoError(t, preConn.Session.DB(db).C(singleColl).EnsureIndex(
		mgo.Index{Key: []string{"pid"}, Name: "pid_1", Unique: false}))
	mw.ns.Collection = singleColl
	singleDesc := &dynamodb.TableDescription{
		TableName: aws.String(singleColl),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("pid"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("pid"), KeyType: aws.String("HASH")},
		},
	}
	err = mw.CreateTable(singleDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "create primary[true]")
}

func TestLegacyMongoWriterShardingBranches(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeSharding
	conf.Options.ConvertType = utils.ConvertTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true

	// enablesharding fails on a plain replica set
	repDB := fmt.Sprintf("test_mgo_shard_rep_%d", time.Now().UnixNano())
	repMW := NewMongoWriter("legacy-shard-rep", legacyMongoURL(),
		utils.NS{Database: repDB, Collection: "tbl"})
	if repMW != nil {
		defer func() {
			repMW.conn.Session.DB(repDB).DropDatabase()
			repMW.Close()
		}()
		err := repMW.CreateTable(legacyTableDesc("tbl"))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "enable sharding failed")
	}

	// mongos: shardCollection success and failure
	shardURL := writerShardingURL()
	mwm := NewMongoWriter("legacy-shard", shardURL, utils.NS{})
	if mwm == nil {
		t.Logf("mongos fixture not reachable at %s, skipping mongos branches", shardURL)
		return
	}
	defer mwm.Close()

	okDB := fmt.Sprintf("test_mgo_shard_ok_%d", time.Now().UnixNano())
	mwm.ns = utils.NS{Database: okDB, Collection: "tbl"}
	defer mwm.conn.Session.DB(okDB).DropDatabase()
	assert.NoError(t, mwm.CreateTable(legacyTableDesc("tbl")))

	failDB := fmt.Sprintf("test_mgo_shard_fail_%d", time.Now().UnixNano())
	defer mwm.conn.Session.DB(failDB).DropDatabase()
	failColl := mwm.conn.Session.DB(failDB).C("tbl")
	assert.NoError(t, failColl.Insert(bson.M{"u": "1", "pid": "p", "sid": "s"}))
	assert.NoError(t, failColl.EnsureIndex(mgo.Index{Key: []string{"u"}, Name: "u_1", Unique: true}))
	mwm.ns = utils.NS{Database: failDB, Collection: "tbl"}
	failDesc := legacyTableDesc("tbl")
	failDesc.GlobalSecondaryIndexes = nil
	err := mwm.CreateTable(failDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "shard collection")
}

func TestCommunityWriterRealErrorBranches(t *testing.T) {
	url := legacyMongoURL()
	conn, err := utils.NewMongoCommunityConn(url, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	conf.Options.ConvertType = utils.ConvertTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true

	db := fmt.Sprintf("test_comm_err_%d", time.Now().UnixNano())
	defer conn.Client.Database(db).Drop(context.Background())
	conf.Options.Id = db
	ns := utils.NS{Database: db, Collection: "tbl"}
	mcw := NewMongoCommunityWriter(utils.TargetTypeMongo, url, ns)
	assert.NotNil(t, mcw)
	if mcw == nil {
		return
	}
	defer mcw.Close()

	assert.NotNil(t, mcw.GetSession())
	mcw.PassTableDesc(legacyTableDesc("tbl"))
	assert.Len(t, mcw.primaryIndexes, 2)

	// empty bulk is a no-op
	assert.NoError(t, mcw.WriteBulk(nil))

	// CreateTable: empty key schema
	assert.NoError(t, mcw.CreateTable(&dynamodb.TableDescription{TableName: aws.String("tbl")}))

	// CreateTable: too many primary keys
	manyKeys := &dynamodb.TableDescription{
		TableName: aws.String("tbl"),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("a"), AttributeType: aws.String("S")},
			{AttributeName: aws.String("b"), AttributeType: aws.String("S")},
			{AttributeName: aws.String("c"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("a"), KeyType: aws.String("HASH")},
			{AttributeName: aws.String("b"), KeyType: aws.String("RANGE")},
			{AttributeName: aws.String("c"), KeyType: aws.String("HASH")},
		},
	}
	assert.Error(t, mcw.CreateTable(manyKeys))

	// CreateTable: invalid primary key type
	badPrimary := &dynamodb.TableDescription{
		TableName: aws.String("tbl"),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: aws.String("BAD")},
		},
	}
	err = mcw.CreateTable(badPrimary)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "parse primary and sort key failed")

	// CreateTable: valid primary but invalid GSI key type
	badUser := legacyTableDesc("tbl")
	badUser.GlobalSecondaryIndexes = []*dynamodb.GlobalSecondaryIndexDescription{
		{
			IndexName: aws.String("gsi_bad"),
			KeySchema: []*dynamodb.KeySchemaElement{
				{AttributeName: aws.String("gpk"), KeyType: aws.String("BAD")},
			},
		},
	}
	err = mcw.CreateTable(badUser)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "parse primary and sort key failed")

	// createSingleIndex: union unique index conflict
	unionColl := "tbl_union_conflict"
	_, err = conn.Client.Database(db).Collection(unionColl).Indexes().CreateOne(
		context.Background(), mongo.IndexModel{
			Keys:    bson2.D{{Key: "pid", Value: 1}, {Key: "sid", Value: 1}},
			Options: options.Index().SetName("pid_1_sid_1").SetUnique(false),
		})
	assert.NoError(t, err)
	mcw.ns.Collection = unionColl
	unionDesc := legacyTableDesc(unionColl)
	unionDesc.GlobalSecondaryIndexes = nil
	err = mcw.CreateTable(unionDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "create primary union unique")

	// createSingleIndex: single unique index conflict
	singleColl := "tbl_single_conflict"
	_, err = conn.Client.Database(db).Collection(singleColl).Indexes().CreateOne(
		context.Background(), mongo.IndexModel{
			Keys:    bson2.D{{Key: "pid", Value: 1}},
			Options: options.Index().SetName("pid_1").SetUnique(false),
		})
	assert.NoError(t, err)
	mcw.ns.Collection = singleColl
	singleDesc := &dynamodb.TableDescription{
		TableName: aws.String(singleColl),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("pid"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("pid"), KeyType: aws.String("HASH")},
		},
	}
	err = mcw.CreateTable(singleDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "create primary[true]")

	// enablesharding fails on a plain replica set
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeSharding
	mcw.ns = utils.NS{Database: db, Collection: "tbl_shard_fail"}
	shardDesc := legacyTableDesc("tbl_shard_fail")
	shardDesc.GlobalSecondaryIndexes = nil
	err = mcw.CreateTable(shardDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "enable sharding failed")
}

func TestCommunityWriterMockErrorBranches(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.ConvertId = "pre"
	conf.Options.FullExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorUpsert = false

	dupResp := mtest.CreateWriteErrorsResponse(mtest.WriteError{Index: 0, Code: 11000, Message: "duplicate key error"})
	badResp := mtest.CreateWriteErrorsResponse(mtest.WriteError{Index: 0, Code: 2, Message: "bad value"})
	doc := map[string]interface{}{"pre_id": "A", "sort": "1", "value": "data"}
	docs := []interface{}{doc}
	keys := []interface{}{bson2.M{"pre_id": "A", "sort": "1"}}
	newWriter := func(mt *mtest.T) *MongoCommunityWriter {
		return &MongoCommunityWriter{
			ns:           utils.NS{Database: "sample", Collection: "items"},
			conn:         &utils.MongoCommunityConn{Client: mt.Client},
			upsertOption: options.Replace().SetUpsert(true),
			primaryIndexes: []*dynamodb.KeySchemaElement{
				{AttributeName: aws.String("_id")},
				{AttributeName: aws.String("sort")},
			},
		}
	}

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	mt.Run("duplicate with insert_on_dup_update disabled fails", func(mt *mtest.T) {
		conf.Options.FullExecutorInsertOnDupUpdate = false
		defer func() { conf.Options.FullExecutorInsertOnDupUpdate = true }()
		mt.AddMockResponses(dupResp)
		err := newWriter(mt).WriteBulk(docs)
		assert.True(mt, mongo.IsDuplicateKeyError(err), "expected duplicate key error, got %v", err)
	})
	mt.Run("duplicate without primary index metadata fails", func(mt *mtest.T) {
		w := newWriter(mt)
		w.primaryIndexes = nil
		mt.AddMockResponses(dupResp)
		err := w.WriteBulk(docs)
		assert.True(mt, mongo.IsDuplicateKeyError(err), "expected duplicate key error, got %v", err)
	})
	mt.Run("unsupported replacement document type fails", func(mt *mtest.T) {
		mt.AddMockResponses(dupResp)
		err := newWriter(mt).WriteBulk([]interface{}{bson2.D{{Key: "pre_id", Value: "A"}}})
		assert.Error(mt, err)
		assert.Contains(mt, err.Error(), "unsupported document type")
	})
	mt.Run("duplicate primary key after id conversion fails", func(mt *mtest.T) {
		w := newWriter(mt)
		w.primaryIndexes = []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("_id")},
			{AttributeName: aws.String("_id")},
		}
		mt.AddMockResponses(dupResp)
		err := w.WriteBulk([]interface{}{map[string]interface{}{"pre_id": "A"}})
		assert.Error(mt, err)
		assert.Contains(mt, err.Error(), "duplicate primary key")
	})
	mt.Run("non-duplicate bulk write error is returned", func(mt *mtest.T) {
		mt.AddMockResponses(badResp)
		err := newWriter(mt).WriteBulk(docs)
		assert.Error(mt, err)
		assert.Contains(mt, err.Error(), "insert docs")
	})
	mt.Run("delete error is returned", func(mt *mtest.T) {
		mt.AddMockResponses(badResp)
		err := newWriter(mt).Delete(keys)
		assert.Error(mt, err)
	})
	mt.Run("update error is returned", func(mt *mtest.T) {
		mt.AddMockResponses(badResp)
		err := newWriter(mt).Update(docs, keys)
		assert.Error(mt, err)
	})
}

func TestCommunityWriterShardingBranches(t *testing.T) {
	shardURL := writerShardingURL()
	conn, err := utils.NewMongoCommunityConn(shardURL, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("mongos fixture not reachable at %s: %v", shardURL, err)
	}
	defer conn.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeSharding
	conf.Options.ConvertType = utils.ConvertTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true

	// success path
	okDB := fmt.Sprintf("test_comm_shard_ok_%d", time.Now().UnixNano())
	conf.Options.Id = okDB
	defer conn.Client.Database(okDB).Drop(context.Background())
	mcw := NewMongoCommunityWriter(utils.TargetTypeMongo, shardURL,
		utils.NS{Database: okDB, Collection: "tbl"})
	assert.NotNil(t, mcw)
	if mcw == nil {
		return
	}
	assert.NoError(t, mcw.CreateTable(legacyTableDesc("tbl")))
	mcw.Close()

	// shardCollection failure: pre-existing unique index blocks sharding
	failDB := fmt.Sprintf("test_comm_shard_fail_%d", time.Now().UnixNano())
	conf.Options.Id = failDB
	defer conn.Client.Database(failDB).Drop(context.Background())
	coll := conn.Client.Database(failDB).Collection("tbl")
	_, err = coll.InsertOne(context.Background(), bson2.M{"u": "1", "pid": "p", "sid": "s"})
	assert.NoError(t, err)
	_, err = coll.Indexes().CreateOne(context.Background(), mongo.IndexModel{
		Keys:    bson2.D{{Key: "u", Value: 1}},
		Options: options.Index().SetName("u_1").SetUnique(true),
	})
	assert.NoError(t, err)
	failMW := NewMongoCommunityWriter(utils.TargetTypeMongo, shardURL,
		utils.NS{Database: failDB, Collection: "tbl"})
	assert.NotNil(t, failMW)
	if failMW == nil {
		return
	}
	failDesc := legacyTableDesc("tbl")
	failDesc.GlobalSecondaryIndexes = nil
	err = failMW.CreateTable(failDesc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "shard collection")
	failMW.Close()
}

func TestCommunityShardingAlreadyEnabledMock(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeSharding
	conf.Options.ConvertType = utils.ConvertTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.Id = "sample"

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("enable sharding already enabled warning continues", func(mt *mtest.T) {
		mcw := &MongoCommunityWriter{
			ns:   utils.NS{Database: "sample", Collection: "items"},
			conn: &utils.MongoCommunityConn{Client: mt.Client},
		}
		desc := &dynamodb.TableDescription{
			TableName: aws.String("items"),
			AttributeDefinitions: []*dynamodb.AttributeDefinition{
				{AttributeName: aws.String("pid"), AttributeType: aws.String("S")},
			},
			KeySchema: []*dynamodb.KeySchemaElement{
				{AttributeName: aws.String("pid"), KeyType: aws.String("HASH")},
			},
		}
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(),
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 2, Message: "sharding already enabled for database"}),
			mtest.CreateSuccessResponse(),
		)
		if err := mcw.CreateTable(desc); err != nil {
			mt.Fatalf("expected already-enabled sharding warning to be tolerated, got %v", err)
		}
	})
}
