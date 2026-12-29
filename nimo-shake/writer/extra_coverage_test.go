package writer

import (
	"context"
	"fmt"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/stretchr/testify/assert"
	mbson "github.com/vinllen/mgo/bson"
	bson2 "go.mongodb.org/mongo-driver/bson"
)

func TestCommunityFetchKey(t *testing.T) {
	old := conf.Options.ConvertType
	defer func() { conf.Options.ConvertType = old }()
	mcw := &MongoCommunityWriter{}
	for _, tp := range []string{utils.ConvertTypeChange, utils.ConvertMTypeChange, utils.ConvertTypeSame} {
		conf.Options.ConvertType = tp
		assert.Equal(t, "k", mcw.fetchKey("k", "S"))
	}
	conf.Options.ConvertType = utils.ConvertTypeRaw
	assert.Equal(t, "k.S", mcw.fetchKey("k", "S"))
	conf.Options.ConvertType = "other"
	assert.Equal(t, "", mcw.fetchKey("k", "S"))
}

func TestCommunityNewWriterError(t *testing.T) {
	w := NewMongoCommunityWriter(utils.TargetTypeMongo, "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200",
		utils.NS{Database: "db", Collection: "c"})
	assert.Nil(t, w)
}

func TestCommunityDeleteAndUserIndex(t *testing.T) {
	conn, err := utils.NewMongoCommunityConn(legacyMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	db := fmt.Sprintf("test_cov_writer_%d", time.Now().UnixNano())
	defer conn.Client.Database(db).Drop(context.Background())
	conf.Options.Id = db
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true

	ns := utils.NS{Database: db, Collection: "tbl"}
	mcw := NewMongoCommunityWriter(utils.TargetTypeMongo, legacyMongoURL(), ns)
	assert.NotNil(t, mcw)
	defer mcw.Close()

	// deleting from a missing collection is ignored (ns not found)
	assert.NoError(t, mcw.Delete([]interface{}{bson2.M{"pid": "x"}}))

	// create primary + user indexes
	desc := legacyTableDesc("tbl")
	assert.NoError(t, mcw.CreateTable(desc))
	idx, err := conn.Client.Database(db).Collection("tbl").Indexes().List(context.Background())
	assert.NoError(t, err)
	var names []string
	for idx.Next(context.Background()) {
		var m bson2.M
		assert.NoError(t, idx.Decode(&m))
		names = append(names, m["name"].(string))
	}
	assert.Contains(t, names, "pid_1_sid_1")
	assert.Contains(t, names, "pid_1")

	// insert then delete a real document
	coll := conn.Client.Database(db).Collection("tbl")
	_, err = coll.InsertOne(context.Background(), bson2.M{"pid": "1", "sid": "a"})
	assert.NoError(t, err)
	assert.NoError(t, mcw.Delete([]interface{}{bson2.M{"pid": "1", "sid": "a"}}))
	n, err := coll.CountDocuments(context.Background(), bson2.M{})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

func TestLegacyPassTableDescAndDelete(t *testing.T) {
	conn, err := utils.NewMongoCommunityConn(legacyMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()
	old := conf.Options
	defer func() { conf.Options = old }()
	db := fmt.Sprintf("test_cov_legacy_%d", time.Now().UnixNano())
	defer conn.Client.Database(db).Drop(context.Background())
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	conf.Options.ConvertType = utils.ConvertTypeChange

	mw := NewMongoWriter("legacy", legacyMongoURL(), utils.NS{Database: db, Collection: "tbl"})
	assert.NotNil(t, mw)
	defer mw.Close()
	mw.PassTableDesc(legacyTableDesc("tbl"))
	assert.Len(t, mw.primaryIndexes, 2)

	// delete from missing collection is ignored
	assert.NoError(t, mw.Delete([]interface{}{mbson.M{"pid": "x"}}))
}
