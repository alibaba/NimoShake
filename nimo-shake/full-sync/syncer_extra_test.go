package full_sync

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/writer"

	"github.com/stretchr/testify/assert"
	bson2 "go.mongodb.org/mongo-driver/bson"
)

func TestCheckEmptyTargetAndExists(t *testing.T) {
	_, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	w := writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress,
		utils.NS{Database: conf.Options.Id, Collection: "tbl1"}, conf.Options.LogLevel)
	assert.NotNil(t, w)
	defer w.Close()
	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
	coll := conn.Client.Database(conf.Options.Id).Collection("tbl1")

	// empty target is fine
	conf.Options.TargetDBExist = ""
	assert.NoError(t, CheckEmptyTarget([]string{"tbl1"}, w))

	// existing collection with no action -> error
	_, err = coll.InsertOne(context.Background(), bson2.M{"id": "1"})
	assert.NoError(t, err)
	assert.Error(t, CheckEmptyTarget([]string{"tbl1"}, w))

	// drop removes it
	conf.Options.TargetDBExist = utils.TargetDBExistDrop
	assert.NoError(t, checkTableExists([]string{"tbl1"}, w))
	n, err := coll.CountDocuments(context.Background(), bson2.M{})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)

	// rename moves it aside
	_, err = coll.InsertOne(context.Background(), bson2.M{"id": "2"})
	assert.NoError(t, err)
	conf.Options.TargetDBExist = utils.TargetDBExistRename
	assert.NoError(t, checkTableExists([]string{"tbl1"}, w))
	names, err := conn.Client.Database(conf.Options.Id).ListCollectionNames(context.Background(), bson2.M{})
	assert.NoError(t, err)
	renamed := false
	for _, name := range names {
		if strings.HasPrefix(name, "tbl1_") {
			renamed = true
		}
	}
	assert.True(t, renamed)

	// CheckEmptyTarget is a no-op when an explicit action is configured
	conf.Options.TargetDBExist = utils.TargetDBExistDrop
	assert.NoError(t, CheckEmptyTarget([]string{"tbl1"}, w))
}

func TestCheckTableExistsProxy(t *testing.T) {
	// DynamoProxyWriter relies on the AWS default credential chain.
	for _, kv := range [][2]string{{"AWS_ACCESS_KEY_ID", "ak"}, {"AWS_SECRET_ACCESS_KEY", "sk"}, {"AWS_EC2_METADATA_DISABLED", "true"}} {
		old, had := os.LookupEnv(kv[0])
		assert.NoError(t, os.Setenv(kv[0], kv[1]))
		if had {
			defer os.Setenv(kv[0], old)
		} else {
			defer os.Unsetenv(kv[0])
		}
	}
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: fsTableDesc("tbl1", 0)}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()

	old := conf.Options.TargetType
	defer func() { conf.Options.TargetType = old }()
	conf.Options.TargetType = utils.TargetTypeAliyunDynamoProxy
	w := writer.NewDynamoProxyWriter("proxy", srv.URL, utils.NS{Database: conf.Options.Id, Collection: "tbl1"}, "info")
	assert.NotNil(t, w)

	conf.Options.TargetDBExist = ""
	assert.Error(t, checkTableExists([]string{"tbl1"}, w))

	conf.Options.TargetDBExist = utils.TargetDBExistDrop
	assert.NoError(t, checkTableExists([]string{"tbl1"}, w))
	assert.Equal(t, 1, f.calls["DeleteTable"])
}

func TestNewTableSyncerPaths(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: fsTableDesc("tbl1", 1)}

	// missing source table
	assert.Nil(t, NewTableSyncer(0, "absent", utils.NewCollectionMetric()))

	// invalid converter
	old := conf.Options.ConvertType
	conf.Options.ConvertType = "bad"
	assert.Nil(t, NewTableSyncer(0, "tbl1", utils.NewCollectionMetric()))
	conf.Options.ConvertType = old

	ts := NewTableSyncer(0, "tbl1", utils.NewCollectionMetric())
	assert.NotNil(t, ts)
	assert.Contains(t, ts.String(), "tbl1")
	assert.Equal(t, uint64(1), ts.count())
	ts.Close()
}
