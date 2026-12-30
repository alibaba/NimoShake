package checkpoint

import (
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestScopeIDStreamErrors(t *testing.T) {
	c := conf.Configuration{Id: "lab", TargetType: utils.TargetTypeAliyunDynamoProxy, TargetAddress: "local"}
	arn := aws.String("stream/t")
	for _, tc := range []struct {
		name    string
		streams map[string]*dynamodbstreams.Stream
	}{
		{"nil stream", map[string]*dynamodbstreams.Stream{"t": nil}},
		{"wrong table", map[string]*dynamodbstreams.Stream{"t": {TableName: aws.String("other"), StreamArn: arn}}},
		{"empty arn", map[string]*dynamodbstreams.Stream{"t": {TableName: aws.String("t"), StreamArn: aws.String("")}}},
	} {
		_, err := scopeID(c, []string{"t"}, tc.streams, nil)
		assert.Error(t, err, tc.name)
	}

	_, err := scopeID(c, nil, nil, nil)
	assert.Error(t, err)

	streams := map[string]*dynamodbstreams.Stream{
		"t": {TableName: aws.String("t"), StreamArn: arn},
	}
	a, err := scopeID(c, []string{"t"}, streams, nil)
	assert.NoError(t, err)
	c.TargetAddress = "remote"
	b, err := scopeID(c, []string{"t"}, streams, nil)
	assert.NoError(t, err)
	assert.NotEqual(t, a, b)
}

func TestScopeIDMongoMissingIdentity(t *testing.T) {
	c := conf.Configuration{Id: "lab", TargetType: utils.TargetTypeMongo}
	streams := map[string]*dynamodbstreams.Stream{
		"t": {TableName: aws.String("t"), StreamArn: aws.String("stream/t")},
	}
	if _, err := scopeID(c, []string{"t"}, streams, nil); err == nil {
		t.Fatal("accepted missing target collection identity")
	}
}

func TestCheckScopeMongoListError(t *testing.T) {
	prev := conf.Options
	defer func() { conf.Options = prev }()
	conf.Options = conf.Configuration{Id: "lab", TargetType: utils.TargetTypeMongo}

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("list specifications error", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "denied"}))
		tables := []string{"orders"}
		streams := map[string]*dynamodbstreams.Stream{
			"orders": {TableName: aws.String("orders"), StreamArn: aws.String("stream/orders")},
		}
		err := CheckScope(NewFileWriter(t.TempDir()), tables, streams, mt.Client, false)
		assert.Error(mt, err)
	})
}

func TestCheckScopeScopeIDError(t *testing.T) {
	prev := conf.Options
	defer func() { conf.Options = prev }()
	conf.Options = conf.Configuration{TargetType: utils.TargetTypeAliyunDynamoProxy}

	err := CheckScope(NewFileWriter(t.TempDir()), []string{"orders"},
		map[string]*dynamodbstreams.Stream{}, nil, false)
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "stream coverage differs")
	}
}

func TestCheckScopeMongoReadBranches(t *testing.T) {
	prev := conf.Options
	defer func() { conf.Options = prev }()
	conf.Options = conf.Configuration{TargetType: utils.TargetTypeAliyunDynamoProxy, TargetAddress: "local"}

	tables := []string{"orders"}
	streams := map[string]*dynamodbstreams.Stream{
		"orders": {TableName: aws.String("orders"), StreamArn: aws.String("stream/orders")},
	}
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("missing scope", func(mt *mtest.T) {
		w := &MongoWriter{
			address: "local",
			nconn:   &utils.MongoCommunityConn{Client: mt.Client},
			db:      "state",
		}
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "state.status_table", mtest.FirstBatch))
		err := CheckScope(w, tables, streams, nil, false)
		if assert.Error(mt, err) {
			assert.Contains(mt, err.Error(), "cannot read checkpoint scope")
		}
	})
	mt.Run("mismatched scope", func(mt *mtest.T) {
		w := &MongoWriter{
			address: "local",
			nconn:   &utils.MongoCommunityConn{Client: mt.Client},
			db:      "state",
		}
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "state.status_table", mtest.FirstBatch,
			bson.D{{Key: "_id", Value: scopeFile}, {Key: "scope", Value: "wrong"}},
		))
		err := CheckScope(w, tables, streams, nil, false)
		assert.EqualError(mt, err, "selected tables, streams, mapping, filter or destination changed")
	})
}
