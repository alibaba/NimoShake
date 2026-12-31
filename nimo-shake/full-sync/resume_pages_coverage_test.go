package full_sync

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	conf "nimo-shake/configure"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestReplacementErrors(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = resumeOptions(t)
	keys := []*dynamodb.KeySchemaElement{{AttributeName: aws.String("id")}}

	for _, tc := range []struct {
		name string
		conv string
		item scanItem
		keys []*dynamodb.KeySchemaElement
	}{
		{
			name: "colliding mapped names",
			conv: "pre",
			item: scanItem{"_id": {S: aws.String("1")}, "pre_id": {S: aws.String("2")}},
			keys: keys,
		},
		{
			name: "dollar prefixed field",
			conv: "pre",
			item: scanItem{"id": {S: aws.String("1")}, "$bad": {S: aws.String("2")}},
			keys: keys,
		},
		{
			name: "dollar id without convert prefix",
			conv: "",
			item: scanItem{"_id": {S: aws.String("1")}},
			keys: keys,
		},
		{
			name: "conversion error",
			conv: "pre",
			item: scanItem{"id": {S: aws.String("1")}, "bad": {}},
			keys: keys,
		},
		{
			name: "empty primary key",
			conv: "pre",
			item: scanItem{"id": {S: aws.String("1")}},
			keys: []*dynamodb.KeySchemaElement{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf.Options.ConvertId = tc.conv
			_, err := replacement(tc.item, tc.keys)
			assert.Error(t, err)
		})
	}
}

func TestWritePageReplacementError(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = resumeOptions(t)
	conf.Options.ConvertId = "pre"
	conf.Options.FullDocumentWriteBatch = 10

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("replacement failure aborts page write", func(mt *mtest.T) {
		keys := []*dynamodb.KeySchemaElement{{AttributeName: aws.String("id")}}
		err := writePage(context.Background(), mt.Coll, keys, []scanItem{{"bad": {}}})
		assert.Error(mt, err)
	})
}

func TestCopySegmentErrors(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	o := resumeOptions(t)
	o.FullReadConcurrency = 1
	o.FullResumeDir = filepath.Join(t.TempDir(), "state")
	conf.Options = o
	assert.NoError(t, recovery.Private(o.FullResumeDir))
	table := &dynamodb.TableDescription{
		TableName: aws.String("orders"),
		KeySchema: []*dynamodb.KeySchemaElement{{AttributeName: aws.String("id")}},
	}

	// Missing checkpoint file.
	expected := pageState{Scope: "scope", Table: "orders", Segment: 0}
	err := copySegment(context.Background(), nil, nil, table, expected, nil)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "missing or invalid checkpoint")
	}

	// Valid pending checkpoint.
	p := pageState{Scope: expected.Scope, Table: expected.Table, Segment: expected.Segment}
	_, err = recovery.Save(p.path(o.FullResumeDir), p)
	assert.NoError(t, err)

	// Canceled context before scanning.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = copySegment(ctx, nil, nil, table, expected, make(chan time.Time))
	assert.Equal(t, context.Canceled, err)

	// Scan failure.
	limit := make(chan time.Time, 1)
	limit <- time.Now()
	scanErr := assert.AnError
	scan := func(context.Context, *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
		return nil, scanErr
	}
	err = copySegment(context.Background(), scan, nil, table, expected, limit)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "scan of segment 0 failed")
	}
}

func TestCopyTableWorkerAndIntervalLimits(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	o := resumeOptions(t)
	o.FullResumeDir = filepath.Join(t.TempDir(), "state")
	o.FullReadConcurrency = 2
	o.FullDocumentConcurrency = 1
	o.QpsFull = 2000000000
	conf.Options = o
	assert.NoError(t, recovery.Private(o.FullResumeDir))

	table := &dynamodb.TableDescription{
		TableName: aws.String("orders"),
		KeySchema: []*dynamodb.KeySchemaElement{{AttributeName: aws.String("id")}},
	}
	for n := int64(0); n < 2; n++ {
		p := pageState{Scope: "scope", Table: "orders", Segment: n, Done: true}
		_, err := recovery.Save(p.path(o.FullResumeDir), p)
		assert.NoError(t, err)
	}
	err := copyTable(nil, nil, table, "scope")
	assert.NoError(t, err)
}
