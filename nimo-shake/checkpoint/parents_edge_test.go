package checkpoint

import (
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

func TestIndexShardsValidation(t *testing.T) {
	one := aws.String("1")
	shard := func(id, parent string, start *string) *dynamodbstreams.Shard {
		s := &dynamodbstreams.Shard{ShardId: aws.String(id)}
		if start != nil {
			s.SequenceNumberRange = &dynamodbstreams.SequenceNumberRange{StartingSequenceNumber: start}
		}
		if parent != "" {
			s.ParentShardId = aws.String(parent)
		}
		return s
	}
	for _, tc := range []struct {
		name   string
		shards []*dynamodbstreams.Shard
	}{
		{"nil shard", []*dynamodbstreams.Shard{nil}},
		{"empty shard id", []*dynamodbstreams.Shard{shard("", "", one)}},
		{"missing range", []*dynamodbstreams.Shard{shard("a", "", nil)}},
		{"empty starting sequence", []*dynamodbstreams.Shard{shard("a", "", aws.String(""))}},
		{"duplicate shard", []*dynamodbstreams.Shard{shard("a", "", one), shard("a", "", one)}},
		{"self parent", []*dynamodbstreams.Shard{shard("a", "a", one)}},
	} {
		_, err := IndexShards(tc.shards)
		assert.Error(t, err, tc.name)
	}

	emptyParent := shard("a", "", one)
	emptyParent.ParentShardId = aws.String("")
	_, err := IndexShards([]*dynamodbstreams.Shard{emptyParent})
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "invalid parent for shard a")
	}

	if _, err := IndexShards([]*dynamodbstreams.Shard{shard("a", "", one)}); err != nil {
		t.Fatalf("valid shard rejected: %v", err)
	}
}
