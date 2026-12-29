package checkpoint

import (
	"fmt"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

// IndexShards validates the inventory before tree construction. Parent checks
// must wait for the last DescribeStream page: children can arrive first.
func IndexShards(shards []*dynamodbstreams.Shard) (map[string]*dynamodbstreams.Shard, error) {
	index := make(map[string]*dynamodbstreams.Shard, len(shards))
	for _, shard := range shards {
		if shard == nil || aws.StringValue(shard.ShardId) == "" || shard.SequenceNumberRange == nil ||
			aws.StringValue(shard.SequenceNumberRange.StartingSequenceNumber) == "" || index[*shard.ShardId] != nil {
			return nil, fmt.Errorf("incomplete stream inventory")
		}
		if shard.ParentShardId != nil && (*shard.ParentShardId == "" || *shard.ParentShardId == *shard.ShardId) {
			return nil, fmt.Errorf("invalid parent for shard %s", *shard.ShardId)
		}
		index[*shard.ShardId] = shard
	}
	return index, nil
}

// Only the initial inventory is evidence that an absent parent predates
// the full copy. Persist one terminal record even if several children refer
// to that parent. Never infer this from a later discovery or a restart.
func recordBaselineParents(w Writer, table, arn string, inventory map[string]*dynamodbstreams.Shard) error {
	recorded := make(map[string]bool)
	for _, shard := range inventory {
		parent := aws.StringValue(shard.ParentShardId)
		if parent == "" || inventory[parent] != nil || recorded[parent] {
			continue
		}
		cp := &Checkpoint{ShardId: parent, StreamArn: arn, Status: StatusNoNeedProcess}
		if err := w.Insert(cp, table); err != nil {
			return fmt.Errorf("record baseline parent %s for %s: %w", parent, table, err)
		}
		recorded[parent] = true
	}
	return nil
}

// CheckParents runs before resume and before dispatch. A visible parent can
// still be processed. An absent one needs durable evidence of completion.
func CheckParents(arn string, inventory map[string]*dynamodbstreams.Shard, saved map[string]*Checkpoint) error {
	for id, cp := range saved {
		if cp == nil || cp.StreamArn != "" && cp.StreamArn != arn {
			return fmt.Errorf("invalid checkpoint or stream mismatch for shard %s", id)
		}
	}
	for id, shard := range inventory {
		parent := aws.StringValue(shard.ParentShardId)
		if parent == "" || inventory[parent] != nil {
			continue
		}
		cp := saved[parent]
		if cp == nil || cp.ShardId != parent || !IsStatusNoNeedProcess(cp.Status) {
			return fmt.Errorf("retention gap: shard %s has unavailable parent %s without a completed or pre-baseline checkpoint", id, parent)
		}
	}
	return nil
}
