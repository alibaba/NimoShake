package incr_sync

import (
	"fmt"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
)

func shardKey(shard *utils.ShardNode) string {
	return shard.ShardArn + "/" + shard.Table + "/" + *shard.Shard.ShardId
}

func claimShard(shard *utils.ShardNode) bool {
	key := shardKey(shard)
	GlobalShardLock.Lock()
	defer GlobalShardLock.Unlock()
	if GlobalShardMap[key] != 0 {
		return false
	}
	GlobalShardMap[key] = 1
	return true
}

func (d *Dispatcher) persist(fields map[string]interface{}) error {
	var err error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			time.Sleep((50 * time.Millisecond) << uint(attempt-1))
		}
		err = d.ckptWriter.UpdateWithSet(*d.shard.Shard.ShardId, fields, d.ns.Collection)
		// Never convert an ambiguous journal checkpoint into a successful
		// no-op retry. Resume from the durable position with the page intact.
		if err == nil || d.log != nil {
			return err
		}
	}
	return err
}

// Only the executor owns this position. Never save the temporary read
// iterator, including on empty polls while the first write is in flight.
func (d *Dispatcher) commit(n *ExecuteNode) error {
	if !after(n.lastSequenceNumber, d.checkpointPosition) {
		return fmt.Errorf("non-increasing stream sequence")
	}
	fields := map[string]interface{}{
		checkpoint.FieldSeqNum:          n.lastSequenceNumber,
		checkpoint.FieldIteratorType:    checkpoint.IteratorTypeAtSequence,
		checkpoint.FieldShardIt:         "",
		checkpoint.FieldTimestamp:       time.Now().Format(utils.GolangSecurityTime),
		checkpoint.FieldApproximateTime: n.approximateCreationDateTime,
	}
	if err := d.persist(fields); err != nil {
		return err
	}
	d.checkpointPosition = n.lastSequenceNumber
	d.metric.AddCheckpoint(1)
	if d.log != nil {
		return d.log.ack(n.lastSequenceNumber)
	}
	return nil
}

// EOF at the reader is insufficient: child shards may proceed only after
// the executor has drained its queue and the final status is durable.
func (d *Dispatcher) finishShard() error {
	if err := d.persist(map[string]interface{}{checkpoint.FieldStatus: checkpoint.StatusDone}); err != nil {
		return err
	}
	GlobalShardLock.Lock()
	GlobalShardMap[shardKey(d.shard)] = 2
	GlobalShardLock.Unlock()
	GlobalFetcherLock.Lock()
	GlobalFetcherMoreFlag[d.ns.Collection]++
	GlobalFetcherLock.Unlock()
	return nil
}
