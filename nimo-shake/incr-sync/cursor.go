package incr_sync

import (
	"fmt"
	"time"

	"nimo-shake/checkpoint"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

// Position points to the last page accepted by the pipeline. A read cursor
// may only be used in-process or when backed by a durable journal.
type cursor struct {
	kind, sequence string
	exact          bool
}

func resumeCursor(cp *checkpoint.Checkpoint, journalHigh string) (cursor, error) {
	c := cursor{kind: checkpoint.IteratorTypeAfterSequence, sequence: cp.SequenceNumber}
	if journalHigh != "" {
		c.sequence = journalHigh
	} else {
		switch cp.IteratorType {
		case checkpoint.IteratorTypeLatest, checkpoint.IteratorTypeTrimHorizon:
			// The initial record has not been applied. Starting at the oldest
			// *available* record could hide a gap after retention expires.
			c.kind = checkpoint.IteratorTypeAtSequence
			c.exact = cp.IteratorType == checkpoint.IteratorTypeLatest && cp.ApproximateTime != ""
		case checkpoint.IteratorTypeAtSequence, checkpoint.IteratorTypeAfterSequence:
			// Both markers denote an applied record in the checkpoint store.
		default:
			return cursor{}, fmt.Errorf("unrecognized checkpoint iterator type")
		}
	}
	if c.sequence == "" {
		return cursor{}, fmt.Errorf("missing checkpoint sequence")
	}
	return c, nil
}

type streamReader interface {
	GetRecords(*streams.GetRecordsInput) (*streams.GetRecordsOutput, error)
	GetShardIterator(*streams.GetShardIteratorInput) (*streams.GetShardIteratorOutput, error)
}

func (d *Dispatcher) iterator(c cursor) (string, error) {
	if d.readSlots != nil {
		d.readSlots <- struct{}{}
		defer func() { <-d.readSlots }()
	}
	out, err := d.dynamoStreamSession.GetShardIterator(&streams.GetShardIteratorInput{
		StreamArn: aws.String(d.shard.ShardArn), ShardId: d.shard.Shard.ShardId,
		ShardIteratorType: &c.kind, SequenceNumber: &c.sequence,
	})
	if err != nil {
		return "", err
	}
	if out == nil || aws.StringValue(out.ShardIterator) == "" {
		return "", fmt.Errorf("no shard iterator")
	}
	return *out.ShardIterator, nil
}

func (d *Dispatcher) poll(next string, c cursor) (*streams.GetRecordsOutput, error) {
	for attempt := 0; ; attempt++ {
		if d.readSlots != nil {
			d.readSlots <- struct{}{}
		}
		out, err := d.dynamoStreamSession.GetRecords(&streams.GetRecordsInput{ShardIterator: &next, Limit: aws.Int64(conf.Options.QpsIncrBatchNum)})
		if d.readSlots != nil {
			<-d.readSlots
		}
		if err == nil {
			if out == nil {
				return nil, fmt.Errorf("empty GetRecords response")
			}
			return out, nil
		}
		ae, ok := err.(awserr.Error)
		if !ok || attempt >= 5 {
			return nil, err
		}
		switch ae.Code() {
		case streams.ErrCodeExpiredIteratorException:
			next, err = d.iterator(c)
			if err != nil {
				return nil, err
			}
		case streams.ErrCodeLimitExceededException, dynamodb.ErrCodeProvisionedThroughputExceededException,
			request.ErrCodeSerialization, request.ErrCodeRequestError, request.ErrCodeResponseTimeout,
			request.HandlerResponseTimeout, request.WaiterResourceNotReadyErrorCode, request.ErrCodeRead,
			dynamodb.ErrCodeInternalServerError:
			time.Sleep((250 * time.Millisecond) << uint(attempt))
		default:
			// Includes TrimmedDataAccessException. Never restart at LATEST.
			return nil, err
		}
	}
}
