package incr_sync

import (
	"testing"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

func filterRecord(seq, event, before, after string) *dynamodbstreams.Record {
	image := func(n string) map[string]*dynamodb.AttributeValue {
		if n == "" {
			return nil
		}
		return map[string]*dynamodb.AttributeValue{"pk": {S: aws.String("a")}, "amount": {N: aws.String(n)}}
	}
	return &dynamodbstreams.Record{
		EventName: aws.String(event),
		Dynamodb: &dynamodbstreams.StreamRecord{
			StreamViewType: aws.String(dynamodbstreams.StreamViewTypeNewAndOldImages),
			SequenceNumber: &seq,
			Keys:           map[string]*dynamodb.AttributeValue{"pk": {S: aws.String("a")}},
			OldImage:       image(before), NewImage: image(after),
		},
	}
}

func TestFilteredEvent(t *testing.T) {
	match, err := utils.CompileFilter("amount > :n", "n```N```10")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ event, before, after, want string }{
		{EventInsert, "", "11", EventInsert},
		{EventInsert, "", "10", skipEvent},
		{EventMODIFY, "10", "11", EventInsert},
		{EventMODIFY, "11", "12", EventMODIFY},
		{EventMODIFY, "11", "10", EventRemove},
		{EventMODIFY, "10", "9", skipEvent},
		{EventRemove, "11", "", EventRemove},
		{EventRemove, "10", "", skipEvent},
	} {
		record := filterRecord("1", tc.event, tc.before, tc.after)
		if got, err := filteredEvent(record, match); err != nil || got != tc.want {
			t.Errorf("%+v: got %s, err %v", tc, got, err)
		}
	}
	for _, record := range []*dynamodbstreams.Record{
		filterRecord("1", EventMODIFY, "", "11"),
		filterRecord("2", EventMODIFY, "11", ""),
		filterRecord("3", EventRemove, "", ""),
		filterRecord("", EventInsert, "", "11"),
	} {
		if _, err := filteredEvent(record, match); err == nil {
			t.Fatal("accepted an incomplete record")
		}
	}
	record := filterRecord("1", EventInsert, "", "11")
	record.Dynamodb.StreamViewType = aws.String(dynamodbstreams.StreamViewTypeNewImage)
	if _, err := filteredEvent(record, match); err == nil {
		t.Fatal("accepted an incompatible stream")
	}
	if got, err := filteredEvent(record, nil); err != nil || got != EventInsert {
		t.Fatal("unfiltered stream changed", err)
	}
}

type filterCheckpoint struct{ checkpoint.Writer }

func (filterCheckpoint) UpdateWithSet(string, map[string]interface{}, string) error { return nil }

type filterWriter struct {
	writer.Writer
	writes string
}

func (w *filterWriter) Insert([]interface{}, []interface{}) error { w.writes += "I"; return nil }
func (w *filterWriter) Delete([]interface{}) error                { w.writes += "D"; return nil }
func (w *filterWriter) Close()                                    {}

func TestFilteredBatcherCheckpoint(t *testing.T) {
	saved := conf.Options
	defer func() { conf.Options = saved }()
	conf.Options = conf.Configuration{FullFilterExpression: "amount > :n", FullFilterAttributeValues: "n```N```10"}
	d := &Dispatcher{
		shard:        &utils.ShardNode{Shard: &dynamodbstreams.Shard{ShardId: aws.String("shard")}},
		batchChan:    make(chan *dynamodbstreams.Record, 4),
		executorChan: make(chan *ExecuteNode, 4),
		converter:    new(protocol.RawConverter),
		targetWriter: new(writer.MongoCommunityWriter),
		ckptWriter:   filterCheckpoint{},
		metric:       new(utils.ReplicationMetric),
	}
	d.batchChan <- filterRecord("1", EventMODIFY, "10", "11")
	d.batchChan <- filterRecord("2", EventMODIFY, "11", "10")
	d.batchChan <- filterRecord("3", EventMODIFY, "10", "8")
	d.batchChan <- filterRecord("4", EventRemove, "8", "")
	close(d.batchChan)
	d.batcher()
	target := &filterWriter{}
	d.targetWriter = target
	d.executor()
	if target.writes != "ID" || d.metric.Success() != 2 || d.metric.OplogFilter.Value != 2 || d.checkpointPosition != "4" {
		t.Fatalf("writes=%q success=%d filtered=%d checkpoint=%s", target.writes, d.metric.Success(), d.metric.OplogFilter.Value, d.checkpointPosition)
	}
}
