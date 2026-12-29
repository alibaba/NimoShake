package full_sync

import (
	"context"
	"fmt"
	"math/big"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	LOG "nimo-shake/third_party/log4go"
)

type scanItem = map[string]*dynamodb.AttributeValue

type pageState struct {
	Scope   string
	Table   string
	Segment int64
	Key     scanItem
	Rows    uint64
	Done    bool
}

func (p pageState) path(dir string) string {
	return filepath.Join(dir, fmt.Sprintf("%s-%d.json", recovery.ID(p.Table), p.Segment))
}

func readPage(path string, expected pageState) (pageState, error) {
	var p pageState
	if recovery.Read(path, &p) != nil || p.Scope != expected.Scope || p.Table != expected.Table || p.Segment != expected.Segment ||
		(p.Done && len(p.Key) != 0) || (!p.Done && p.Rows > 0 && len(p.Key) == 0) {
		return p, fmt.Errorf("missing or invalid checkpoint for %s segment %d", expected.Table, expected.Segment)
	}
	return p, nil
}

// Only advance after every batch of a page was acknowledged. A crash between
// the last MongoDB write and the atomic rename replays the whole page.
func (p *pageState) commit(path string, out *dynamodb.ScanOutput, filtered bool, write func([]scanItem) error) error {
	if out == nil || out.Count == nil || *out.Count != int64(len(out.Items)) || out.ScannedCount == nil ||
		*out.ScannedCount < *out.Count || (!filtered && *out.ScannedCount != *out.Count) ||
		(len(out.LastEvaluatedKey) != 0 && reflect.DeepEqual(p.Key, out.LastEvaluatedKey)) {
		return fmt.Errorf("incomplete or non-advancing scan page")
	}
	if err := write(out.Items); err != nil {
		return err
	}
	next := *p
	next.Key = out.LastEvaluatedKey
	next.Done = len(next.Key) == 0
	next.Rows += uint64(len(out.Items))
	if _, err := recovery.Save(path, next); err != nil {
		return err
	}
	*p = next
	return nil
}

// Older mchange versions decode numbers to float64. Never use a rounded
// partition or sort key as an upsert selector.
func replacement(item scanItem, keys []*dynamodb.KeySchemaElement) (mongo.WriteModel, error) {
	names := map[string]bool{}
	for name := range item {
		k := conf.ConvertIdFunc(name)
		if names[k] || strings.HasPrefix(k, "$") || (k == "_id" && conf.Options.ConvertId == "") {
			return nil, fmt.Errorf("ambiguous or unsupported document field, check convert._id")
		}
		names[k] = true
	}
	data, err := new(protocol.MTypeConverter).Run(item)
	if err != nil {
		return nil, err
	}
	document := data.(protocol.RawData).Data.(map[string]interface{})
	selector := bson.M{}
	for _, key := range keys {
		name := *key.AttributeName
		k := conf.ConvertIdFunc(name)
		v := document[k]
		if item[name] == nil || v == nil || selector[k] != nil {
			return nil, fmt.Errorf("incomplete primary key")
		}
		if n, ok := v.(float64); ok {
			exact, valid := new(big.Rat).SetString(aws.StringValue(item[name].N))
			asFloat := new(big.Rat).SetFloat64(n)
			if !valid || asFloat == nil || exact.Cmp(asFloat) != 0 {
				return nil, fmt.Errorf("lossy numeric key conversion")
			}
		}
		selector[k] = v
	}
	if len(selector) == 0 {
		return nil, fmt.Errorf("empty primary key")
	}
	return mongo.NewReplaceOneModel().SetFilter(selector).SetReplacement(document).SetUpsert(true), nil
}

func writePage(ctx context.Context, coll *mongo.Collection, keys []*dynamodb.KeySchemaElement, items []scanItem) error {
	limit := int(conf.Options.FullDocumentWriteBatch)
	for len(items) > 0 {
		if limit > len(items) {
			limit = len(items)
		}
		models := make([]mongo.WriteModel, limit)
		for i, item := range items[:limit] {
			m, err := replacement(item, keys)
			if err != nil {
				return err
			}
			models[i] = m
		}
		result, err := coll.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(true))
		if err != nil {
			// A duplicate key error can contain the complete application key.
			if mongo.IsDuplicateKeyError(err) {
				return fmt.Errorf("duplicate key during page replacement")
			}
			return fmt.Errorf("page replacement failed (%T)", err)
		}
		if result == nil || result.MatchedCount+result.UpsertedCount != int64(limit) {
			return fmt.Errorf("incomplete page write")
		}
		items = items[limit:]
	}
	return nil
}

type scanRequest func(context.Context, *dynamodb.ScanInput) (*dynamodb.ScanOutput, error)

func copySegment(ctx context.Context, scan scanRequest, coll *mongo.Collection, t *dynamodb.TableDescription,
	expected pageState, limit <-chan time.Time) error {
	o := conf.Options
	path := expected.path(o.FullResumeDir)
	p, err := readPage(path, expected)
	if err != nil {
		return err
	}
	input := &dynamodb.ScanInput{
		TableName:      t.TableName,
		TotalSegments:  aws.Int64(int64(o.FullReadConcurrency)),
		Segment:        aws.Int64(p.Segment),
		ConsistentRead: aws.Bool(true),
		Limit:          aws.Int64(o.QpsFullBatchNum),
	}
	if o.FullFilterExpression != "" {
		input.FilterExpression = aws.String(o.FullFilterExpression)
		input.ExpressionAttributeValues = utils.ParseAttributes(o.FullFilterAttributeValues)
	}
	write := func(items []scanItem) error { return writePage(ctx, coll, t.KeySchema, items) }
	for !p.Done {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-limit:
		}
		input.ExclusiveStartKey = p.Key
		out, err := scan(ctx, input)
		if err != nil {
			return fmt.Errorf("scan of segment %d failed (%T)", p.Segment, err)
		}
		if err := p.commit(path, out, input.FilterExpression != nil, write); err != nil {
			return err
		}
	}
	LOG.Info("finished %s segment %d, %d rows", p.Table, p.Segment, p.Rows)
	return nil
}

func copyTable(scan scanRequest, coll *mongo.Collection, t *dynamodb.TableDescription, scope string) error {
	o := conf.Options
	tasks := make(chan int64, o.FullReadConcurrency)
	for i := int64(0); i < int64(o.FullReadConcurrency); i++ {
		tasks <- i
	}
	close(tasks)

	interval := time.Second / time.Duration(o.QpsFull)
	if interval < time.Nanosecond {
		interval = time.Nanosecond
	}
	limiter := time.NewTicker(interval)
	defer limiter.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	workers := o.FullReadConcurrency
	if workers > o.FullDocumentConcurrency {
		workers = o.FullDocumentConcurrency
	}
	results := make(chan error, workers)
	for i := uint(0); i < workers; i++ {
		go func() {
			for n := range tasks {
				expected := pageState{Scope: scope, Table: *t.TableName, Segment: n}
				if err := copySegment(ctx, scan, coll, t, expected, limiter.C); err != nil {
					results <- err
					return
				}
			}
			results <- nil
		}()
	}
	var first error
	for i := uint(0); i < workers; i++ {
		if err := <-results; err != nil && first == nil {
			first = err
			cancel()
		}
	}
	return first
}
