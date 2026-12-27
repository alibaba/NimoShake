package strict

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	utils "nimo-shake/common"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type source interface {
	DescribeTable(*dynamodb.DescribeTableInput) (*dynamodb.DescribeTableOutput, error)
	DescribeTimeToLive(*dynamodb.DescribeTimeToLiveInput) (*dynamodb.DescribeTimeToLiveOutput, error)
	Scan(*dynamodb.ScanInput) (*dynamodb.ScanOutput, error)
	GetItem(*dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error)
}

type target interface {
	indexes() ([]index, error)
	lookup(bson.M) (bson.M, error)
	each(func(bson.M) error) error
}

type mongoTable struct{ *mongo.Collection }

func (m mongoTable) indexes() ([]index, error) {
	ctx := context.Background()
	cur, err := m.Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var list []index
	err = cur.All(ctx, &list)
	return list, err
}

func (m mongoTable) lookup(selector bson.M) (bson.M, error) {
	var doc bson.M
	opt := options.FindOne().SetCollation(&options.Collation{Locale: "simple"})
	err := m.FindOne(context.Background(), selector, opt).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	return doc, err
}

func (m mongoTable) each(visit func(bson.M) error) error {
	ctx := context.Background()
	cursor, err := m.Find(ctx, bson.M{})
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			return err
		}
		if err := visit(doc); err != nil {
			return err
		}
	}
	return cursor.Err()
}

type report struct {
	Table                            string
	Scanned, Selected, Target        int64
	MissingTarget, MissingSource     int64
	ForwardMismatch, ReverseMismatch int64
	Schema                           assessment
}

func (r report) exit(previous int) int {
	switch {
	case previous == different || r.Selected != r.Target || r.MissingTarget+r.MissingSource+r.ForwardMismatch+r.ReverseMismatch > 0:
		return different
	case previous == review || r.Selected == 0 || r.Schema.needsReview():
		return review
	default:
		return clean
	}
}

func verify(src source, dst target, c config, table string, wait func()) (report, error) {
	result := report{Table: table}
	name := aws.String(table)
	out, err := src.DescribeTable(&dynamodb.DescribeTableInput{TableName: name})
	if err != nil || out == nil || out.Table == nil || aws.StringValue(out.Table.TableStatus) != "ACTIVE" {
		return result, fmt.Errorf("source table unavailable")
	}
	ttl, err := src.DescribeTimeToLive(&dynamodb.DescribeTimeToLiveInput{TableName: name})
	if err != nil || ttl == nil || ttl.TimeToLiveDescription == nil || aws.StringValue(ttl.TimeToLiveDescription.TimeToLiveStatus) == "" {
		return result, fmt.Errorf("cannot determine source TTL")
	}
	indexes, err := dst.indexes()
	if err != nil || len(indexes) == 0 {
		return result, fmt.Errorf("target collection or indexes unavailable")
	}
	keys, err := keyNames(out.Table.KeySchema)
	if err != nil {
		return result, err
	}
	result.Schema = assess(c, out.Table, keys, aws.StringValue(ttl.TimeToLiveDescription.TimeToLiveStatus), indexes)
	scan := &dynamodb.ScanInput{TableName: name, ConsistentRead: aws.Bool(true), Limit: aws.Int64(c.Batch)}
	if c.Filter != "" {
		scan.FilterExpression = &c.Filter
		if c.Values != "" {
			scan.ExpressionAttributeValues = utils.ParseAttributes(c.Values)
		}
	}
	for {
		wait()
		page, err := src.Scan(scan)
		if err != nil || page == nil || page.Count == nil || page.ScannedCount == nil ||
			*page.Count != int64(len(page.Items)) || *page.ScannedCount < *page.Count ||
			(c.Filter == "" && *page.ScannedCount != *page.Count) {
			return result, fmt.Errorf("failed or incomplete source scan")
		}
		result.Scanned += *page.ScannedCount
		result.Selected += *page.Count
		for _, item := range page.Items {
			selector, err := c.selector(item, keys)
			if err != nil {
				return result, err
			}
			doc, err := dst.lookup(selector)
			if err != nil {
				return result, fmt.Errorf("target lookup failed")
			}
			if doc == nil {
				result.MissingTarget++
			} else if !c.fields(item, doc, true) {
				result.ForwardMismatch++
			}
		}
		if len(page.LastEvaluatedKey) == 0 {
			break
		}
		if reflect.DeepEqual(scan.ExclusiveStartKey, page.LastEvaluatedKey) {
			return result, fmt.Errorf("source scan did not advance")
		}
		scan.ExclusiveStartKey = page.LastEvaluatedKey
	}

	// Check every target document, including those whose keys may exist outside
	// the filter. GetItem does not apply Scan filters. Requiring every selected
	// key to match AND equal cardinality closes that gap on a frozen source.
	err = dst.each(func(doc bson.M) error {
		result.Target++
		key := c.sourceKey(doc, keys)
		if key == nil {
			result.ReverseMismatch++
			return nil
		}
		wait()
		item, err := src.GetItem(&dynamodb.GetItemInput{TableName: name, Key: key, ConsistentRead: aws.Bool(true)})
		if err != nil || item == nil {
			return fmt.Errorf("source lookup failed")
		}
		if len(item.Item) == 0 {
			result.MissingSource++
		} else if !c.fields(item.Item, doc, true) {
			result.ReverseMismatch++
		}
		return nil
	})
	if err != nil {
		return result, fmt.Errorf("reverse lookup or target scan failed")
	}
	return result, nil
}
