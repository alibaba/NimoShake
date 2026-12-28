package checker

import (
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
)

func TestCheckPageCoverage(t *testing.T) {
	key := map[string]*dynamodb.AttributeValue{"pk": {S: aws.String("test")}}
	in := &dynamodb.ScanInput{FilterExpression: aws.String("x > :v")}
	out := &dynamodb.ScanOutput{Count: aws.Int64(0), ScannedCount: aws.Int64(10), LastEvaluatedKey: key}
	if !completePage(in, out) {
		t.Fatal("valid empty filtered page")
	}
	in.ExclusiveStartKey = key
	if completePage(in, out) {
		t.Fatal("non-advancing cursor")
	}
	out.LastEvaluatedKey = nil
	in.FilterExpression = nil
	if completePage(in, out) {
		t.Fatal("unfiltered rows missing")
	}
	out.ScannedCount = nil
	out.Count = aws.Int64(1)
	if completePage(in, out) {
		t.Fatal("missing item")
	}
	out.Items = []map[string]*dynamodb.AttributeValue{key}
	if !completePage(in, out) {
		t.Fatal("valid last page")
	}
}
