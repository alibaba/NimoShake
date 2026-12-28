package utils

import (
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
)

func TestPredicateParity(t *testing.T) {
	vals := "a```N```9007199254740993~~~b```N```9007199254740994~~~s```S```OK"
	match, e := CompileFilter("(meta.listing[0] BETWEEN :a AND :b OR begins_with(pk, :s)) AND NOT pk = :s", vals)
	if e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		num, key string
		want     bool
	}{{"9007199254740992", "NO", false}, {"9007199254740993", "NO", true}, {"9007199254740994", "NO", true}, {"9007199254740995", "OK-1", true}, {"9007199254740994", "OK", false}} {
		row := image{"pk": {S: aws.String(tc.key)}, "meta": {M: image{"listing": {L: []*dynamodb.AttributeValue{{N: aws.String(tc.num)}}}}}}
		if match(row) != tc.want {
			t.Fatal(tc)
		}
	}
	if match(image{}) {
		t.Fatal("missing path")
	}
	for _, s := range []string{"flag = :b", "qty = :a OR", "(qty = :a", "a BETWEEN :a", "begins_with(code,:a)", "x = :a @", "qty[-1] = :a", ""} {
		if _, e := CompileFilter(s, "a```N```1"); e == nil {
			t.Fatal(s)
		}
	}
}

func TestPredicateBindings(t *testing.T) {
	if match, err := CompileFilter("", ""); err != nil || match != nil {
		t.Fatal("unfiltered migration should have no predicate")
	}
	for _, values := range []string{"", "x```N```bad", "x```BOOL```true", "x```N```1~~~x```N```2", "x```N```1~~~y```N```2"} {
		if _, err := CompileFilter("amount > :x", values); err == nil {
			t.Errorf("accepted invalid, duplicate or unused bindings %q", values)
		}
	}
}
