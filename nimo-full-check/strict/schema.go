package strict

import (
	"fmt"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
)

type index struct {
	Key       bson.D      `bson:"key"`
	Unique    bool        `bson:"unique"`
	Partial   bson.M      `bson:"partialFilterExpression"`
	Collation bson.M      `bson:"collation"`
	Sparse    bool        `bson:"sparse"`
	Hidden    bool        `bson:"hidden"`
	TTL       interface{} `bson:"expireAfterSeconds"`
}

type assessment struct {
	SourceTTL                            string
	TargetTTLIndexes                     int
	UniquePrimary                        bool
	GSIs, LSIs, MissingGSIs, MissingLSIs int
}

func (a assessment) needsReview() bool {
	// A numeric DynamoDB expiration field does not become a BSON date by
	// declaring a MongoDB TTL index. Always review expiration separately.
	return a.SourceTTL != "DISABLED" || a.TargetTTLIndexes > 0 || !a.UniquePrimary || a.MissingGSIs+a.MissingLSIs > 0
}

func keyNames(schema []*dynamodb.KeySchemaElement) ([]string, error) {
	var hash, sort string
	for _, field := range schema {
		if field == nil {
			return nil, fmt.Errorf("missing key description")
		}
		switch aws.StringValue(field.KeyType) {
		case "HASH":
			hash = aws.StringValue(field.AttributeName)
		case "RANGE":
			sort = aws.StringValue(field.AttributeName)
		}
	}
	names := []string{hash}
	if sort != "" {
		names = append(names, sort)
	}
	if hash == "" || hash == sort || len(names) != len(schema) {
		return nil, fmt.Errorf("invalid primary key schema")
	}
	return names, nil
}

// Only assess exact, ordered key coverage. Index projections, query plans
// and read/write capacity require separate application-level checks.
func assess(c config, desc *dynamodb.TableDescription, primary []string, ttl string, list []index) assessment {
	has := func(names []string, unique bool) bool {
		for _, idx := range list {
			if len(names) == 0 || len(idx.Key) != len(names) || idx.Partial != nil || idx.Sparse || idx.Hidden || idx.Collation != nil {
				continue
			}
			if unique && !idx.Unique && !(len(names) == 1 && idx.Key[0].Key == "_id") {
				continue
			}
			match := true
			for i, k := range idx.Key {
				if k.Key != c.mapped(names[i]) || (k.Value != int32(1) && k.Value != int64(1) && k.Value != int32(-1) && k.Value != int64(-1)) {
					match = false
					break
				}
			}
			if match {
				return true
			}
		}
		return false
	}
	a := assessment{SourceTTL: ttl, UniquePrimary: has(primary, true), GSIs: len(desc.GlobalSecondaryIndexes), LSIs: len(desc.LocalSecondaryIndexes)}
	for _, idx := range list {
		if idx.TTL != nil {
			a.TargetTTLIndexes++
		}
	}
	for _, g := range desc.GlobalSecondaryIndexes {
		if g == nil {
			a.MissingGSIs++
			continue
		}
		keys, err := keyNames(g.KeySchema)
		if err != nil || !has(keys, false) {
			a.MissingGSIs++
		}
	}
	for _, l := range desc.LocalSecondaryIndexes {
		if l == nil {
			a.MissingLSIs++
			continue
		}
		keys, err := keyNames(l.KeySchema)
		if err != nil || !has(keys, false) {
			a.MissingLSIs++
		}
	}
	return a
}
