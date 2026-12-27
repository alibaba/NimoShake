package run

import (
	"fmt"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/filter"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
)

// Validate before discarding checkpoints or starting a full copy. Full-only
// jobs can still use any expression accepted by the DynamoDB Scan API.
func validateStreamFilter(client *dynamodb.DynamoDB) error {
	if conf.Options.SyncMode != utils.SyncModeAll {
		return nil
	}
	match, err := utils.CompileFilter(conf.Options.FullFilterExpression, conf.Options.FullFilterAttributeValues)
	if err != nil || match == nil {
		return err
	}
	tables, err := utils.FetchTableList(client)
	if err != nil {
		return err
	}
	for _, table := range filter.FilterList(tables) {
		out, err := client.DescribeTable(&dynamodb.DescribeTableInput{TableName: aws.String(table)})
		if err != nil {
			return err
		}
		if out == nil || out.Table == nil {
			return fmt.Errorf("missing table description for %s", table)
		}
		// PrepareFullSyncCkpt enables new streams with both images.
		spec := out.Table.StreamSpecification
		if spec != nil && aws.BoolValue(spec.StreamEnabled) &&
			aws.StringValue(spec.StreamViewType) != dynamodb.StreamViewTypeNewAndOldImages {
			return fmt.Errorf("filtered incremental sync requires NEW_AND_OLD_IMAGES on table %s", table)
		}
	}
	return nil
}
