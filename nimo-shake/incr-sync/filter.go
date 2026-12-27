package incr_sync

import (
	"fmt"

	utils "nimo-shake/common"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

const skipEvent = "SKIP"

// Classify transitions before batching so a MODIFY can enter or leave the
// same subset that was selected by the full scan.
func filteredEvent(record *dynamodbstreams.Record, match utils.Predicate) (string, error) {
	if record == nil || record.EventName == nil || record.Dynamodb == nil {
		return "", fmt.Errorf("invalid stream record")
	}
	name := *record.EventName
	if match == nil {
		return name, nil
	}
	r := record.Dynamodb
	if name != EventRemove && name != EventMODIFY && name != EventInsert {
		return "", fmt.Errorf("unknown event %q", name)
	}
	if aws.StringValue(r.StreamViewType) != dynamodbstreams.StreamViewTypeNewAndOldImages {
		return "", fmt.Errorf("filtered incremental sync requires NEW_AND_OLD_IMAGES")
	}
	if len(r.Keys) == 0 || aws.StringValue(r.SequenceNumber) == "" ||
		(name != EventInsert && len(r.OldImage) == 0) ||
		(name != EventRemove && len(r.NewImage) == 0) {
		return "", fmt.Errorf("incomplete %s stream record", name)
	}
	old := name != EventInsert && match(r.OldImage)
	now := name != EventRemove && match(r.NewImage)
	switch {
	case old && now:
		return EventMODIFY, nil
	case old:
		return EventRemove, nil
	case now:
		return EventInsert, nil
	default:
		return skipEvent, nil
	}
}
