package writer

import (
	"nimo-shake/common"

	"github.com/aws/aws-sdk-go/service/dynamodb"
	LOG "nimo-shake/pkg/log"
)

type Writer interface {
	// create table
	CreateTable(tableDescribe *dynamodb.TableDescription) error
	// pass table description
	PassTableDesc(tableDescribe *dynamodb.TableDescription)
	// drop table
	DropTable() error
	// write bulk data, used in full sync
	WriteBulk(input []interface{}) error
	// insert
	Insert(input []interface{}, index []interface{}) error
	// delete
	Delete(input []interface{}) error
	// update
	Update(input []interface{}, index []interface{}) error
	// close
	Close()
	// get session
	GetSession() interface{}
}

func NewWriter(name, address string, ns utils.NS, logLevel string) Writer {
	switch name {
	case utils.TargetTypeMongo:
		// return NewMongoWriter(name, address, ns)
		if w := NewMongoCommunityWriter(name, address, ns); w != nil {
			return w
		}
	case utils.TargetTypeAliyunDynamoProxy:
		if w := NewDynamoProxyWriter(name, address, ns, logLevel); w != nil {
			return w
		}
	default:
		LOG.Crashf("unknown writer[%v]", name)
	}
	return nil
}
