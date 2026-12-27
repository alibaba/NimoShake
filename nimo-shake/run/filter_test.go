package run

import (
	"io/ioutil"
	"net/http"
	"strings"
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
)

func TestFilteredStreamValidation(t *testing.T) {
	saved := conf.Options
	defer func() { conf.Options = saved }()
	conf.Options = conf.Configuration{SyncMode: utils.SyncModeAll}
	if err := validateStreamFilter(nil); err != nil {
		t.Fatal(err)
	}
	conf.Options.FullFilterExpression = "attribute_exists(pk)"
	if err := validateStreamFilter(nil); err == nil {
		t.Fatal("unsupported incremental filter accepted")
	}
	conf.Options.SyncMode = utils.SyncModeFull
	if err := validateStreamFilter(nil); err != nil {
		t.Fatal("native Scan expression rejected in full-only mode")
	}
	conf.Options.SyncMode = utils.SyncModeAll
	conf.Options.FullFilterExpression = "amount > :n"
	conf.Options.FullFilterAttributeValues = "n```N```10"

	client := dynamodb.New(session.Must(session.NewSession(&aws.Config{
		Region: aws.String("us-east-1"), Credentials: credentials.AnonymousCredentials,
	})))
	var view string
	client.Handlers.Send.Clear()
	client.Handlers.Send.PushBack(func(r *request.Request) {
		body := `{"TableNames":["sample"]}`
		if r.Operation.Name == "DescribeTable" {
			body = `{"Table":{"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"` + view + `"}}}`
		}
		r.HTTPResponse = &http.Response{StatusCode: 200, Body: ioutil.NopCloser(strings.NewReader(body))}
	})
	view = dynamodb.StreamViewTypeNewImage
	if err := validateStreamFilter(client); err == nil {
		t.Fatal("NEW_IMAGE stream accepted for a filtered copy")
	}
	view = dynamodb.StreamViewTypeNewAndOldImages
	if err := validateStreamFilter(client); err != nil {
		t.Fatal(err)
	}
}
