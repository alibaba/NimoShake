package checkpoint

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

func TestScopeIdentity(t *testing.T) {
	c := conf.Configuration{Id: "lab", TargetType: utils.TargetTypeMongo, FullFilterExpression: "age > :min"}
	tables := []string{"orders", "customers"}
	streams := map[string]*dynamodbstreams.Stream{}
	ids := map[string][]byte{}
	for _, name := range tables {
		streams[name] = &dynamodbstreams.Stream{TableName: aws.String(name), StreamArn: aws.String("stream/" + name)}
		ids[name] = []byte(name)
	}
	initial, err := scopeID(c, tables, streams, ids)
	if err != nil {
		t.Fatal(err)
	}
	c.SourceSecretAccessKey = "rotated"
	c.TargetAddress = "rotated"
	if got, err := scopeID(c, []string{"customers", "orders"}, streams, ids); err != nil || got != initial {
		t.Fatal("credentials and order must not affect identity")
	}
	for _, mutate := range []func(){
		func() { c.FullFilterExpression = "age >= :min" },
		func() { c.ConvertId = "prefix" },
		func() { ids["orders"] = []byte("recreated") },
		func() { streams["customers"].StreamArn = aws.String("new") },
	} {
		mutate()
		got, err := scopeID(c, tables, streams, ids)
		if err != nil || got == initial {
			t.Fatal("changed scope not detected")
		}
		initial = got
	}
	delete(ids, "orders")
	if _, err := scopeID(c, tables, streams, ids); err == nil {
		t.Fatal("missing target")
	}
	delete(streams, "orders")
	if _, err := scopeID(c, tables, streams, ids); err == nil {
		t.Fatal("missing stream")
	}
}

func TestScopeFiles(t *testing.T) {
	prev := conf.Options
	defer func() { conf.Options = prev }()
	conf.Options = conf.Configuration{TargetType: utils.TargetTypeAliyunDynamoProxy, TargetAddress: "local"}
	store := NewFileWriter(t.TempDir())
	if err := RequireFreshStore(store); err != nil {
		t.Fatal(err)
	}
	tables := []string{"orders"}
	streams := map[string]*dynamodbstreams.Stream{"orders": {TableName: aws.String("orders"), StreamArn: aws.String("stream")}}
	if err := CheckScope(store, tables, streams, nil, false); err == nil {
		t.Fatal("missing scope accepted")
	}
	if err := CheckScope(store, tables, streams, nil, true); err != nil {
		t.Fatal(err)
	}
	if err := CheckScope(store, tables, streams, nil, true); err == nil {
		t.Fatal("overwrote previous scope")
	}
	if err := RequireFreshStore(store); err == nil {
		t.Fatal("allowed nonempty store")
	}
	if err := CheckScope(store, tables, streams, nil, false); err != nil {
		t.Fatal(err)
	}
	conf.Options.TargetAddress = "another"
	if err := CheckScope(store, tables, streams, nil, false); err == nil {
		t.Fatal("accepted a changed target")
	}
	path := filepath.Join(store.dir, scopeFile)
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("scope must be private")
	}
	if err := ioutil.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := CheckScope(store, tables, streams, nil, false); err == nil {
		t.Fatal("accepted corrupt marker")
	}
}

func TestScopeGuards(t *testing.T) {
	if !sequenceAfter("100", "99") || sequenceAfter("10", "99") || sequenceAfter("001", "1") {
		t.Fatal("incorrect sequence comparison")
	}
	for _, name := range []string{CheckpointStatusTable, scopeFile, "..", ".pending-123"} {
		if ValidateTableNames([]string{name}) == nil {
			t.Errorf("accepted reserved table %s", name)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "unrelated")
	if err := ioutil.WriteFile(path, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if RequireFreshStore(NewFileWriter(dir)) == nil {
		t.Fatal("accepted a shared directory")
	}
	if b, err := ioutil.ReadFile(path); err != nil || string(b) != "preserve" {
		t.Fatal("modified existing state")
	}
}
