package main

import (
	"strings"
	"testing"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
)

func TestStorageGuards(t *testing.T) {
	c := conf.Configuration{Id: "orders", TargetType: utils.TargetTypeMongo, SyncMode: utils.SyncModeAll, CheckpointType: checkpoint.CheckpointWriterTypeMongo, CheckpointDb: "orders-state"}
	if err := checkStorage(c, ""); err != nil {
		t.Fatal(err)
	}
	c.TargetDBExist = utils.TargetDBExistDrop
	for _, confirmation := range []string{"", "other"} {
		if checkStorage(c, confirmation) == nil {
			t.Fatal("unconfirmed drop")
		}
	}
	if err := checkStorage(c, "orders"); err != nil {
		t.Fatal(err)
	}
	for _, db := range []string{"orders", "ORDERS", "local", "config", "admin", ""} {
		c.CheckpointDb = db
		if checkStorage(c, "orders") == nil {
			t.Errorf("unsafe checkpoint DB %q", db)
		}
	}
}

func TestStartupSummary(t *testing.T) {
	c := conf.Configuration{Id: "orders", SyncMode: "full", TargetType: "mongodb", SourceAccessKeyID: "marker-access", SourceSecretAccessKey: "marker-secret", SourceSessionToken: "marker-token", TargetAddress: "marker-target", CheckpointAddress: "marker-checkpoint", FullFilterAttributeValues: "marker-filter"}
	msg := startupSummary(c)
	if strings.Contains(msg, "marker") || !strings.Contains(msg, "orders") {
		t.Fatal("unexpected startup fields")
	}
}

func TestCheckStorageRejectsReservedDestination(t *testing.T) {
	for _, id := range []string{"", "admin", "config", "local", "ADMIN"} {
		c := conf.Configuration{Id: id, TargetType: utils.TargetTypeMongo, SyncMode: utils.SyncModeFull}
		if err := checkStorage(c, ""); err == nil {
			t.Errorf("reserved destination database %q accepted", id)
		}
	}
}
