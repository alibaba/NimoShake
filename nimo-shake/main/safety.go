package main

import (
	"fmt"
	"strings"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
)

func startupSummary(c conf.Configuration) string {
	return fmt.Sprintf("job[%s] mode[%s] target[%s]", c.Id, c.SyncMode, c.TargetType)
}

func checkStorage(c conf.Configuration, allowDrop string) error {
	if c.TargetDBExist == utils.TargetDBExistDrop && (allowDrop == "" || allowDrop != c.Id) {
		return fmt.Errorf("target.db.exist=drop requires -allow-drop=<id> for this run")
	}
	if c.TargetType == utils.TargetTypeMongo && reservedDB(c.Id) {
		return fmt.Errorf("reserved MongoDB destination database")
	}
	if c.SyncMode == utils.SyncModeAll && c.CheckpointType == checkpoint.CheckpointWriterTypeMongo {
		if reservedDB(c.CheckpointDb) || strings.EqualFold(c.CheckpointDb, c.Id) {
			return fmt.Errorf("use a dedicated checkpoint database separate from the destination")
		}
	}
	return nil
}

func reservedDB(name string) bool {
	switch strings.ToLower(name) {
	case "", "admin", "config", "local":
		return true
	}
	return false
}
