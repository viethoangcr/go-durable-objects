package config

import (
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// AlarmRuntime holds alarm execution, sharding, and repair settings.
type AlarmRuntime struct {
	Enabled        bool
	Shards         int
	RepairInterval time.Duration
}

var (
	alarmEnabled = boolSpec{
		name: "ALARMS_ENABLED", def: false, durableOnly: true,
		meaning: "Enable actor alarm handlers and background shard scanners.",
		tuning:  "Leave 0 if no actor namespace schedules alarms to avoid background LIST traffic.",
	}
	alarmShards = intSpec{
		name: "ALARM_SHARDS", def: store.MaxAlarmShards, min: 1, max: store.MaxAlarmShards, durableOnly: true,
		meaning: "Number of active meta/alarms/{00..0f}/ shards scanned by the cluster.",
		tuning:  "Use 1 across the fleet for low alarm volume to minimize S3 LIST bills; keep 16 for high alarm fan-out.",
	}
	alarmRepairIntervalSec = intSpec{
		name: "ALARM_REPAIR_INTERVAL_S", def: 3600, min: 1, durableOnly: true,
		meaning: "Interval in seconds between shard-0 scans that repair missing alarm hints.",
		tuning:  "Keep 3600s in production; lower only during controlled recovery/testing.",
	}
)

func alarmSettingDocs() []SettingDoc {
	return docsFor("Alarms", alarmEnabled, alarmShards, alarmRepairIntervalSec)
}

func loadAlarmRuntime(getenv func(string) string) (AlarmRuntime, error) {
	var a AlarmRuntime
	var err error
	if a.Enabled, err = alarmEnabled.parse(getenv); err != nil {
		return AlarmRuntime{}, err
	}
	if a.Shards, err = alarmShards.parse(getenv); err != nil {
		return AlarmRuntime{}, err
	}
	repairSec, err := alarmRepairIntervalSec.parse(getenv)
	if err != nil {
		return AlarmRuntime{}, err
	}
	a.RepairInterval = time.Duration(repairSec) * time.Second
	return a, nil
}
