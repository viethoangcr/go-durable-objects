package config

// AlarmRuntime holds alarm settings.
type AlarmRuntime struct {
	Enabled bool
}

var alarmEnabled = boolSpec{
	name: "ALARMS_ENABLED", def: false, durableOnly: true,
	meaning: "Deliver alarms to the actors that set them.",
	tuning:  "Leave 0 if no actor sets alarms: this saves the background LIST requests.",
}

func alarmSettingDocs() []SettingDoc {
	return docsFor("Alarms", alarmEnabled)
}

func loadAlarmRuntime(getenv func(string) string) (AlarmRuntime, error) {
	enabled, err := alarmEnabled.parse(getenv)
	return AlarmRuntime{Enabled: enabled}, err
}
