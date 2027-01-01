package config

import "time"

// StorageRuntime holds durable object-storage format, compaction, and
// retention flags.
type StorageRuntime struct {
	JournalInline        bool
	JournalIdleConfirm   time.Duration
	CompactionMinBytes   int64
	CompactionMinObjects int
	MaxConcurrentUploads int
	PITRWindowDays       int
}

var (
	storageJournalInline = boolSpec{
		name: "JOURNAL_INLINE", def: true, durableOnly: true,
		meaning: "Inline small (<= 24 KiB compressed) LTX deltas directly inside the leader.json trailer (1 PUT per commit).",
		tuning:  "Keep 1 to save one PUT on each small mutation; 0 stores every delta as a separate object.",
	}
	storageJournalIdleConfirmMS = intSpec{
		name: "JOURNAL_IDLE_CONFIRM_MS", def: 0, min: 100, max: 60000, durableOnly: true, defText: "unset (auto: 2000 ms)",
		meaning: "Delay in milliseconds before confirming an idle journal boundary.",
		tuning:  "Lower (500-1000ms) for faster seal/idle turnover; raise (5000ms+) for bursty actors to coalesce more deltas.",
	}
	storageCompactionMinKiB = intSpec{
		name: "COMPACTION_MIN_KIB", def: 0, min: 16, max: 1048576, durableOnly: true, defText: "unset (auto: 1024)",
		meaning: "Minimum tail bytes in KiB before background compaction triggers (unset uses publisher default).",
		tuning:  "Raise to reduce background compaction PUTs on tiny frequently-mutated actors; lower to tighten cold-restore size.",
	}
	storageCompactionMinObjects = intSpec{
		name: "COMPACTION_MIN_OBJECTS", def: 0, min: 1, max: 10000, durableOnly: true, defText: "unset (auto: 32)",
		meaning: "Delta/segment objects that trigger compaction. A snapshot over this many MiB allows one object per MiB instead.",
		tuning:  "Lower (16) to shorten cold-restore GET chains on chatty tiny actors; raise (64-128) to lower compaction PUT cost.",
	}
	storageMaxConcurrentUploads = intSpec{
		name: "MAX_CONCURRENT_UPLOADS", def: 64, min: 1, max: 512, durableOnly: true,
		meaning: "Bounds concurrent object-store publications per pod.",
		tuning:  "64-128 suits real AWS S3/R2/Azure Blob; lower to 32-48 against single-node emulators so lease heartbeats are never starved.",
	}
)

var storagePITRWindowDays = intSpec{
	name: "PITR_WINDOW_DAYS", def: 0, min: 0, max: 30, durableOnly: true,
	meaning: "How many days back an actor can be restored with doctl. 0 keeps only the newest version.",
	tuning:  "7 covers most mistakes that are found late. History costs storage: every change of the window, and a few snapshots.",
}

func storageSettingDocs() []SettingDoc {
	return docsFor("Storage Format & Compaction",
		storageJournalInline, storageJournalIdleConfirmMS,
		storageCompactionMinKiB, storageCompactionMinObjects, storageMaxConcurrentUploads,
		storagePITRWindowDays,
	)
}

func loadStorageRuntime(getenv func(string) string) (StorageRuntime, error) {
	var s StorageRuntime
	var err error
	if s.JournalInline, err = storageJournalInline.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	idleConfirmMS, err := storageJournalIdleConfirmMS.parse(getenv)
	if err != nil {
		return StorageRuntime{}, err
	}
	s.JournalIdleConfirm = time.Duration(idleConfirmMS) * time.Millisecond
	compactMinKiB, err := storageCompactionMinKiB.parse(getenv)
	if err != nil {
		return StorageRuntime{}, err
	}
	s.CompactionMinBytes = int64(compactMinKiB) << 10
	if s.CompactionMinObjects, err = storageCompactionMinObjects.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	if s.MaxConcurrentUploads, err = storageMaxConcurrentUploads.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	if s.PITRWindowDays, err = storagePITRWindowDays.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	return s, nil
}
