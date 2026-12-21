package config

import "time"

// StorageRuntime holds durable object-storage format, compaction, and
// retention flags.
type StorageRuntime struct {
	PITREnabled          bool
	JournalEnabled       bool
	JournalInline        bool
	JournalIdleConfirm   time.Duration
	CompactionMinBytes   int64
	CompactionMinObjects int
	CompactionShareCAS   bool
	MaxConcurrentUploads int
}

var (
	storagePITREnabled = boolSpec{
		name: "PITR_ENABLED", def: false, durableOnly: true,
		meaning: "Enable 7-day point-in-time recovery timestamps, .ack receipts, and 512-delta compaction barrier.",
		tuning:  "Roll out PITR-capable readers first; once enabled and written, do not downgrade to pre-PITR binaries.",
	}
	storageJournalEnabled = boolSpec{
		name: "JOURNAL_ENABLED", def: true, durableOnly: true,
		meaning: "Enable v2 binary-framed leader.json manifest and sealed .seg segments.",
		tuning:  "Keep 1 for new clusters; set 0 during upgrade from pre-v2 binaries until all readers support v2.",
	}
	storageJournalInline = boolSpec{
		name: "JOURNAL_INLINE", def: true, durableOnly: true, defText: "equals JOURNAL_ENABLED (1)",
		meaning: "Inline small (<= 12 KiB compressed) LTX deltas directly inside the v2 manifest trailer (1 PUT per commit).",
		tuning:  "Keep 1 with JOURNAL_ENABLED=1 to cut PUT amplification up to 3x on small mutations.",
	}
	storageJournalIdleConfirmMS = intSpec{
		name: "JOURNAL_IDLE_CONFIRM_MS", def: 0, min: 100, max: 60000, durableOnly: true, defText: "0 (auto: 2000 ms in v2)",
		meaning: "Delay in milliseconds before confirming an idle v2 journal segment boundary.",
		tuning:  "Lower (500-1000ms) for faster seal/idle turnover; raise (5000ms+) for bursty actors to coalesce more deltas.",
	}
	storageCompactionMinKiB = intSpec{
		name: "COMPACTION_MIN_KIB", def: 0, min: 16, max: 1048576, durableOnly: true, defText: "0 (auto: 1024 v2 / 128 v1)",
		meaning: "Minimum tail bytes in KiB before background compaction triggers (0 uses publisher default).",
		tuning:  "Raise to reduce background compaction PUTs on tiny frequently-mutated actors; lower to tighten cold-restore size.",
	}
	storageCompactionMinObjects = intSpec{
		name: "COMPACTION_MIN_OBJECTS", def: 0, min: 1, max: 10000, durableOnly: true, defText: "0 (auto: 32 v2 / off v1)",
		meaning: "Minimum delta/segment object count before compaction triggers regardless of byte size.",
		tuning:  "Lower (16) to shorten cold-restore GET chains on chatty tiny actors; raise (64-128) to lower compaction PUT cost.",
	}
	storageCompactionShareCAS = boolSpec{
		name: "COMPACTION_SHARE_CAS", def: false, durableOnly: true, defText: "0 (auto-on in v2 journal)",
		meaning: "Share manifest CAS between compaction and foreground writes (always enabled when JOURNAL_ENABLED=1).",
		tuning:  "Set 1 only on legacy v1 deployments (JOURNAL_ENABLED=0) to cut conflicting compaction CAS PUTs.",
	}
	storageMaxConcurrentUploads = intSpec{
		name: "MAX_CONCURRENT_UPLOADS", def: 64, min: 1, max: 512, durableOnly: true,
		meaning: "Bounds concurrent object-store publications per pod.",
		tuning:  "64-128 suits real AWS S3/R2/Azure Blob; lower to 32-48 against single-node emulators so lease heartbeats are never starved.",
	}
)

func storageSettingDocs() []SettingDoc {
	return docsFor("Storage Format & Compaction",
		storagePITREnabled, storageJournalEnabled, storageJournalInline, storageJournalIdleConfirmMS,
		storageCompactionMinKiB, storageCompactionMinObjects, storageCompactionShareCAS, storageMaxConcurrentUploads,
	)
}

func loadStorageRuntime(getenv func(string) string) (StorageRuntime, error) {
	var s StorageRuntime
	var err error
	if s.PITREnabled, err = storagePITREnabled.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	if s.JournalEnabled, err = storageJournalEnabled.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	if s.JournalInline, err = storageJournalInline.parseDefault(getenv, s.JournalEnabled); err != nil {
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
	if s.CompactionShareCAS, err = storageCompactionShareCAS.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	if s.MaxConcurrentUploads, err = storageMaxConcurrentUploads.parse(getenv); err != nil {
		return StorageRuntime{}, err
	}
	return s, nil
}
