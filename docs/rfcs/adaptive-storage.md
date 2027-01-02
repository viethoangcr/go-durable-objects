# RFC: smaller segments, fewer snapshots, faster restores

> **Status:** Implemented. Related: [history window](pitr-window.md) ·
> [how an actor's data works](../guides/actor-data.md) · [the rules for deleting files](../../spec/README.md)

## The problem

An actor that saves often changes the same few database pages again and again. Before this
change, `godo` compressed each save alone, so it stored almost the same page many times. That had
four effects:

- **Too many snapshots.** A snapshot is due when the changes are as large as the database. Small
  databases reached that quickly, because their changes were stored so wastefully.
- **Large history.** With `PITR_WINDOW_DAYS` set, every save stays for days.
- **Slow saves now and then.** The save that filled the journal also had to write the segment and read it back.
- **Slow first request on a large database.** The snapshot came through a single download.

## What changed

1. **One segment, one compressed block.** A segment now compresses all its saves together. A save that first
   got a file of its own moves into the next segment too, if it is at most 1 MiB. Once `leader.json`
   points to the segment, the owner deletes that file. No save is lost or merged: history still restores each one.
2. **Snapshots follow the stored size.** A snapshot is due when the *compressed* changes are as large as the
   last snapshot, because that is what a restore has to download. The [other limits](../guides/storage.md#offline-export-and-retention) stay.
3. **Segments are written ahead.** When the journal is almost full, the segment is uploaded and checked in
   the background. The save that needs it only has to point to it.
4. **Large snapshots download in parts.** From 16 MiB on, a restore reads up to 8 parts at once. Each part has its own
   SHA-256 in the snapshot's `.idx` file. Otherwise it reads the snapshot in one piece, as before.
5. **Fewer `.ack` files.** With history, a quiet actor writes a small file with the time of its last save. If saves
   usually come less than 40 seconds apart, the next save records that time for free, so `godo` waits for it, at most a minute. The price: an export for a time after the newest save can fail for that long.

There is no new setting. The manifest `format` is now `3`, because older builds cannot read the new segments.

## Is it safe?

Deleting a file after it moved into a segment is a new rule. It is in the
[specification](../../spec/README.md) as `UploadPack`, `ThrowPackAway` and the `pack` in `Write`, with one planted mistake for
each way to get it wrong. `TestEveryFailure` uses short journals, so each failure also hits segments and these deletes.

## What we tried and left out

| Idea | Why not |
| --- | --- |
| Merged changes between segments and snapshots (L1/L2 deltas) | They only replace snapshot uploads. After change 2 those are a tiny part of all requests. It would be a new kind of file with deletion rules of its own. |
| History that gets coarser with age | Every save keeps the [time it was promised](pitr-window.md). |
| A controller that tunes the limits for each actor | The stored size does this with one rule and no state to keep. |
| Trust the bucket's checksum instead of reading a snapshot back | The read-back is our only proof that the upload can be read. There are far fewer snapshots now, so it costs little. |
| Old idempotency keys deleted in groups | It saved less than 1% of the bytes, and a clock that was once fast could delete new keys. |
| Snapshots split into stripes | No gain once there are few snapshots. |
