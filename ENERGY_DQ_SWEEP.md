# Energy Data Quality Sweep

**Code**: `internal/modules/energy/service/dq_sweep_service.go`, `internal/modules/energy/repository/inverter_data_repository_dqsweep.go`
**Schedule**: daily at 18:00 UTC (01:00 VN), 4-hour execution budget (`internal/modules/energy/module.go:590-598`, job name `dq-sweep`)

## Problem it solves

Inverter devices report a cumulative lifetime counter, `generation_total` (kWh), on every `inverter_data` row. Daily/monthly/yearly output is derived from this counter via TimescaleDB continuous aggregates (`counter_agg` → `delta(gen_agg)`), which assumes the counter is **monotonically non-decreasing**.

Two classes of raw-data corruption break that assumption:

1. **Backward step** — a record reports a `generation_total` *lower* than the previous good reading (e.g. a device reconnects and replays a stale cached value, or resets its internal counter). This makes `delta(gen_agg)` for that day undercount or go negative.
2. **Forward spike** — a record reports a `generation_total` that jumps up by an amount that is not physically achievable in the elapsed time (firmware glitch, bad byte in a counter field, unit error, etc.). This inflates the daily/monthly/yearly delta.

The DQ sweep is a nightly batch job that scans historical raw rows, finds records causing either failure mode, and neutralizes them by setting `data_quality = 'suspicious'` and `generation_total = NULL`. A NULL `generation_total` is excluded by `counter_agg`, so a subsequent aggregate refresh recomputes the delta as if the bad record didn't exist (Timescale interpolates across the gap using the surrounding valid points).

The job intentionally does **not** delete or overwrite the raw record's other columns — only the two fields needed to remove it from aggregate math. This preserves auditability (`data_quality='suspicious'` rows remain queryable) and is idempotent/re-runnable.

## Two-phase design

The sweep is deliberately split into a cheap **selection** phase and an expensive **row-scan** phase, because raw `inverter_data` at 5-minute resolution over a 186-day window per device is too much to scan unconditionally across the whole fleet every night.

```
Phase 1 (aggregate scan)          Phase 2 (raw row scan)            Phase 3 (refresh)
─────────────────────────         ─────────────────────────         ──────────────────
inverter_data_daily                inverter_data (5-min rows)        continuous aggregates
  │                                  │                                 │
  │ per-device-day delta             │ walk rows chronologically       │ refresh only the
  │ vs 5×median baseline             │ flag backward steps &           │ calendar days that
  │                                  │ time-normalized forward spikes  │ actually changed
  ▼                                  ▼                                 ▼
"anomalous" device-days   ──────►  "suspicious" records     ──────►  corrected deltas
 (candidates to scan)               (NULLed generation_total)         visible immediately
```

### Phase 1 — select anomalous device-days (`Run`, lines 61-115)

Goal: cheaply narrow 186 days × N devices down to a small set of `(device, day)` pairs worth a raw-row scan.

1. **Pull all daily deltas** in the lookback window via `FindAllDailyDeltas` (repo, lines 32-47):
   ```sql
   SELECT device_id, bucket, COALESCE(delta(gen_agg), 0) AS delta_kwh
   FROM inverter_data_daily
   WHERE bucket >= ? AND bucket < ? AND gen_agg IS NOT NULL
   ```
   `bucket` is the VN-midnight-aligned day. Window = `[today − 186 days, today)` VN time (`dqSweepLookbackDays = 186`).

2. **Build a per-device baseline.** Group all *positive* daily deltas by device and take the **median** (`computeMedian`, lines 304-316). Non-positive days are excluded from the baseline so an already-corrupt or offline day doesn't drag the median down. Median (not mean) resists being skewed by a handful of spike days already present in the window.

3. **Flag spike days.** For every device-day:
   ```
   threshold   = max(median_daily × 5, 300 kWh)
   anomalous  ⟺  daily_delta > threshold
   ```
   - `dqSweepMedianMultiplier = 5.0` — a day producing more than 5× the device's typical output is suspect.
   - `dqSweepAbsoluteFloor = 300` kWh — protects small/new devices whose `median × 5` would otherwise be a few kWh, which normal day-to-day variance (weather, panel soiling) would trip constantly.
   - Non-positive days (`delta_kwh <= 0`) are skipped here — Phase 1 only hunts inflation; backward steps are a Phase 2 concern (they wouldn't necessarily make the *daily* delta negative if a later good reading catches back up).

4. If nothing is flagged, log and exit — no row scan runs at all on a clean night.

### Phase 2 — row scan per anomalous device-day (`scanAndMark`, lines 177-301)

For each flagged `(device, day)`, run **concurrently** (bounded by `dqSweepMaxConcurrent = 10` via `errgroup.SetLimit`, lines 122-150):

1. **Fetch the day's raw rows** (`FindGenTotalForDay`): `time, generation_total` for `[dayStart, dayEnd)` VN, ordered ascending. Bail early if fewer than 2 rows.

2. **Seed a cross-day anchor** (`GetLastGenTotalBeforeDay`): the most recent non-null, non-suspicious `generation_total` (and its timestamp) in the **48 hours before** `dayStart`. Two reasons this exists:
   - Without it, if the *first* record of the day is itself bad, that bad value becomes the baseline and every legitimate subsequent record gets misflagged.
   - The timestamp (not just the value) matters because it seeds `lastValidTime`, which the time-normalized threshold (step 4 below) needs to correctly size the very first intra-day comparison.
   - The 48h (not 24h) window absorbs devices that were briefly offline without discarding a usable anchor, while still not reaching back so far that a multi-day legitimate catch-up looks like a spike against a stale anchor.

3. **Compute the day's spike budget:**
   ```go
   dailySpikeThreshold = max(deviceMedianKwh × 5, 300)   // mirrors Phase 1's threshold
   ```

4. **Walk rows chronologically**, maintaining `lastValidTotal` / `lastValidTime` (the last confirmed-good reading):
   - Skip rows already NULLed by a prior sweep run (`GenerationTotal == nil`) without touching the baseline.
   - If there's no baseline yet, seed it from the first row and continue.
   - Otherwise compute `jump = current.GenerationTotal - lastValidTotal`, and a **time-normalized interval threshold**:
     ```go
     intervalThreshold := dailySpikeThreshold                    // fallback: full daily budget
     if lastValidTime != nil {
         dtHours := row.Time.Sub(*lastValidTime).Hours()
         if dtHours > 0 {
             fraction := min(dtHours / 24.0, 1.0)                 // clamp at one full day
             intervalThreshold = dailySpikeThreshold * fraction
         }
     }
     ```
     Rationale: the daily budget is only correct for a full 24h span. A 5-minute gap should only be allowed roughly `dailySpikeThreshold × 5min/24h` of generation — otherwise a huge, physically-impossible jump packed into a few minutes is invisible against a whole-day allowance. The `min(…, 1.0)` clamp caps how much "catch-up" budget a long offline gap can accumulate.
   - Classify:
     - **`jump < 0`** → backward step. Mark the *current* row suspicious. Baseline is **not** advanced (subsequent rows keep comparing against the last known-good value, not the bad one).
     - **`jump > intervalThreshold`** → forward spike. Mark the *current* row suspicious. Baseline **not** advanced, same reason.
     - **otherwise** → good row; advance `lastValidTotal`/`lastValidTime` to this row.

5. If any rows were marked, batch-update them via `MarkSuspiciousNullGenTotal` (repo, lines 119-146):
   ```sql
   UPDATE inverter_data AS t
   SET data_quality = 'suspicious', generation_total = NULL
   FROM unnest(?::uuid[], ?::timestamptz[]) AS pairs(device_id, ts)
   WHERE t.device_id = pairs.device_id AND t.time = pairs.ts
   ```
   One round-trip per device-day regardless of how many rows in that day are bad, via an explicit array-typed `unnest` zip (see "Fixed bugs" below for why the cast is required).

### Phase 3 — deduped aggregate refresh (`Run`, lines 156-164)

Goroutines only mark rows; they do **not** refresh aggregates themselves, to avoid many concurrent devices refreshing the *same* calendar day and serializing on TimescaleDB's internal advisory lock. Instead:

- Each successful goroutine records which calendar day it touched into a shared `affectedBuckets` set (guarded by a mutex).
- After all goroutines finish (`g.Wait()`), the main goroutine calls `RefreshDayAggregates` once per **unique** affected day, sequentially.
- `RefreshDayAggregates` (repo, lines 151-185) refreshes `inverter_data_daily`, `_monthly`, and `_yearly` continuous aggregates for the VN calendar day/month/year containing the bucket, using the raw `*sql.DB` (not a GORM transaction) because `refresh_continuous_aggregate` cannot run inside a transaction block.

A per-device scan failure is logged as a warning and does not abort the sweep (`errgroup` goroutines return `nil` on error so `g.Wait()` never short-circuits the whole run); a refresh failure is likewise logged and non-fatal.

## Key constants

| Constant | Value | Purpose |
|---|---|---|
| `dqSweepLookbackDays` | 186 | How far back Phase 1 scans daily aggregates (~6 months) |
| `dqSweepMedianMultiplier` | 5.0 | "Spike" = more than 5× a device's median daily output |
| `dqSweepAbsoluteFloor` | 300 kWh | Minimum threshold regardless of median, to avoid flagging small/new devices on normal variance |
| `dqSweepMaxConcurrent` | 10 | Bounded concurrency for the Phase 2 row scan across device-days |
| 48-hour anchor lookback | fixed in repo | Cross-day baseline window for the first intra-day comparison |

## What this sweep does **not** solve

These are known gaps, not implemented mitigations — worth knowing before trusting the sweep as a complete data-quality guarantee:

1. **Sub-day spikes hidden by a high daily median.** Both Phase 1's selection threshold and Phase 2's un-normalized fallback threshold are derived from *daily* median output. A short (e.g. 5-minute) but large jump can be a small fraction of a high-output device's typical day, so:
   - Phase 1 may never select that device-day for scanning at all (the whole-day delta doesn't clear `5 × median`), and
   - even if scanned, Phase 2's interval normalization only activates when `lastValidTime` is set and `dtHours > 0`; any path that falls back to the un-normalized `dailySpikeThreshold` compares a tiny interval's jump against a whole day's budget.
   There is currently no **physical rate ceiling** (e.g. installed-capacity-based max kWh per hour) independent of the historical median — a device's median reflects *typical* behavior, not its *physical maximum*, so a consistently-high-output device can mask a real spike.

2. **Sustained level shifts (permanent re-baselining) are not repaired.** The sweep's fix — NULLing one transition row so the aggregate interpolates across it — only works for a *transient* bad reading that returns to the correct baseline afterward. If the counter steps up and **stays** at the new, wrong level (e.g. `59122 → 62108` with all subsequent readings continuing near 62108), nulling the single transition record doesn't remove the inflation: every following row is also elevated. Detecting and correcting a sustained offset needs a different strategy (e.g. tracking an expected-value curve and applying a persistent correction/offset), not point-record suppression.

3. **No fleet-wide alerting on total suppression.** If `scanAndMark` fails for every device-day in a run (e.g. a query bug), the sweep logs a `warn` per device and completes "successfully" with `records_marked_suspicious: 0` — indistinguishable in the summary log from a night with genuinely no anomalies. There is no metric/alert on a nonzero *scan-failure* count, so a systemic bug can silently no-op the entire safety net while looking healthy.

4. **No refresh-before-read guarantee in Phase 1.** `Run()` reads `FindAllDailyDeltas` with no explicit refresh call beforehand — it fully trusts the independently-scheduled hourly `inverter_data_daily` CAGG policy (`end_offset => 1 hour`, `schedule_interval => 1 hour`) to have already fully materialized "yesterday" by the time the sweep fires (01:00 VN, right at the edge of that policy's own offset window). If the CAGG's background tick lands a few minutes after the sweep runs, Phase 1 can read an incomplete delta for the day that just closed and skip flagging it — deferring detection to (hopefully) the next night's full-window rescan. There is no `RefreshDayAggregates`-style call for "yesterday" at the start of `Run()` to close this race.

5. **No self-correction against an already-poisoned baseline.** The per-device median (`dq_sweep_service.go:78-80`) is computed from every positive daily delta in the 186-day window, with no exclusion of days previously marked suspicious and no outlier-resistant trimming beyond a plain median. An incident that goes uncorrected (see case study below) stays in the baseline population on every subsequent run. A handful of outliers don't move a median much on their own, but there is no mechanism preventing this from compounding as more uncorrected incidents accumulate over the lookback window — the gate has no way to get *more* sensitive over time, only less.

6. **No cross-run signal for repeat offenders.** A device that has already produced one large uncorrected spike gets no special scrutiny on the next occurrence — each run treats every device-day independently. There's no "this device has spiked N times in M months" escalation to flag it for manual/hardware investigation instead of relying purely on the nightly statistical gate.

7. **A single glitchy reading gets nonlinearly amplified by `counter_agg`'s reset-handling — before the sweep ever gets a chance to intervene.** `counter_agg`/`delta()` is designed to handle genuine counter resets: whenever a reading is *lower* than the previous one, it assumes the device's lifetime counter rolled over and adds the entire post-drop value back in as freshly-generated energy, rather than letting the decrease net out. A single bad provider poll that spikes up and then immediately reverts to the pre-spike value therefore doesn't just contribute its own (small) error — it also triggers the reset-compensation path on the very next row, which re-adds the whole counter value a second time. One 5-minute glitch can look like a 300×-normal day in the aggregate, even though only one raw row is actually wrong (see case study). This means the *size* of a flagged daily anomaly is a poor proxy for how much raw corruption exists — and, more importantly, it means the fix (nulling that one row) is cheap and precise *if and only if* the sweep gets to run against the data. Everything hinges on Phase 1/2/3 actually executing correctly (gaps 3-4), because the per-row detection math itself is sound for this failure mode.

## Case study: a single glitchy reading masquerading as a 91,502 kWh spike

Device `56aaad57-8be1-4421-b7ee-be86371e225b`, `2026-07-08` snapshot:

| Date | kWh |
|---|---|
| 2026-07-01 | 307 |
| 2026-07-02 | 151 |
| 2026-07-03 | 269 |
| 2026-07-04 | 343 |
| 2026-07-05 | 289 |
| 2026-07-06 | 397 |
| **2026-07-07** | **91,502** |
| 2026-07-08 | 74 |

| Month | kWh | Avg/day |
|---|---|---|
| Jan 2026 | 40,971 | 1,322 |
| Feb 2026 | 9,666 | 345 |
| Mar 2026 | 14,063 | 453 |
| **Apr 2026** | **201,583** | **6,719** |
| May 2026 | 12,172 | 392 |
| Jun 2026 | 11,272 | 376 |
| Jul 2026 (partial) | 93,332 | — |

This is **not** the sub-day blind spot (gap 1) — the whole-day delta itself is the anomaly, by a huge margin. Using the surrounding days' median (≈289 kWh):
```
threshold = max(289 × 5, 300) = 1,445
91,502 > 1,445  →  should clear Phase 1 by ~63×
```

**Root cause, confirmed against raw `inverter_data` rows for the device on 2026-07-07:**

```
05:12:33  generation_total = 88,479   (good)
05:17:29  generation_total = 91,188   (BAD — a single glitchy poll)
05:22:35  generation_total = 88,479   (reverts to exactly the pre-spike value)
```

The bad row's `extended_data` shows `i_pv1: 0, i_pv2: 0` (zero PV current — physically no generation happening) and a `dc_bus`/`u_pv2` reading inconsistent with every surrounding poll. This is a single garbled response from the `soliscloud` provider integration, not a real device event — confirmed by the very next poll, 5 minutes later, reporting the identical pre-spike value.

**Why one bad row inflates the reported total to exactly 91,502:** `counter_agg`/`delta()` (the function backing `inverter_data_daily.gen_agg`) treats any *decrease* between consecutive readings as a genuine counter reset, and compensates by adding the entire post-drop value back in as if it were newly generated energy — it does not just let the decrease net out. Walking the three transitions:

| Transition | `counter_agg` interpretation | Contribution |
|---|---|---|
| 88,479 → 91,188 | normal increase | +2,709 |
| 91,188 → 88,479 | decrease ⇒ assumed reset; re-adds the whole post-reset value | +88,479 |
| rest of the day (88,479 → 88,793) | normal increase | +314 |

```
2,709 + 88,479 + 314 = 91,502   — an exact match to the reported figure
```

One five-minute glitch, amplified by reset semantics, is the entire anomaly — no need for a pattern of many bad readings or a separately poisoned baseline (gap 7 above).

**The sweep's row-scan logic is correct for this case, if it runs.** Per `scanAndMark`'s time-normalized threshold (`dq_sweep_service.go:246-256`), at a ~5-minute gap with a daily budget of ~1,445-1,985: `intervalThreshold ≈ 5-7 kWh`. The jump of 2,709 clears that by ~400-500×, so this row would be correctly flagged as a forward spike and nulled — and nothing else in the day would be touched, since the following row's jump (against the retained pre-spike baseline) is exactly 0. Once nulled and the aggregate refreshed, the day's delta collapses back to the correct ~314 kWh.

**Why the anomaly was still showing as of this check** is therefore not a flaw in the per-row detection math — it comes down to whether Phase 1/2/3 actually executed against this data yet. Two explanations, both already covered above, are the live candidates:
- The nightly sweep (01:00 VN) simply hadn't run again since this row was written, or
- It ran, Phase 2 correctly nulled the row, but Phase 3's refresh never fired because it's gated on `fixed > 0` at the *device-day* level in a way that doesn't guarantee propagation if a concurrent/earlier pass on the same bucket raced (see gap 3 for the general refresh-timing risk).

## Fixed bugs (for history)

- **`function unnest(unknown) is not unique` (SQLSTATE 42725)** — `MarkSuspiciousNullGenTotal`'s original query cast the *output* of `unnest(?)` to `::uuid`/`::timestamptz` but left the *input* array untyped, which is ambiguous on PostgreSQL 14+ (multiple `unnest` overloads exist). Fixed by casting the bind parameters themselves (`?::uuid[]`, `?::timestamptz[]`) and using the two-argument `unnest(a, b)` zip form in the `FROM` clause, which is both unambiguous and the canonical way to zip parallel arrays.

## Update: the bad reading is confirmed at the source, and recurring

Following up on the case study above: the `05:17:29` bad `generation_total` value isn't an artifact introduced somewhere in our ingestion path — it's confirmed to already be wrong in SolisCloud's own backend. The same bad value shows up in SolisCloud's own data export (Excel sheet pulled directly from their platform), meaning the corruption originates at the provider, before it ever reaches our pipeline.

This matters for how the fleet should think about this failure mode going forward:

- **It's not a one-off glitch — it's an ongoing provider data-quality issue.** SolisCloud keeps sending (and apparently storing) occasional garbled readings like this one. The DQ sweep is a nightly, after-the-fact cleanup; it will keep having to clean up after this same source indefinitely unless something upstream changes.
- **Nightly cleanup alone means bad data is live in `inverter_data` for up to ~24h before correction**, and any downstream consumer that reads raw rows directly (rather than going through the corrected aggregates) is exposed to the bad value until the next sweep run.

**Next step: add a guard in the ingestion pipeline itself**, rather than relying solely on the nightly sweep to clean up after the fact. Per `docs/architecture/modules/energy.md` and the pipeline overview, the ingestion path already has a `DQ Check → Normalize → Validate` stage (`internal/modules/energy/.../dqcheck/`) before raw rows are batch-written to TimescaleDB — this is the natural place to add a per-reading sanity guard for known provider-side glitch patterns (e.g. `soliscloud`), such as:
- rejecting/flagging a reading whose `generation_total` jump since the last known-good value for that device is far beyond any physically plausible rate (a cheap version of the physical-rate-ceiling idea in gap 1), before it's ever written to `inverter_data`, or
- cross-checking `generation_total`'s implied delta against instantaneous power/current fields on the *same* poll (e.g. `i_pv1 = i_pv2 = 0` but `generation_total` jumped — a strong same-row inconsistency signal, exactly what identified this case) and flagging the row as suspicious at ingest time instead of accepting it as good.

Catching this at ingestion would shrink the exposure window from "up to 24h until the nightly sweep" to "never lands as `data_quality = 'good'` in the first place," and would reduce how often Phase 1/2/3 need to run at all for this specific, known-recurring source of corruption.

