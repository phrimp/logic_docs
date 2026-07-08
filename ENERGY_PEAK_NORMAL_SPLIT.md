# Energy Peak / Normal Generation Split

**Code**: `internal/modules/energy/pipeline/peakhours/{classify,accumulator,provider}.go`, `cmd/pipeline/setup.go`, `internal/modules/energy/repository/inverter_data_repository.go`, `internal/modules/energy/service/inverter_data_service_savings.go`, `internal/modules/system/handler/settings_handler.go`, `frontend/src/pages/Admin/SystemSettings.tsx`
**Runs**: inline in the recurring ETL pipeline (one-shot process, ~30-min cron) — the peak/normal columns are enriched on the inverter-writer goroutine as rows stream in (`cmd/pipeline/setup.go:353`). Config is fetched once per run from `GET /system/internal/peak-hours`.

## Problem it solves

Vietnam EVN tariffs are Time-of-Use (TOU): energy produced during **peak** windows is billed higher than **normal** hours, and by EVN rule **Sundays and public holidays have no peak tariff** — the whole day bills as normal. To bill and to show accurate savings, every inverter reading's contribution to lifetime generation must be attributed to the correct bucket.

Each `inverter_data` row carries the inverter's cumulative lifetime counter `generation_total` (kWh). The split adds two cumulative shadow columns:

| Column | Meaning |
|---|---|
| `generation_total` | Lifetime cumulative kWh reported by the inverter |
| `peak_generation` | Cumulative kWh produced during peak windows |
| `normal_generation` | Cumulative kWh produced outside peak windows |

**Core invariant** (holds at every row for a device):

```
peak_generation + normal_generation == generation_total − firstObservedTotal
```

`firstObservedTotal` is the `generation_total` at the first reading the pipeline ever saw for that device. The split is a *faithful shadow* of `generation_total`: it only redistributes the total between two buckets, never invents or drops energy. This mirrors the DQ-sweep design philosophy — touch the minimum needed, stay idempotent, keep the raw counter authoritative.

## Data flow

```
Config (once/run)              Live enrichment (per row)          Read-back (per request)
────────────────────           ──────────────────────────         ────────────────────────
energy.peak_hours setting      inverter_data rows (5-min)         daily savings / charts
  │                              │                                   │
  │ tolerant decode →            │ Accumulator.Observe               │ GetDayPeakNormalDelta
  │ PeakConfig (ranges +         │  ├ Classify(t) → peak?            │  (prev-day-close baseline)
  │ exclude dates/weekdays)      │  ├ delta = cur − prev             │       │
  ▼                              │  └ bucket += delta                │       ▼
Provider.Config          ──────► │ writer upserts peak/normal ──────► peak_generation /
 (seeds Accumulator)             │  (COALESCE preserves on NULL)      normal_generation columns
```

Two independent classifiers exist by design (see §5): the **authoritative ETL path** writes the durable columns; a separate **on-demand SQL path** samples window boundaries for charts.

## Configuration: `energy.peak_hours`

Peak windows and exclusions live in one `system_settings` row, key `energy.peak_hours` (`internal/modules/system/handler/settings_handler.go:16`), edited in **Admin → System Settings → Peak Hours** (`frontend/src/pages/Admin/SystemSettings.tsx`, `PeakHoursCard`).

### Value shape

```json
{
  "ranges": [
    { "start": "09:30", "end": "11:30", "label": "morning peak" },
    { "start": "17:00", "end": "20:00", "label": "evening peak" }
  ],
  "exclude_dates":    ["2026-01-01", "2026-04-30", "2026-05-01"],
  "exclude_weekdays": [0]
}
```

- `ranges` — peak windows in **Vietnam local time**, `"HH:MM"`. `start > end` crosses midnight; overlapping windows OR together.
- `exclude_dates` — `YYYY-MM-DD` holidays, compared against the reading's **local** Vietnam date.
- `exclude_weekdays` — integers `0..6`, **0 = Sunday … 6 = Saturday** (matches Go `time.Weekday` and JS `Date.getDay()`, so the same integers round-trip between backend and frontend with no remapping).

### Why excludes are day-level, not per-range

A holiday suppresses peak pricing for the *entire day*, regardless of which window would apply. Attaching an exclusion to an individual `range` would force repeating it on every range and risk them drifting out of sync. Modelling excludes as day-level gates that override all windows encodes EVN's rule directly.

### Why the tolerant decoder (no migration)

Historically the value was a **bare array** `[{start,end,label}, …]`. `PeakConfig.UnmarshalJSON` (`classify.go:40`) accepts **both** shapes: leading `[` → legacy array into `ranges` (no excludes); otherwise the object form. New code reads old stored values with **zero data migration**; the frontend upgrades a value to the object shape on the next save. `GET /system/internal/peak-hours` (`settings_handler.go:71`) returns the raw value verbatim; the pipeline decodes it through the same tolerant type (`provider.go:47`).

## Classification (`classify.go`)

`Classify(t, loc, cfg)` (`classify.go:72`) returns `Classification{Peak bool, Reason string}`; `InPeak` (`classify.go:140`) is its boolean projection. Precedence, **highest first**:

```
1. excluded weekday  → normal   (e.g. Sunday)
2. excluded date     → normal   (e.g. a holiday)
3. first matching peak window → peak
4. otherwise         → normal   (outside every window)
```

- **Why exclusions win over windows** — steps 1-2 short-circuit *before* the time check, so 10:00 on a Sunday or on 2026-01-01 is **normal even though 10:00 is inside a peak window**. That is EVN's "no peak tariff on Sundays/holidays" rule.
- **Why local-time throughout** — `generation_total` timestamps are UTC, but windows, dates and weekdays are all `Asia/Ho_Chi_Minh`. `Classify` converts once (`lt := t.In(loc)`) and derives hour, `YYYY-MM-DD`, and weekday from that single local time so all three checks agree on which local day the reading belongs to.
- **Why a `Reason` string** — billing on the wrong bucket is a money bug, so every attribution must be explainable. `Reason` (e.g. `peak: local 10:00 falls in window "morning peak" (09:30–11:30)`) is logged with each reading, so a disputed split traces to the exact rule without re-running anything.

## Accumulation (`accumulator.go`)

`Accumulator` derives the cumulative `(peak, normal)` per device from `generation_total` **deltas**. It is fed by the single inverter-writer goroutine and is mutex-guarded. `Observe` (`accumulator.go:84`) is the entry point.

### The delta model — why the whole delta goes to one bucket

```go
delta := *generationTotal - prevTotal
if Classify(t, loc, cfg).Peak { st.peak += delta } else { st.normal += delta }
```

The delta is **not** sub-divided across a window boundary. A cumulative counter only reports the *total* at each sample — it says nothing about how energy was distributed *between* samples. The reading's own instant is the best available proxy for when that energy was produced, and 5-minute sampling is frequent relative to multi-hour windows, so boundary mis-attribution is small and self-correcting.

### Why deltas apply unconditionally (even negative)

If `generation_total` dips (bad reading / counter reset), `delta` is negative and is applied verbatim. Clamping it would break the invariant `peak + normal == generation_total − firstObservedTotal`; mirroring it keeps the two columns consistent with the (possibly wrong) total by construction. A negative delta is surfaced at `Warn` but still applied. *(Note: unlike the DQ sweep, this layer does not judge whether a delta is "physical" — that is the DQ sweep's job. Peak/normal only faithfully splits whatever `generation_total` says.)*

### First sight — the only path that moves the split at constant total

When a device is absent from in-memory state, the reading is its "first sight": baseline is seeded at the current total and the split starts at `(0, 0)`. A brand-new inverter (total ≈ 0) accumulates cleanly; a mid-life device forgets its pre-monitoring history (unavoidable without a full backfill).

First sight is logged at **`Warn`** (`accumulator.go:111`) because it is the *only* path that changes the split while `generation_total` is unchanged (it resets to 0). For an **established** device, hitting first sight means it was **not seeded** this run (§ seeding) — its cumulative split would visibly jump down. The loud log distinguishes the benign new-device case from a seed-coverage bug.

### Seeding across runs — why it exists

The recurring pipeline is a one-shot process (~30-min cron), so in-memory state does not survive between runs. At startup the pipeline calls `GetLatestPeakNormalState` (`inverter_data_repository.go:330` — per device, the most recent row where `peak_generation IS NOT NULL`) and `Seed`s the accumulator (`cmd/pipeline/setup.go:167`) with `(generation_total, peak, normal, time)`, so accumulation **resumes** from the last persisted split instead of resetting to first-sight `(0,0)` every run. The seeded `time` becomes the device's **watermark**.

### The watermark and stale/duplicate readings — the critical branch

Each `(device, timestamp)` reading must be applied **exactly once, in chronological order**, or the running total drifts out of step with `generation_total`. The guard (`accumulator.go:135`):

```go
if !t.After(st.lastTime) {   // reading at/before the watermark
    return nil, nil          // ← no opinion: leave the row's split untouched
}
```

A reading at/before the watermark was already accounted for — a re-fetched/duplicate row or one arriving out of order. **Returning `(nil, nil)` here is load-bearing** (see the case study for the bug caused by returning the cumulative instead):

- Providers **re-send a window of recent history on every poll**; those rows arrive stale.
- Returning the current cumulative would let the writer stamp today's cumulative onto that (already-correct, smaller) historical row, and the upsert would **overwrite** the stored per-row split.
- Returning `(nil, nil)` means "no opinion" → writer writes NULL → the upsert's `COALESCE(EXCLUDED.x, existing)` **preserves** the stored value. The historical row is left untouched.

### The return contract

`Observe` returns `(nil, nil)` — *do not touch this row's split* — in exactly three cases: no ranges configured or no `generation_total` (`accumulator.go:86`), or a stale/duplicate reading (`accumulator.go:141`). It returns non-nil only when it actually advanced the split for a new, in-order reading (or seeded a first sight at 0). This binary contract is what lets the writer and the `COALESCE` upsert cooperate safely.

## Persistence: the COALESCE upsert

The writer assigns whatever `Observe` returns and buffers the row; `InsertBatch` (`inverter_data_repository.go:152`) upserts:

```sql
ON CONFLICT (device_id, time) DO UPDATE SET
   ...
   peak_generation   = COALESCE(EXCLUDED.peak_generation,   inverter_data.peak_generation),
   normal_generation = COALESCE(EXCLUDED.normal_generation, inverter_data.normal_generation)
```

The `COALESCE(EXCLUDED, existing)` is the key design choice: **a NULL from the pipeline never destroys a stored split.** So the correct behaviour for anything the accumulator is unsure about is simply to emit NULL, and the row keeps its existing value. This is the mechanism the stale-branch `(nil,nil)` relies on.

## Two classifier paths (which is authoritative)

| Path | Where | Windows source | Writes | Role |
|---|---|---|---|---|
| **Authoritative (ETL)** | `Accumulator` via `Classify`, fed by the pipeline writer | `energy.peak_hours` setting | `peak_generation` / `normal_generation` columns | The billed split |
| **On-demand (SQL sampling)** | `GetDataInPeakHour` (`inverter_data_repository.go:1220`) + `computePeakHourProduction` | `PeakHourDefinition[]` in the request | nothing (read model) | Solar-production peak/normal charts |

The ETL path produces the durable, billed columns as data streams in. The SQL path answers ad-hoc "how much during peak windows over this range" chart queries by sampling window boundaries, independent of the stored columns. They are separate concerns; the stored columns are the source of truth for money.

## Daily read-back: previous-day-close baseline

Daily savings (`GetDaySavingForDevice`, `inverter_data_service_savings.go:23`) derive a day's total/peak/normal kWh from the cumulative columns via `GetDayPeakNormalDelta` (`inverter_data_repository.go:1509`), using the **previous day's closing** cumulative as the day's **opening** baseline — not the day's own first reading.

Baseline precedence per metric: *previous day's close → else this day's first reading (device's first-ever day) → else the day's close (⇒ 0)*. Deltas clamp at 0 to absorb counter resets; each metric reads only rows where its column is non-NULL.

- **Why previous-day-close, not first-of-day** — a device offline overnight (19:00→05:00) has its first reading of the new day arrive late. Using that late reading as the opening baseline would drop or misattribute the generation between the previous day's last reading and the new day's first — making the split appear to "jump" in the morning. Carrying the previous day's *closing* cumulative attributes every kWh to exactly one day, once, and reads the split straight from the (correctly flat overnight) accumulator columns.
- **Why the `generation_today` fallback stays** — when the cumulative columns yield no production (unenriched / brand-new device), fall back to the inverter-reported `generation_today`, attributed to normal, so those devices still show a total instead of zero.

## Key constants

| Constant | Value | Location | Purpose |
|---|---|---|---|
| `PeakHoursSettingKey` | `"energy.peak_hours"` | `settings_handler.go:16` | The `system_settings` key holding windows + excludes |
| weekday encoding | `0=Sun … 6=Sat` | `classify.go` (`ExcludeWeekdays`) | Matches Go `time.Weekday` / JS `getDay()` — no remap between BE/FE |
| `offlineGapThreshold` | `2 * time.Hour` | `accumulator.go:17` | Gap above which a reading is logged as an offline→online resumption |
| timezone | `Asia/Ho_Chi_Minh` | passed as `loc` | All window/date/weekday evaluation is local |

## Observability

Every processed reading logs one structured line so a wrong split traces to the exact reading and rule:

- `local_time` — the Vietnam-local timestamp the classification is actually based on (vs raw UTC `time`).
- `classification` — the `Classify` reason (which window matched, or which exclusion applied).
- `calc` — the delta arithmetic and target bucket, e.g. `peak += 10.000 kWh (cur 15.000 − prev 5.000)`.
- `gap_since_prev` — wall-clock gap since the device's previous reading; a long gap flags an offline→online resumption (`accumulator.go:205`).

Severity is chosen so problems surface without debug spew: per-reading detail is `Debug`; counter dips (negative delta), offline-gap resumptions, and un-seeded first sights are `Warn`/`Info`.


## Fixed bugs (for history)

- **Whole-day split overwrite via stale re-fetch (the case study above).** `Observe`'s stale/duplicate branch returned the current cumulative instead of `(nil, nil)`; combined with providers re-sending recent history and the `COALESCE(EXCLUDED, existing)` upsert, every poll rewrote already-correct historical rows to the latest cumulative, collapsing whole days onto one value. Fixed by returning `(nil, nil)` for stale readings so the upsert preserves the stored per-row split (`accumulator.go:135-141`). Repairing already-corrupted rows requires a peak-normal backfill run (out of scope here).

- **Morning "jump" in daily savings after an overnight offline gap.** `GetDaySavingForDevice` computed a day's production from `last_of_day − first_of_day` and stubbed `peakKwh = 0`. After an offline night the day's own first reading is a wrong opening baseline. Fixed by `GetDayPeakNormalDelta` using the **previous day's closing** cumulative as the opening baseline and reading the real peak/normal split from the accumulator columns (`inverter_data_service_savings.go:23`, `inverter_data_repository.go:1509`).

- **`Ranges()` → `Config()` rename missed a tag-gated reference.** `cmd/pipeline/setup.go` compiles only under `-tags=initial|recurring|agg`, so a plain `go build ./...` skips it; a leftover `peakRanges` reference surfaced only in the Docker `-tags=initial` build. Fixed to `peakConfig.Ranges`. Lesson: verify pipeline edits with `go build -tags=initial ./cmd/pipeline`.
