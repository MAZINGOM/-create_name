# South African Tenders Analytics (Rust)

Backend for a public tender-transparency application, built with Rust, Axum, Tokio, and DuckDB. It provides normalized tenders, companies, awards, closing-date history, source provenance, and disclosed-value statistics, plus an official fiscal money-flow layer (national/provincial budgets and municipal finances) with audit outcomes.

## What this foundation provides

- A versioned `/api/v1` HTTP API with consistent JSON error responses.
- Normalized companies, tenders, awards, and multiple suppliers per award.
- Explicit tender dates: publication, submission opening, submission closing, and bid opening where a source provides it.
- Closing-date history in `tender_events`; extensions are recorded instead of overwriting the previous value without evidence.
- Raw release payloads in `tender_releases` and ETL run records in `ingestion_runs`.
- Official-identifier matching when an identifier exists, with normalized-name fallback when it does not.
- Statistics that separate `total_zar` (total disclosed ZAR value) from `missing_amount_awards`. Missing amounts are not converted to zero.
- Source URLs and retrieval timestamps in API responses.
- Database work executed off Tokio's request worker threads.

## Run the API

The crate is compiled optimized (`opt-level = 2`) even in dev builds via a profile override, so the plain dev binary is the recommended way to run it day-to-day:

```sh
cargo run --bin create_name
```

A full release build compiles DuckDB's bundled C++ at `-O3`, which takes a long time on first build; it makes sense only for a production deployment:

```sh
cargo build --release --bin create_name
DB_PATH=tenders.duckdb ./target/release/create_name
```

Defaults:

- `DB_PATH`: `tenders.duckdb`
- `BIND_ADDR`: `0.0.0.0:3000`

Both variables are optional. The server creates the Phase 1 tables on startup but does not download data automatically.

## Load fiscal money-flow data

The fiscal importer loads the official hierarchy and budgets from public sources, no credentials required:

- <https://vulekamali.gov.za> — national and provincial departments, programme-level appropriations (main and adjusted).
- <https://municipalmoney.gov.za> — municipal geography, income/spending budgets and actuals, equitable share and conditional grants, UIFW percentages, liquidity and revenue-management indicators (cash coverage, cash balance, debtors collection rate, repairs & maintenance, contracted services share), and audit outcomes.

Run it against the same database the API uses:

```sh
DB_PATH=tenders.duckdb cargo run --bin fiscal-import
```

It loads `fiscal_units` (country, provinces, national and provincial departments, municipalities), `fiscal_allocations`, `municipal_financials`, `audit_opinions`, and a heuristic `buyer_unit_map` linking eTenders buyer names to fiscal units. Mappings carry an explicit match type (`exact` or `unique_name_containment`); unmatched buyers are left unmapped rather than guessed. As of the latest import: 463 units, 10,700 budget allocations, 292 municipal financial records, 1,168 audit opinions, 65 mapped buyers, 114 unmatched buyers.

Budget values that a source does not publish stay `null` — they are never estimated or synthesized.

## Load data

### Automated pipeline (recommended)

One command refreshes everything against the same database:

```sh
DB_PATH=tenders.duckdb cargo run --bin sync
```

`sync` runs, in order:

1. **Monthly tenders** — lists the official monthly release files from
   <https://data.etenders.gov.za/Home/ReleasesFiles>, downloads each monthly
   JSON not yet ingested into `data/`, and stores it with `ingestion_runs`
   bookkeeping. Already-ingested months are skipped, so the command is
   idempotent. The monthly CSV exports are not used: they are not reliably
   quoted, so fields misalign; the JSON export is the canonical monthly file.
2. **Fiscal money-flow data** — the Vulekamali + Municipal Money import
   described below (`--no-fiscal` to skip).
3. **Municipal UIFW expenditure** — the National Treasury `uifwexp` cube import described below (`--no-uifw` to skip).
4. **National quarterly expenditure** — any files passed with
   `--national <csv>` (see below).
5. **Buyer-review export** — writes `data/unmatched-buyers.csv` (see
   `buyer-map` below) so the review file always reflects current data.

Flags: `--limit N` (ingest at most N missing months), `--skip-tenders`,
`--no-fiscal`, `--no-uifw`, `--data-dir <dir>`.

To keep the pipeline on a schedule, point a cron entry at the built binary
(the dev build is fine): `DB_PATH=/path/to/tenders.duckdb /path/to/create_name/target/debug/sync`.

### Official monthly JSON (manual mode)

National Treasury publishes monthly OCDS JSON, CSV, and XLSX files at <https://data.etenders.gov.za/Home/ReleasesFiles>. Download a JSON file and run:

```sh
DB_PATH=tenders.duckdb cargo run --bin etl -- --file /path/to/01012024.json
```

Then start the API with the same `DB_PATH`.

Monthly files use a top-level `Releases` array and supplier fields such as `Name` and `SupplierID`; the importer supports these and standard OCDS field names. A file can also be a top-level JSON array or an object with lowercase `releases`.

Important source gaps in monthly files:

- `award_date` remains `null` when the award itself has no date. A contract `dateSigned` is not relabelled as an award date.
- Buyer province is not consistently present. It remains `null` unless a structured address supplies it.
- `CreateDate` on an eTenders supplier object is not used as a company's registration date. Company registration dates require a reliable company-registry source.
- Bids, tender amounts, and awards are not all disclosed, and source amounts of zero are retained as published.

### National quarterly expenditure

National Treasury publishes quarterly national expenditure files (vote ×
programme × economic-classification grain, with `Budget`, `AdjustmentBudget`,
monthly and `Q1`–`Q4` columns, and `Financial_Year`). Import one or more:

```sh
DB_PATH=tenders.duckdb cargo run --bin national-import -- "/path/to/2026-27-Q2 National.csv"
```

Rows are aggregated to vote × programme × econ-class-L1 × quarter in
`national_expenditure`; re-importing a file replaces its previous rows.
Amounts the source leaves blank or dashes stay `null` — they are never
estimated — and published zeros are retained. The Q-file released at the
start of a quarter often contains budgets only, with actuals still blank;
those import with `actual` null rather than as zero.

### Buyer-mapping review tooling (Phase 2, automated)

Export the unmatched eTenders buyer names (with tender counts, award counts,
disclosed ZAR, provinces, and sample tender titles) for manual/official
review:

```sh
DB_PATH=tenders.duckdb cargo run --bin buyer-map -- export unmatched-buyers.csv
```

After review, load confirmed mappings back (columns `buyer_name,unit_id` —
the `unit_id` of a fiscal unit, e.g. `national:the-presidency`):

```sh
DB_PATH=tenders.duckdb cargo run --bin buyer-map -- import reviewed.csv
```

Imported mappings are stored with `match_type = 'manual'`, so the heuristic
rebuild never overwrites them; unknown unit IDs are rejected. `sync` also
refreshes the export on every run.

### Municipal UIFW expenditure (Phase 2)

National Treasury's Municipal Finance Data portal
(<https://municipaldata.treasury.gov.za>) publishes a `uifwexp` cube of
municipal unauthorised, irregular, fruitless and wasteful expenditure, drawn
from audited annual financial statement disclosures. It is the confirmed
machine-readable counterpart to the AGSA MFMA general reports (which are
PDF-only):

```sh
DB_PATH=tenders.duckdb cargo run --bin uifw-import
```

The cube returns full history, so each import replaces `municipal_uifw`,
keyed by demarcation code × financial year × item (`unauthorised`,
`irregular`, `fruitless`), linked to `fiscal_units.municipality_code`.

Audit language matters: irregular expenditure is expenditure incurred in
contravention of procurement legislation — it is not automatically
corruption. Values are stored as published, under the source's own labels.

### OCDS API mode

```sh
DB_PATH=tenders.duckdb ETL_MAX_PAGES=10 ETL_PAGE_SIZE=2 cargo run --bin etl -- 2024-01-01 2024-01-02
```

The API source is `https://ocds-api.etenders.gov.za/api/OCDSReleases`, using `PageNumber` and `PageSize` query parameters.

The upstream list endpoint currently returns HTTP 500 for some pages containing award records. The ETL does **not** silently skip failed pages: after bounded retries it fails the run and records the error in `ingestion_runs`. Defaults are therefore deliberately conservative (`ETL_PAGE_SIZE=2`, `ETL_MAX_PAGES=10`). For complete monthly award data, prefer monthly files.

## Date semantics

Timestamps are retained in ISO-8601 string form as supplied by the source, and API consumers should handle time zones explicitly.

- `published_at`: `tender.datePublished` if present, otherwise the OCDS release `date`.
- `submissions_open_at`: `tender.tenderPeriod.startDate`.
- `closing_at`: the current known `tender.tenderPeriod.endDate`; later releases update it.
- `bid_opening_at`: populated only when a structured bid-opening date exists. It is not assumed to equal `submissions_open_at`.
- `award_date`: award `date` only.

Initial closing dates and later changes produce `closing_date_set` and `closing_date_changed` events. Re-importing unchanged data does not create new change events.

## API endpoints

### Service and status

- `GET /healthz`: process health.
- `GET /api/v1/status`: record counts and `last_successful_ingestion_at`.

### Tenders

`GET /api/v1/tenders` supports these query parameters:

- `province` and `status`: case-insensitive exact matches.
- `field`, `buyer`, and `company`: partial case-insensitive matches. `company` matches canonical company names or exact internal company IDs.
- `published_from`, `published_to`, `closing_from`, and `closing_to`: inclusive ISO string bounds.
- `limit`: default 50, range 1–200.
- `offset`: default 0.

The response contains `items`, `limit`, `offset`, and `next_offset`. `next_offset` is `null` on the last page.

`GET /api/v1/tenders/{tender_id}` returns the tender, classifications, awards with all linked suppliers, and closing-date events.

### Fiscal money flow

- `GET /api/v1/fiscal/tree`: the official fiscal hierarchy as a nested tree — country root, provinces, national and provincial departments, municipalities — with current main/adjusted budgets and latest audited spend where published.
- `GET /api/v1/fiscal/units/{unit_id}`: one unit with programme allocations, municipal financials and UIFW signals, audit opinions, procurement totals, tenders, and top awarded companies linked through `buyer_unit_map`. Unknown unit IDs return 404.

Unit IDs are stable strings such as `country:south-africa`, `national:national-treasury`, `province:gauteng`, and `municipality:TSH`.

### Companies and statistics

- `GET /api/v1/companies/{company_id}?limit=50`: company details, award statistics, and recent awards.
- `GET /api/v1/stats/companies?limit=100`: companies ranked by disclosed ZAR award value.
- `GET /api/v1/stats/provinces`: awards grouped by buyer province, with `Unspecified` when province is missing.
- `GET /api/v1/stats/fields`: awards grouped by primary tender field, with `Unspecified` when missing.

Statistics responses include a `meta` object with record counts and last successful ingestion time.

Legacy read routes `/top-companies` and `/province-stats` still respond, using the new tables. Their `total_zar` field is nullable when no disclosed ZAR amounts exist.

`GET /director-stats` now returns HTTP 501 with `director_data_unavailable`. It no longer serves the hard-coded `SAMPLE DIRECTOR` values.

## Storage tables

New Phase 1 tables use these names, so pre-existing legacy tables are left untouched:

- `companies`
- `tenders`
- `tender_classifications`
- `tender_awards`
- `tender_award_suppliers`
- `tender_events`
- `tender_releases`
- `ingestion_runs`
- `fiscal_units`
- `fiscal_allocations`
- `municipal_financials`
- `audit_opinions`
- `buyer_unit_map`
- `national_expenditure`
- `municipal_uifw`
- `national_government_debt`

Only amounts whose currency is explicitly `ZAR` are included in `amount_zar` and disclosed ZAR statistics. Non-ZAR amounts are retained in `amount` and `currency` but are not silently converted.

## Roadmap — next phases

### Phase 2: data quality and coverage (no external credentials needed)

1. **Buyer-mapping review tooling.** Done — automated via `buyer-map export` / `buyer-map import` (see above). Reviewers extend `buyer_unit_map` with `match_type = 'manual'`; the heuristic rebuild never overwrites manual rows. Never guess mappings.
2. **AGSA irregular-expenditure integration.** Source investigation complete (2026-12-22). The AGSA MFMA/PFMA general reports are PDF-only (<https://www.agsa.co.za/reporting/mfmareports.aspx>, stable storage paths such as `/storage/app/media/reporting/mfma-2025/mfma_report_2024_25.pdf>). The confirmed machine-readable counterpart is National Treasury's `uifwexp` cube on the Municipal Finance Data portal — audited AFS disclosures, updated yearly, data through FY2025 at investigation time. Importer built: `uifw-import` (table `municipal_uifw`). Language stays precise: irregular expenditure is not automatically corruption.
3. **National debt and debt-service cost feed.** Done — importer built (`debt-import`, table `national_government_debt`, investigation 2026-12-22, source confirmed 2026-12-26). The SARB Quarterly Bulletin statistical tables (which contain the statement of national government debt) are published as XLSX downloads. The generic "Download information from XLSX data files" page renders its attachments client-side, but each year has a resolver page that returns plain HTML with direct links to the latest issue:

   `https://www.resbank.co.za/en/home/publications/publication-detail-pages/quarterly-bulletins/download-information-from-xlsx-data-files/{year}/-download-information-from-xlsx-data-files`

   Attachment paths look like `/content/dam/sarb/publications/quarterly-bulletins/download-information-from-xlsx-data-files/{year}/{month}/03Kbp4 Public Finance {Month} {Year}.zip`, but filenames vary in spacing and sometimes carry an `updated` suffix — the importer parses the resolver page rather than constructing filenames. The zip contains one XLSX per KBP section; the Public Finance pack is a flat matrix (column A = period `YYYYMM00`, header row = KBP series codes, sheets split by frequency suffix: M/K/J/F). Series labels come from SARB's metadata endpoint: `https://www.resbank.co.za/bin/sarb/custom/downloadfacility?onlineDownload=classSearch&classSearchWildCard={KBPcode}` (returns JSON with `classDescription`). The importer pins four monthly series, each verified against the QB public-finance tables and the endpoint's own labels: `KBP4114M` total gross loan debt, `KBP4105M` total domestic debt, `KBP4108M` total foreign debt (domestic + foreign reconciles exactly with gross), and `KBP4599M` national government interest expenditure (debt-service cost, available from 1990). Amounts are R millions as published; periods the source leaves blank stay absent. The Money Flow page is designed to display this at the country root.

   ```sh
   DB_PATH=tenders.duckdb cargo run --bin debt-import
   ```

### Phase 3: company enrichment (requires authorized access)

4. **CIPC/company-registry enrichment** for registration dates and company identities, retaining source and effective dates.
5. **Director data** and time-bounded `company_directors` relationships. Do not infer connections or publish uncertain person merges as fact.
6. **Subcontractor relationships** with document/page evidence.
7. **B-BBEE/ownership records** at company level, from a verified source.

### Throughout every phase

8. Any demographic data only after a documented lawful basis and privacy review; never infer race.

## Known gaps

- The country root node does not synthesize an aggregate national budget from department budgets; department and unit values are shown only as published.
- 135 eTenders buyer names remain unmapped (as of the July 2026 ingest) and are excluded from fiscal-unit procurement totals rather than guessed. `data/unmatched-buyers.csv` from `buyer-map export` is the review worklist.

## Performance notes

- Procurement aggregation for a fiscal unit is filtered in SQL through the stored `tenders.buyer_name_norm` column (joined to `buyer_unit_map`). The API backfills missing buyer norms at startup, and the ETL backfills them after every ingest, so the read path never normalizes names row-by-row.
- Fiscal unit detail responses are capped at 2,000 linked tenders (counted within that cap); raise the cap only after re-testing with full national data.

## Checks

```sh
cargo fmt --check
cargo check --all-targets
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```
