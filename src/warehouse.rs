use crate::etl::{parse_release, release_identifiers, OCDS_SOURCE_ID};
use crate::models::{stable_id, CompanyRecord, ParsedAward, TenderRecord};
use duckdb::{params, Connection, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy)]
pub struct StoreSummary {
    pub releases_stored: usize,
    pub awards_stored: usize,
}

struct StagedAward {
    tender_id: String,
    release_id: String,
    parsed: ParsedAward,
}

pub fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS companies (
            company_id TEXT PRIMARY KEY,
            canonical_name TEXT NOT NULL,
            normalized_name TEXT NOT NULL,
            identifier_scheme TEXT,
            identifier_value TEXT,
            registration_date TEXT,
            province TEXT,
            source_id TEXT NOT NULL DEFAULT 'etenders-ocds',
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS tenders (
            tender_id TEXT PRIMARY KEY,
            ocid TEXT,
            release_id TEXT NOT NULL,
            title TEXT,
            description TEXT,
            status TEXT,
            procurement_method TEXT,
            buyer_name TEXT,
            buyer_name_norm TEXT,
            buyer_identifier TEXT,
            province TEXT,
            municipality TEXT,
            primary_field TEXT,
            published_at TEXT,
            submissions_open_at TEXT,
            closing_at TEXT,
            bid_opening_at TEXT,
            estimated_amount DOUBLE,
            currency TEXT,
            source_id TEXT NOT NULL DEFAULT 'etenders-ocds',
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS tender_classifications (
            tender_id TEXT NOT NULL,
            scheme TEXT,
            code TEXT,
            description TEXT
        );

        CREATE TABLE IF NOT EXISTS tender_awards (
            award_id TEXT PRIMARY KEY,
            tender_id TEXT NOT NULL,
            release_id TEXT NOT NULL,
            award_date TEXT,
            status TEXT,
            amount DOUBLE,
            currency TEXT,
            amount_zar DOUBLE,
            source_id TEXT NOT NULL DEFAULT 'etenders-ocds',
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS tender_award_suppliers (
            award_id TEXT NOT NULL,
            company_id TEXT NOT NULL,
            supplier_name TEXT NOT NULL,
            PRIMARY KEY (award_id, company_id)
        );

        CREATE TABLE IF NOT EXISTS tender_events (
            event_id TEXT PRIMARY KEY,
            tender_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            occurred_at TEXT,
            detail TEXT,
            source_id TEXT NOT NULL DEFAULT 'etenders-ocds',
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS tender_releases (
            release_id TEXT PRIMARY KEY,
            tender_id TEXT,
            payload TEXT NOT NULL,
            source_id TEXT NOT NULL DEFAULT 'etenders-ocds',
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS ingestion_runs (
            run_id TEXT PRIMARY KEY,
            source_id TEXT NOT NULL,
            date_from TEXT NOT NULL,
            date_to TEXT NOT NULL,
            started_at TEXT,
            finished_at TEXT,
            status TEXT NOT NULL,
            releases_received BIGINT NOT NULL DEFAULT 0,
            releases_stored BIGINT NOT NULL DEFAULT 0,
            awards_stored BIGINT NOT NULL DEFAULT 0,
            error_message TEXT
        );

        CREATE TABLE IF NOT EXISTS fiscal_units (
            unit_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            name_norm TEXT NOT NULL,
            unit_type TEXT NOT NULL,
            sphere TEXT NOT NULL,
            parent_unit_id TEXT,
            province TEXT,
            vote_number INTEGER,
            municipality_code TEXT,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            url_path TEXT,
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS fiscal_allocations (
            allocation_id TEXT PRIMARY KEY,
            unit_id TEXT NOT NULL,
            financial_year INTEGER NOT NULL,
            phase TEXT NOT NULL,
            programme TEXT,
            amount DOUBLE NOT NULL,
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE TABLE IF NOT EXISTS municipal_financials (
            unit_id TEXT NOT NULL,
            financial_year INTEGER NOT NULL,
            income_budget DOUBLE,
            income_actual DOUBLE,
            spending_budget DOUBLE,
            spending_actual DOUBLE,
            operating_variance_percent DOUBLE,
            capital_variance_percent DOUBLE,
            uifw_expenditure_percent DOUBLE,
            cash_coverage_months DOUBLE,
            cash_balance_zar DOUBLE,
            debtors_collection_rate_percent DOUBLE,
            repairs_maintenance_percent DOUBLE,
            contracted_services_percent DOUBLE,
            equitable_share DOUBLE,
            national_conditional_grants DOUBLE,
            source_url TEXT,
            retrieved_at TEXT,
            PRIMARY KEY (unit_id, financial_year)
        );

        CREATE TABLE IF NOT EXISTS audit_opinions (
            unit_id TEXT NOT NULL,
            financial_year INTEGER NOT NULL,
            rating TEXT,
            result TEXT,
            report_url TEXT,
            source_url TEXT,
            retrieved_at TEXT,
            PRIMARY KEY (unit_id, financial_year)
        );

        CREATE TABLE IF NOT EXISTS buyer_unit_map (
            buyer_name TEXT PRIMARY KEY,
            buyer_name_norm TEXT NOT NULL,
            unit_id TEXT,
            match_type TEXT NOT NULL,
            source_url TEXT,
            retrieved_at TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_tender_classifications_tender_id
            ON tender_classifications(tender_id);
        CREATE INDEX IF NOT EXISTS idx_fiscal_allocations_unit_year
            ON fiscal_allocations(unit_id, financial_year);
        CREATE INDEX IF NOT EXISTS idx_buyer_unit_map_unit
            ON buyer_unit_map(unit_id);
        "#,
    )?;
    ensure_column(conn, "tenders", "buyer_name_norm", "TEXT")?;
    ensure_column(conn, "fiscal_units", "name_norm", "TEXT")?;
    ensure_column(
        conn,
        "municipal_financials",
        "cash_coverage_months",
        "DOUBLE",
    )?;
    ensure_column(conn, "municipal_financials", "cash_balance_zar", "DOUBLE")?;
    ensure_column(
        conn,
        "municipal_financials",
        "debtors_collection_rate_percent",
        "DOUBLE",
    )?;
    ensure_column(
        conn,
        "municipal_financials",
        "repairs_maintenance_percent",
        "DOUBLE",
    )?;
    ensure_column(
        conn,
        "municipal_financials",
        "contracted_services_percent",
        "DOUBLE",
    )?;
    ensure_municipal_financials_order(conn)?;
    crate::national::init_national_expenditure_table(conn)?;
    crate::uifw::init_uifw_table(conn)?;
    Ok(())
}

/// `ensure_column` appends new columns at the end of an existing table, but
/// the row appender binds values positionally. Rebuild the table (preserving
/// rows) whenever the physical column order does not match the canonical
/// order used by the appender and the CREATE statement above.
fn ensure_municipal_financials_order(conn: &Connection) -> Result<()> {
    const CANONICAL: [&str; 18] = [
        "unit_id",
        "financial_year",
        "income_budget",
        "income_actual",
        "spending_budget",
        "spending_actual",
        "operating_variance_percent",
        "capital_variance_percent",
        "uifw_expenditure_percent",
        "cash_coverage_months",
        "cash_balance_zar",
        "debtors_collection_rate_percent",
        "repairs_maintenance_percent",
        "contracted_services_percent",
        "equitable_share",
        "national_conditional_grants",
        "source_url",
        "retrieved_at",
    ];

    let mut stmt = conn.prepare("PRAGMA table_info(municipal_financials)")?;
    let order = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<Vec<_>>>()?;
    drop(stmt);
    if order == CANONICAL {
        return Ok(());
    }

    conn.execute_batch(
        r#"
        CREATE TABLE municipal_financials_migration (
            unit_id TEXT NOT NULL,
            financial_year INTEGER NOT NULL,
            income_budget DOUBLE,
            income_actual DOUBLE,
            spending_budget DOUBLE,
            spending_actual DOUBLE,
            operating_variance_percent DOUBLE,
            capital_variance_percent DOUBLE,
            uifw_expenditure_percent DOUBLE,
            cash_coverage_months DOUBLE,
            cash_balance_zar DOUBLE,
            debtors_collection_rate_percent DOUBLE,
            repairs_maintenance_percent DOUBLE,
            contracted_services_percent DOUBLE,
            equitable_share DOUBLE,
            national_conditional_grants DOUBLE,
            source_url TEXT,
            retrieved_at TEXT,
            PRIMARY KEY (unit_id, financial_year)
        );
        INSERT INTO municipal_financials_migration (
            unit_id, financial_year, income_budget, income_actual,
            spending_budget, spending_actual, operating_variance_percent,
            capital_variance_percent, uifw_expenditure_percent, cash_coverage_months,
            cash_balance_zar, debtors_collection_rate_percent, repairs_maintenance_percent,
            contracted_services_percent, equitable_share, national_conditional_grants,
            source_url, retrieved_at
        )
        SELECT
            unit_id, financial_year, income_budget, income_actual,
            spending_budget, spending_actual, operating_variance_percent,
            capital_variance_percent, uifw_expenditure_percent, cash_coverage_months,
            cash_balance_zar, debtors_collection_rate_percent, repairs_maintenance_percent,
            contracted_services_percent, equitable_share, national_conditional_grants,
            source_url, retrieved_at
        FROM municipal_financials;
        DROP TABLE municipal_financials;
        ALTER TABLE municipal_financials_migration RENAME TO municipal_financials;
        "#,
    )?;
    Ok(())
}

fn ensure_column(conn: &Connection, table: &str, column: &str, definition: &str) -> Result<()> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let names = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<Vec<_>>>()?;
    drop(stmt);
    if !names.iter().any(|name| name == column) {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {definition}"),
            [],
        )?;
    }
    Ok(())
}

pub fn start_ingestion_run(
    conn: &Connection,
    run_id: &str,
    date_from: &str,
    date_to: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO ingestion_runs
         (run_id, source_id, date_from, date_to, started_at, status)
         VALUES (?1, ?2, ?3, ?4, CAST(current_timestamp AS VARCHAR), 'running')",
        params![run_id, OCDS_SOURCE_ID, date_from, date_to],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn finish_ingestion_run(
    conn: &Connection,
    run_id: &str,
    status: &str,
    releases_received: i64,
    releases_stored: i64,
    awards_stored: i64,
    error_message: Option<&str>,
) -> Result<()> {
    conn.execute(
        "UPDATE ingestion_runs
         SET finished_at = CAST(current_timestamp AS VARCHAR),
             status = ?2,
             releases_received = ?3,
             releases_stored = ?4,
             awards_stored = ?5,
             error_message = ?6
         WHERE run_id = ?1",
        params![
            run_id,
            status,
            releases_received,
            releases_stored,
            awards_stored,
            error_message
        ],
    )?;
    Ok(())
}

pub fn store_releases(
    conn: &mut Connection,
    run_id: &str,
    releases: &[Value],
    source_url: &str,
) -> Result<StoreSummary> {
    let tx = conn.transaction()?;
    create_stage_tables(&tx)?;

    let mut raw_releases: HashMap<String, (String, String)> = HashMap::new();
    let mut companies: HashMap<String, CompanyRecord> = HashMap::new();
    let mut tenders: HashMap<String, TenderRecord> = HashMap::new();
    let mut awards: HashMap<String, StagedAward> = HashMap::new();
    let mut classifications = HashMap::new();
    let mut releases_stored = 0;

    for raw in releases {
        let (release_id, fallback_tender_id) = release_identifiers(raw);
        let raw_json = raw.to_string();
        raw_releases.insert(release_id, (fallback_tender_id, raw_json));

        let Some(parsed) = parse_release(raw) else {
            continue;
        };
        releases_stored += 1;

        for company in parsed.awards.iter().flat_map(|award| &award.suppliers) {
            companies
                .entry(company.company_id.clone())
                .and_modify(|existing| merge_company(existing, company))
                .or_insert_with(|| company.clone());
        }

        for parsed_award in &parsed.awards {
            let award_id = parsed_award.award.award_id.clone();
            awards
                .entry(award_id)
                .and_modify(|existing| {
                    existing.release_id = parsed.tender.release_id.clone();
                    merge_award(&mut existing.parsed.award, &parsed_award.award);
                    existing.parsed.suppliers = parsed_award.suppliers.clone();
                })
                .or_insert_with(|| StagedAward {
                    tender_id: parsed.tender.tender_id.clone(),
                    release_id: parsed.tender.release_id.clone(),
                    parsed: parsed_award.clone(),
                });
        }

        tenders
            .entry(parsed.tender.tender_id.clone())
            .and_modify(|existing| merge_tender(existing, &parsed.tender))
            .or_insert_with(|| parsed.tender.clone());

        if !parsed.classifications.is_empty() {
            classifications.insert(
                parsed.tender.tender_id.clone(),
                parsed.classifications.clone(),
            );
        }
    }

    populate_stage_tables(
        &tx,
        &raw_releases,
        &companies,
        &tenders,
        &awards,
        &classifications,
        source_url,
    )?;

    let existing_closings: HashMap<String, Option<String>> = {
        let mut stmt = tx.prepare("SELECT tender_id, closing_at FROM tenders")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect::<Result<Vec<_>>>()?.into_iter().collect()
    };

    let mut events = Vec::new();
    for tender in tenders.values() {
        let existing = existing_closings.get(&tender.tender_id);
        let new_closing = tender.closing_at.as_ref();
        match (existing, new_closing) {
            (None, Some(closing)) => {
                let detail = json!({ "value": closing }).to_string();
                events.push((
                    stable_id("event", &format!("{run_id}:{}:set", tender.tender_id)),
                    tender.tender_id.clone(),
                    "closing_date_set".to_string(),
                    detail,
                    source_url.to_string(),
                ));
            }
            (Some(old), Some(new_closing)) if old.as_ref() != Some(new_closing) => {
                let detail = json!({ "from": old, "to": new_closing }).to_string();
                events.push((
                    stable_id(
                        "event",
                        &format!("{run_id}:{}:change:{detail}", tender.tender_id),
                    ),
                    tender.tender_id.clone(),
                    "closing_date_changed".to_string(),
                    detail,
                    source_url.to_string(),
                ));
            }
            _ => {}
        }
    }

    {
        let mut appender = tx.appender("stage_events")?;
        for (event_id, tender_id, event_type, detail, source_url) in &events {
            appender.append_row(params![event_id, tender_id, event_type, detail, source_url])?;
        }
        appender.flush()?;
    }

    tx.execute_batch(
        r#"
        INSERT INTO tender_releases
            (release_id, tender_id, payload, source_url, retrieved_at)
        SELECT release_id, tender_id, payload, source_url, CAST(current_timestamp AS VARCHAR)
        FROM stage_releases
        ON CONFLICT (release_id) DO UPDATE SET
            tender_id = excluded.tender_id,
            payload = excluded.payload,
            source_url = excluded.source_url,
            retrieved_at = excluded.retrieved_at;

        INSERT INTO companies
            (company_id, canonical_name, normalized_name, identifier_scheme, identifier_value,
             registration_date, province, source_url, retrieved_at)
        SELECT company_id, canonical_name, normalized_name, identifier_scheme, identifier_value,
               registration_date, province, source_url, CAST(current_timestamp AS VARCHAR)
        FROM stage_companies
        ON CONFLICT (company_id) DO UPDATE SET
            canonical_name = excluded.canonical_name,
            normalized_name = excluded.normalized_name,
            identifier_scheme = COALESCE(excluded.identifier_scheme, companies.identifier_scheme),
            identifier_value = COALESCE(excluded.identifier_value, companies.identifier_value),
            registration_date = COALESCE(excluded.registration_date, companies.registration_date),
            province = COALESCE(excluded.province, companies.province),
            source_url = excluded.source_url,
            retrieved_at = excluded.retrieved_at;

        INSERT INTO tenders
            (tender_id, ocid, release_id, title, description, status, procurement_method,
             buyer_name, buyer_identifier, province, municipality, primary_field, published_at,
             submissions_open_at, closing_at, bid_opening_at, estimated_amount, currency,
             source_url, retrieved_at)
        SELECT tender_id, ocid, release_id, title, description, status, procurement_method,
               buyer_name, buyer_identifier, province, municipality, primary_field, published_at,
               submissions_open_at, closing_at, bid_opening_at, estimated_amount, currency,
               source_url, CAST(current_timestamp AS VARCHAR)
        FROM stage_tenders
        ON CONFLICT (tender_id) DO UPDATE SET
            ocid = COALESCE(excluded.ocid, tenders.ocid),
            release_id = excluded.release_id,
            title = COALESCE(excluded.title, tenders.title),
            description = COALESCE(excluded.description, tenders.description),
            status = COALESCE(excluded.status, tenders.status),
            procurement_method = COALESCE(excluded.procurement_method, tenders.procurement_method),
            buyer_name = COALESCE(excluded.buyer_name, tenders.buyer_name),
            buyer_identifier = COALESCE(excluded.buyer_identifier, tenders.buyer_identifier),
            province = COALESCE(excluded.province, tenders.province),
            municipality = COALESCE(excluded.municipality, tenders.municipality),
            primary_field = COALESCE(excluded.primary_field, tenders.primary_field),
            published_at = COALESCE(excluded.published_at, tenders.published_at),
            submissions_open_at = COALESCE(excluded.submissions_open_at, tenders.submissions_open_at),
            closing_at = COALESCE(excluded.closing_at, tenders.closing_at),
            bid_opening_at = COALESCE(excluded.bid_opening_at, tenders.bid_opening_at),
            estimated_amount = COALESCE(excluded.estimated_amount, tenders.estimated_amount),
            currency = COALESCE(excluded.currency, tenders.currency),
            source_url = excluded.source_url,
            retrieved_at = excluded.retrieved_at;

        INSERT INTO tender_awards
            (award_id, tender_id, release_id, award_date, status, amount, currency, amount_zar,
             source_url, retrieved_at)
        SELECT award_id, tender_id, release_id, award_date, status, amount, currency, amount_zar,
               source_url, CAST(current_timestamp AS VARCHAR)
        FROM stage_awards
        ON CONFLICT (award_id) DO UPDATE SET
            tender_id = excluded.tender_id,
            release_id = excluded.release_id,
            award_date = COALESCE(excluded.award_date, tender_awards.award_date),
            status = COALESCE(excluded.status, tender_awards.status),
            amount = COALESCE(excluded.amount, tender_awards.amount),
            currency = COALESCE(excluded.currency, tender_awards.currency),
            amount_zar = COALESCE(excluded.amount_zar, tender_awards.amount_zar),
            source_url = excluded.source_url,
            retrieved_at = excluded.retrieved_at;

        DELETE FROM tender_award_suppliers
        WHERE award_id IN (SELECT award_id FROM stage_awards);

        INSERT INTO tender_award_suppliers (award_id, company_id, supplier_name)
        SELECT award_id, company_id, supplier_name FROM stage_award_suppliers;

        DELETE FROM tender_classifications
        WHERE tender_id IN (SELECT DISTINCT tender_id FROM stage_classifications);

        INSERT INTO tender_classifications (tender_id, scheme, code, description)
        SELECT tender_id, scheme, code, description FROM stage_classifications;

        INSERT INTO tender_events
            (event_id, tender_id, event_type, occurred_at, detail, source_url, retrieved_at)
        SELECT event_id, tender_id, event_type, CAST(current_timestamp AS VARCHAR), detail,
               source_url, CAST(current_timestamp AS VARCHAR)
        FROM stage_events
        ON CONFLICT (event_id) DO NOTHING;
        "#,
    )?;

    drop_stage_tables(&tx)?;
    tx.commit()?;

    backfill_buyer_name_norms(conn)?;

    Ok(StoreSummary {
        releases_stored,
        awards_stored: awards.len(),
    })
}

/// Fill `buyer_name_norm` for tenders that arrived without one (for example
/// via ETL before the fiscal buyer map was built). Existing norms are never
/// overwritten, so this is safe to run after every ingest.
pub fn backfill_buyer_name_norms(conn: &Connection) -> Result<usize> {
    let mut stmt = conn.prepare(
        "SELECT tender_id, buyer_name FROM tenders
         WHERE buyer_name IS NOT NULL AND buyer_name_norm IS NULL",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>>>()?;
    drop(stmt);

    let mut update =
        conn.prepare("UPDATE tenders SET buyer_name_norm = ?1 WHERE tender_id = ?2")?;
    let mut updated = 0;
    for (tender_id, buyer_name) in &rows {
        update.execute(params![
            crate::fiscal::normalize_name(buyer_name).as_str(),
            tender_id.as_str()
        ])?;
        updated += 1;
    }
    Ok(updated)
}

fn create_stage_tables(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        DROP TABLE IF EXISTS stage_releases;
        DROP TABLE IF EXISTS stage_companies;
        DROP TABLE IF EXISTS stage_tenders;
        DROP TABLE IF EXISTS stage_awards;
        DROP TABLE IF EXISTS stage_award_suppliers;
        DROP TABLE IF EXISTS stage_classifications;
        DROP TABLE IF EXISTS stage_events;

        CREATE TABLE stage_releases (
            release_id TEXT, tender_id TEXT, payload TEXT, source_url TEXT
        );
        CREATE TABLE stage_companies (
            company_id TEXT, canonical_name TEXT, normalized_name TEXT,
            identifier_scheme TEXT, identifier_value TEXT, registration_date TEXT,
            province TEXT, source_url TEXT
        );
        CREATE TABLE stage_tenders (
            tender_id TEXT, ocid TEXT, release_id TEXT, title TEXT, description TEXT,
            status TEXT, procurement_method TEXT, buyer_name TEXT, buyer_identifier TEXT,
            province TEXT, municipality TEXT, primary_field TEXT, published_at TEXT,
            submissions_open_at TEXT, closing_at TEXT, bid_opening_at TEXT,
            estimated_amount DOUBLE, currency TEXT, source_url TEXT
        );
        CREATE TABLE stage_awards (
            award_id TEXT, tender_id TEXT, release_id TEXT, award_date TEXT, status TEXT,
            amount DOUBLE, currency TEXT, amount_zar DOUBLE, source_url TEXT
        );
        CREATE TABLE stage_award_suppliers (
            award_id TEXT, company_id TEXT, supplier_name TEXT
        );
        CREATE TABLE stage_classifications (
            tender_id TEXT, scheme TEXT, code TEXT, description TEXT
        );
        CREATE TABLE stage_events (
            event_id TEXT, tender_id TEXT, event_type TEXT, detail TEXT, source_url TEXT
        );
        "#,
    )
}

fn drop_stage_tables(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        DROP TABLE stage_releases;
        DROP TABLE stage_companies;
        DROP TABLE stage_tenders;
        DROP TABLE stage_awards;
        DROP TABLE stage_award_suppliers;
        DROP TABLE stage_classifications;
        DROP TABLE stage_events;
        "#,
    )
}

#[allow(clippy::too_many_arguments)]
fn populate_stage_tables(
    conn: &Connection,
    raw_releases: &HashMap<String, (String, String)>,
    companies: &HashMap<String, CompanyRecord>,
    tenders: &HashMap<String, TenderRecord>,
    awards: &HashMap<String, StagedAward>,
    classifications: &HashMap<String, Vec<crate::models::Classification>>,
    source_url: &str,
) -> Result<()> {
    {
        let mut appender = conn.appender("stage_releases")?;
        for (release_id, (tender_id, payload)) in raw_releases {
            appender.append_row(params![release_id, tender_id, payload, source_url])?;
        }
        appender.flush()?;
    }
    {
        let mut appender = conn.appender("stage_companies")?;
        for company in companies.values() {
            appender.append_row(params![
                company.company_id,
                company.name,
                company.normalized_name,
                company.identifier_scheme,
                company.identifier_value,
                company.registration_date,
                company.province,
                source_url
            ])?;
        }
        appender.flush()?;
    }
    {
        let mut appender = conn.appender("stage_tenders")?;
        for tender in tenders.values() {
            appender.append_row(params![
                tender.tender_id,
                tender.ocid,
                tender.release_id,
                tender.title,
                tender.description,
                tender.status,
                tender.procurement_method,
                tender.buyer_name,
                tender.buyer_identifier,
                tender.province,
                tender.municipality,
                tender.primary_field,
                tender.published_at,
                tender.submissions_open_at,
                tender.closing_at,
                tender.bid_opening_at,
                tender.estimated_amount,
                tender.currency,
                source_url
            ])?;
        }
        appender.flush()?;
    }
    {
        let mut appender = conn.appender("stage_awards")?;
        for (award_id, staged) in awards {
            let award = &staged.parsed.award;
            appender.append_row(params![
                award_id,
                staged.tender_id,
                staged.release_id,
                award.award_date,
                award.status,
                award.amount,
                award.currency,
                award.amount_zar,
                source_url
            ])?;
        }
        appender.flush()?;
    }
    {
        let mut appender = conn.appender("stage_award_suppliers")?;
        for (award_id, staged) in awards {
            for company in &staged.parsed.suppliers {
                appender.append_row(params![award_id, company.company_id, company.name])?;
            }
        }
        appender.flush()?;
    }
    {
        let mut appender = conn.appender("stage_classifications")?;
        for (tender_id, items) in classifications {
            for item in items {
                appender.append_row(params![
                    tender_id,
                    item.scheme,
                    item.code,
                    item.description
                ])?;
            }
        }
        appender.flush()?;
    }
    Ok(())
}

fn merge_company(target: &mut CompanyRecord, source: &CompanyRecord) {
    target.name = source.name.clone();
    target.normalized_name = source.normalized_name.clone();
    merge_option(&mut target.identifier_scheme, &source.identifier_scheme);
    merge_option(&mut target.identifier_value, &source.identifier_value);
    merge_option(&mut target.registration_date, &source.registration_date);
    merge_option(&mut target.province, &source.province);
}

fn merge_tender(target: &mut TenderRecord, source: &TenderRecord) {
    target.release_id = source.release_id.clone();
    merge_option(&mut target.ocid, &source.ocid);
    merge_option(&mut target.title, &source.title);
    merge_option(&mut target.description, &source.description);
    merge_option(&mut target.status, &source.status);
    merge_option(&mut target.procurement_method, &source.procurement_method);
    merge_option(&mut target.buyer_name, &source.buyer_name);
    merge_option(&mut target.buyer_identifier, &source.buyer_identifier);
    merge_option(&mut target.province, &source.province);
    merge_option(&mut target.municipality, &source.municipality);
    merge_option(&mut target.primary_field, &source.primary_field);
    merge_option(&mut target.published_at, &source.published_at);
    merge_option(&mut target.submissions_open_at, &source.submissions_open_at);
    merge_option(&mut target.closing_at, &source.closing_at);
    merge_option(&mut target.bid_opening_at, &source.bid_opening_at);
    merge_option(&mut target.estimated_amount, &source.estimated_amount);
    merge_option(&mut target.currency, &source.currency);
}

fn merge_award(target: &mut crate::models::AwardRecord, source: &crate::models::AwardRecord) {
    merge_option(&mut target.award_date, &source.award_date);
    merge_option(&mut target.status, &source.status);
    merge_option(&mut target.amount, &source.amount);
    merge_option(&mut target.currency, &source.currency);
    merge_option(&mut target.amount_zar, &source.amount_zar);
}

fn merge_option<T: Clone>(target: &mut Option<T>, source: &Option<T>) {
    if source.is_some() {
        *target = source.clone();
    }
}
