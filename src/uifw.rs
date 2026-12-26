use duckdb::{params, Connection, Result as DuckResult};
use reqwest::Client;
use serde_json::Value;
use std::error::Error;

pub const UIFW_CUBE_URL: &str = "https://municipaldata.treasury.gov.za/api/cubes/uifwexp/facts";
const PAGE_SIZE: usize = 1000;
const KNOWN_ITEMS: [&str; 3] = ["unauthorised", "irregular", "fruitless"];

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone, Copy)]
pub struct UifwSummary {
    pub records: usize,
    pub municipalities: usize,
    pub first_year: Option<i64>,
    pub last_year: Option<i64>,
}

#[derive(Debug, Clone)]
struct UifwRecord {
    demarcation_code: String,
    financial_year: i64,
    item_code: String,
    item_label: Option<String>,
    amount: Option<f64>,
}

/// Import municipal unauthorised, irregular, fruitless and wasteful
/// expenditure from the National Treasury Municipal Finance Data `uifwexp`
/// cube (audited annual financial statement disclosures, updated yearly).
/// The cube returns full history, so each import replaces the table.
///
/// Audit language matters: irregular expenditure is expenditure incurred in
/// contravention of procurement legislation — it is not automatically
/// corruption. Values are stored as published, with the source's own labels.
pub async fn import_uifw(conn: &mut Connection, client: &Client) -> Result<UifwSummary, BoxError> {
    let records = fetch_all_facts(client).await?;
    if records.is_empty() {
        return Err("uifwexp cube returned no facts".into());
    }

    let tx = conn.transaction()?;
    tx.execute("DELETE FROM municipal_uifw", [])?;
    {
        let mut appender = tx.appender("municipal_uifw")?;
        for record in &records {
            appender.append_row(params![
                record.demarcation_code.as_str(),
                record.financial_year,
                record.item_code.as_str(),
                record.item_label.as_deref(),
                record.amount,
                UIFW_CUBE_URL,
                current_timestamp(&tx)?
            ])?;
        }
        appender.flush()?;
    }
    tx.commit()?;

    let municipalities = records
        .iter()
        .map(|record| record.demarcation_code.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len();
    let years = records.iter().map(|record| record.financial_year);
    Ok(UifwSummary {
        records: records.len(),
        municipalities,
        first_year: years.clone().min(),
        last_year: years.max(),
    })
}

async fn fetch_all_facts(client: &Client) -> Result<Vec<UifwRecord>, BoxError> {
    let mut records = Vec::new();
    let mut page = 1;
    loop {
        let response = client
            .get(UIFW_CUBE_URL)
            .query(&[("pagesize", PAGE_SIZE.to_string()), ("page", page.to_string())])
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(format!("uifwexp facts page {page} returned HTTP {}", response.status()).into());
        }
        let data: Value = response.json().await?;
        let facts = data
            .get("data")
            .and_then(Value::as_array)
            .ok_or("uifwexp response did not contain a data array")?;
        let total = data
            .get("total_fact_count")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize;
        if facts.is_empty() {
            break;
        }

        for fact in facts {
            let demarcation_code = fact
                .get("demarcation.code")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string();
            let financial_year = match fact
                .get("financial_year_end.year")
                .and_then(Value::as_i64)
            {
                Some(year) => year,
                None => continue,
            };
            let item_code = fact
                .get("item.code")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string();
            if demarcation_code.is_empty() || !KNOWN_ITEMS.contains(&item_code.as_str()) {
                continue;
            }
            let amount = fact.get("amount").and_then(|value| match value {
                Value::Number(number) => number.as_f64(),
                Value::String(text) => text.trim().replace(' ', "").parse().ok(),
                _ => None,
            });
            records.push(UifwRecord {
                demarcation_code,
                financial_year,
                item_code,
                item_label: fact
                    .get("item.label")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|label| !label.is_empty())
                    .map(str::to_string),
                amount,
            });
        }

        if records.len() >= total || facts.len() < PAGE_SIZE {
            break;
        }
        page += 1;
    }
    Ok(records)
}

fn current_timestamp(conn: &Connection) -> DuckResult<String> {
    conn.query_row("SELECT CAST(current_timestamp AS VARCHAR)", [], |row| {
        row.get(0)
    })
}

pub fn init_uifw_table(conn: &Connection) -> DuckResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS municipal_uifw (
            demarcation_code TEXT NOT NULL,
            financial_year INTEGER NOT NULL,
            item_code TEXT NOT NULL,
            item_label TEXT,
            amount DOUBLE,
            source_url TEXT,
            retrieved_at TEXT,
            PRIMARY KEY (demarcation_code, financial_year, item_code)
        );
        CREATE INDEX IF NOT EXISTS idx_municipal_uifw_year
        ON municipal_uifw(financial_year);
        "#,
    )
}
