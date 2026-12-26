use crate::models::stable_id;
use duckdb::{params, Connection, Result as DuckResult};
use std::collections::HashMap;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

type BoxError = Box<dyn Error + Send + Sync>;

const QUARTERS: [(&str, &str); 4] = [("Q1", "Q1"), ("Q2", "Q2"), ("Q3", "Q3"), ("Q4", "Q4")];

#[derive(Debug, Clone, Copy)]
pub struct NationalImportSummary {
    pub rows: usize,
    pub votes: usize,
    pub financial_year: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AggKey {
    vote_number: i64,
    department: String,
    programme_number: i64,
    programme: String,
    econ_class_l1: Option<String>,
    quarter: String,
}

#[derive(Debug, Clone, Copy, Default)]
struct AggVal {
    budget: Option<f64>,
    adjustment_budget: Option<f64>,
    actual: Option<f64>,
}

fn parse_amount(raw: &str) -> Option<f64> {
    let cleaned: String = raw.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.is_empty() || cleaned == "-" || cleaned == "--" {
        return None;
    }
    cleaned.parse::<f64>().ok()
}

fn parse_year(raw: &str) -> Option<i64> {
    raw.split('/').next()?.trim().parse().ok()
}

/// Import a National Treasury quarterly national expenditure CSV (the
/// "Vote No#,Department,Programme…,Q1…Q4,Financial_Year" layout published for
/// Vulekamali) into `national_expenditure`, aggregated to
/// vote × programme × econ-class-L1 × quarter. Re-importing the same file
/// replaces its previous rows. Amounts a source leaves blank or dashes stay
/// `null`; published zeros are retained.
pub fn import_national_expenditure(
    conn: &mut Connection,
    csv_path: &Path,
    source_url: &str,
) -> Result<NationalImportSummary, BoxError> {
    let source_file = csv_path
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| "national-expenditure.csv".to_string());

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_reader(LossyUtf8Reader::new(File::open(csv_path)?));
    let headers = reader
        .headers()?
        .iter()
        .map(|h| h.trim().to_string())
        .collect::<Vec<_>>();

    let mut aggregated: HashMap<AggKey, AggVal> = HashMap::new();
    let mut financial_year: Option<i64> = None;

    for record in reader.records() {
        let record = record?;
        let get = |name: &str| -> &str {
            headers
                .iter()
                .position(|h| h == name)
                .and_then(|index| record.get(index))
                .unwrap_or("")
        };

        let vote_number = match get("Vote No#").trim().parse::<i64>() {
            Ok(vote) => vote,
            Err(_) => continue,
        };
        let year = match parse_year(get("Financial_Year")) {
            Some(year) => year,
            None => continue,
        };
        financial_year = Some(financial_year.unwrap_or(year));
        if financial_year != Some(year) {
            return Err(format!(
                "{} mixes financial years ({year} after {})",
                csv_path.display(),
                financial_year.unwrap_or_default()
            )
            .into());
        }

        let department = get("Department").trim().to_string();
        let programme = get("Programme").trim().to_string();
        let programme_number = get("Programme No#").trim().parse::<i64>().unwrap_or(0);
        let econ_class_l1 = {
            let value = get("econClass_L1").trim();
            (!value.is_empty()).then(|| value.to_string())
        };

        for (quarter_column, quarter) in QUARTERS {
            let actual = parse_amount(get(quarter_column));
            let budget = parse_amount(get("Budget"));
            let adjustment_budget = parse_amount(get("AdjustmentBudget"));
            if actual.is_none() && budget.is_none() && adjustment_budget.is_none() {
                continue;
            }
            let key = AggKey {
                vote_number,
                department: department.clone(),
                programme_number,
                programme: programme.clone(),
                econ_class_l1: econ_class_l1.clone(),
                quarter: quarter.to_string(),
            };
            let value = aggregated.entry(key).or_default();
            value.budget = add_optional(value.budget, budget);
            value.adjustment_budget = add_optional(value.adjustment_budget, adjustment_budget);
            value.actual = add_optional(value.actual, actual);
        }
    }

    if aggregated.is_empty() {
        return Err(format!("{} contained no expenditure rows", csv_path.display()).into());
    }

    let tx = conn.transaction()?;
    tx.execute(
        "DELETE FROM national_expenditure WHERE source_file = ?1",
        params![source_file],
    )?;
    {
        let mut appender = tx.appender("national_expenditure")?;
        for (key, value) in &aggregated {
            let record_id = stable_id(
                "nationalexp",
                &format!(
                    "{}:{}:{}:{}:{}:{}",
                    source_file,
                    key.vote_number,
                    key.programme_number,
                    key.econ_class_l1.as_deref().unwrap_or(""),
                    key.quarter,
                    financial_year.unwrap_or_default()
                ),
            );
            appender.append_row(params![
                record_id,
                financial_year.unwrap_or_default(),
                key.vote_number,
                key.department.as_str(),
                key.programme_number,
                key.programme.as_str(),
                key.econ_class_l1.as_deref(),
                key.quarter.as_str(),
                value.budget,
                value.adjustment_budget,
                value.actual,
                source_file.as_str(),
                source_url,
                current_timestamp(&tx)?
            ])?;
        }
        appender.flush()?;
    }
    tx.commit()?;

    let votes = aggregated
        .keys()
        .map(|key| key.vote_number)
        .collect::<std::collections::HashSet<_>>()
        .len();
    Ok(NationalImportSummary {
        rows: aggregated.len(),
        votes,
        financial_year,
    })
}

fn add_optional(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a + b),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn current_timestamp(conn: &Connection) -> DuckResult<String> {
    conn.query_row("SELECT CAST(current_timestamp AS VARCHAR)", [], |row| {
        row.get(0)
    })
}

/// Treasury CSV exports are not always valid UTF-8. Transcode lossily in
/// large chunks so invalid source bytes become U+FFFD instead of failing
/// the import. Up to 3 trailing bytes are held back while more input may
/// follow, so a multi-byte character split across chunks is never mangled.
struct LossyUtf8Reader<R: Read> {
    inner: R,
    pending: Vec<u8>,
    decoded: Vec<u8>,
    position: usize,
}

impl<R: Read> LossyUtf8Reader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            pending: Vec::new(),
            decoded: Vec::new(),
            position: 0,
        }
    }
}

impl<R: Read> Read for LossyUtf8Reader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.position < self.decoded.len() {
                let take = (self.decoded.len() - self.position).min(out.len());
                out[..take].copy_from_slice(&self.decoded[self.position..self.position + take]);
                self.position += take;
                return Ok(take);
            }

            let mut chunk = std::mem::take(&mut self.pending);
            let base = chunk.len();
            chunk.resize(base + 1_048_576, 0);
            let read = self.inner.read(&mut chunk[base..])?;
            chunk.truncate(base + read);
            if chunk.is_empty() {
                return Ok(0);
            }
            let hold = if read == 0 { 0 } else { chunk.len().min(3) };
            let split = chunk.len() - hold;
            self.pending = chunk[split..].to_vec();
            self.decoded = String::from_utf8_lossy(&chunk[..split]).into_owned().into_bytes();
            self.position = 0;
        }
    }
}

pub fn init_national_expenditure_table(conn: &Connection) -> DuckResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS national_expenditure (
            record_id TEXT PRIMARY KEY,
            financial_year INTEGER NOT NULL,
            vote_number INTEGER,
            department TEXT,
            programme_number INTEGER,
            programme TEXT,
            econ_class_l1 TEXT,
            quarter TEXT NOT NULL,
            budget DOUBLE,
            adjustment_budget DOUBLE,
            actual DOUBLE,
            source_file TEXT NOT NULL,
            source_url TEXT,
            retrieved_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_national_expenditure_vote_year
        ON national_expenditure(vote_number, financial_year);
        "#,
    )
}
