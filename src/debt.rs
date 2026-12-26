use duckdb::{params, Connection, Result as DuckResult};
use regex::Regex;
use reqwest::Client;
use std::error::Error;
use std::io::{Cursor, Read};

/// Per-year resolver page: plain HTML listing the latest Quarterly Bulletin
/// issue's XLSX pack attachments. Filenames vary between issues (spacing,
/// `updated` suffixes), so the importer parses this page instead of
/// constructing URLs.
pub const RESOLVER_URL_TEMPLATE: &str = "https://www.resbank.co.za/en/home/publications/publication-detail-pages/quarterly-bulletins/download-information-from-xlsx-data-files/{year}/-download-information-from-xlsx-data-files";

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone, Copy)]
struct SeriesSpec {
    code: &'static str,
    label: &'static str,
}

/// Monthly series from the KBP4 Public Finance pack, verified against the
/// Quarterly Bulletin "National government debt" tables (2026-12-26).
/// Labels are SARB's own descriptions from the metadata endpoint
/// (`/bin/sarb/custom/downloadfacility?onlineDownload=classSearch`).
const SERIES: [SeriesSpec; 4] = [
    SeriesSpec {
        code: "KBP4114M",
        label: "Total gross loan debt of national government",
    },
    SeriesSpec {
        code: "KBP4105M",
        label: "Total domestic debt of national government",
    },
    SeriesSpec {
        code: "KBP4108M",
        label: "Total foreign debt of national government",
    },
    SeriesSpec {
        code: "KBP4599M",
        label: "National government expenditure: interest (debt-service cost)",
    },
];

#[derive(Debug, Clone)]
pub struct NationalDebtSummary {
    pub issue_label: String,
    pub source_url: String,
    pub periods: usize,
    pub first_period: Option<String>,
    pub last_period: Option<String>,
}

/// Import the national government debt statement from the SARB Quarterly
/// Bulletin KBP4 Public Finance pack. Amounts are R millions as published;
/// missing periods are omitted rather than estimated. Each import replaces
/// the imported series, keyed by period.
pub async fn import_national_debt(
    conn: &mut Connection,
    client: &Client,
) -> Result<NationalDebtSummary, BoxError> {
    let year = current_year();
    let resolver_url = RESOLVER_URL_TEMPLATE.replace("{year}", &year.to_string());
    let page = http_get_text(client, &resolver_url).await?;
    let pack_path = find_kbp4_pack_link(&page)
        .ok_or_else(|| format!("no KBP4 Public Finance pack link found on {resolver_url}"))?;
    let pack_url = format!("https://www.resbank.co.za{pack_path}");

    let pack_bytes = http_get_bytes(client, &pack_url).await?;
    let issue_label = issue_label_from_path(&pack_path);
    let points = extract_series(&pack_bytes)?;
    if points.is_empty() {
        return Err("KBP4 pack contained none of the expected series"
            .to_string()
            .into());
    }

    let retrieved_at = current_timestamp(conn)?;
    let tx = conn.transaction()?;
    {
        let codes = SERIES
            .iter()
            .map(|spec| format!("'{}'", spec.code))
            .collect::<Vec<_>>()
            .join(", ");
        tx.execute(
            &format!("DELETE FROM national_government_debt WHERE series_code IN ({codes})"),
            [],
        )?;
        let mut appender = tx.appender("national_government_debt")?;
        for point in &points {
            appender.append_row(params![
                point.period.as_str(),
                point.series_code.as_str(),
                point.label.as_str(),
                point.amount,
                "ZAR millions",
                issue_label.as_str(),
                pack_url.as_str(),
                retrieved_at.as_str(),
            ])?;
        }
        appender.flush()?;
    }
    tx.commit()?;

    let periods = points.iter().map(|point| point.period.clone());
    Ok(NationalDebtSummary {
        issue_label,
        source_url: pack_url,
        periods: points.len(),
        first_period: periods.clone().min(),
        last_period: periods.max(),
    })
}

#[derive(Debug, Clone)]
struct DebtPoint {
    period: String,
    series_code: String,
    label: String,
    amount: f64,
}

async fn http_get_text(client: &Client, url: &str) -> Result<String, BoxError> {
    let response = client.get(url).send().await?;
    if !response.status().is_success() {
        return Err(format!("GET {url} returned HTTP {}", response.status()).into());
    }
    Ok(response.text().await?)
}

async fn http_get_bytes(client: &Client, url: &str) -> Result<Vec<u8>, BoxError> {
    let response = client.get(url).send().await?;
    if !response.status().is_success() {
        return Err(format!("GET {url} returned HTTP {}", response.status()).into());
    }
    Ok(response.bytes().await?.to_vec())
}

fn find_kbp4_pack_link(page: &str) -> Option<String> {
    let href = Regex::new(
        r#"href="([^"]*download-information-from-xlsx-data-files/[^"]*Kbp4[^"]*\.zip)""#,
    )
    .ok()?;
    href.captures(page).and_then(|captures| {
        captures
            .get(1)
            .map(|link| link.as_str().replace("&amp;", "&"))
    })
}

fn issue_label_from_path(path: &str) -> String {
    let file = path.rsplit('/').next().unwrap_or(path);
    let decoded = file.replace("%20", " ");
    let stem = decoded.strip_suffix(".zip").unwrap_or(&decoded);
    stem.chars()
        .filter(|ch| ch.is_alphanumeric() || ch.is_whitespace())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Read the nested XLSX inside the KBP4 zip and pull the wanted monthly
/// series out of whichever sheet carries them (column A = period `YYYYMM00`,
/// header row = KBP series codes).
fn extract_series(pack_bytes: &[u8]) -> Result<Vec<DebtPoint>, BoxError> {
    let mut pack = zip::ZipArchive::new(Cursor::new(pack_bytes))?;
    let mut xlsx_bytes = None;
    for index in 0..pack.len() {
        let mut entry = pack.by_index(index)?;
        if entry.name().to_lowercase().ends_with(".xlsx") {
            let mut buffer = Vec::new();
            entry.read_to_end(&mut buffer)?;
            xlsx_bytes = Some(buffer);
            break;
        }
    }
    let xlsx_bytes = xlsx_bytes.ok_or("KBP4 pack did not contain an XLSX file")?;

    let mut workbook = zip::ZipArchive::new(Cursor::new(&xlsx_bytes))?;
    let mut shared_strings = Vec::new();
    for index in 0..workbook.len() {
        let mut entry = workbook.by_index(index)?;
        if entry.name() == "xl/sharedStrings.xml" {
            let mut text = String::new();
            entry.read_to_string(&mut text)?;
            shared_strings = parse_shared_strings(&text);
            break;
        }
    }

    for index in 0..workbook.len() {
        let mut entry = workbook.by_index(index)?;
        let name = entry.name().to_string();
        if !name.starts_with("xl/worksheets/sheet") {
            continue;
        }
        let mut text = String::new();
        entry.read_to_string(&mut text)?;
        if let Some(points) = parse_sheet(&text, &shared_strings) {
            return Ok(points);
        }
    }
    Err("no worksheet contained the expected KBP monthly series".into())
}

fn parse_shared_strings(xml: &str) -> Vec<String> {
    let item = Regex::new(r"<si>(.*?)</si>").expect("shared string item regex");
    let text_tag = Regex::new(r"<t[^>]*>([^<]*)</t>").expect("shared string text regex");
    item.captures_iter(xml)
        .map(|outer| {
            let joined = text_tag
                .captures_iter(outer.get(1).map(|m| m.as_str()).unwrap_or(""))
                .filter_map(|inner| inner.get(1).map(|m| m.as_str().to_string()))
                .collect::<Vec<_>>()
                .join("");
            decode_entities(&joined)
        })
        .collect()
}

fn parse_sheet(xml: &str, shared_strings: &[String]) -> Option<Vec<DebtPoint>> {
    let row_re = Regex::new(r"<row[^>]*>(.*?)</row>").expect("row regex");
    let cell_re = Regex::new(r#"<c r="([A-Z]+)\d+"(?: t="(\w+)")?[^>]*>(?:<v>([^<]*)</v>)?"#)
        .expect("cell regex");
    let mut rows = row_re.captures_iter(xml).map(|cap| {
        cap.get(1)
            .map(|m| m.as_str().to_string())
            .unwrap_or_default()
    });
    let header_row = rows.next()?;
    let mut columns: Vec<(String, SeriesSpec)> = Vec::new();
    for cap in cell_re.captures_iter(&header_row) {
        let column = cap.get(1)?.as_str().to_string();
        let value = cell_value(&cap, shared_strings)?;
        if let Some(spec) = SERIES.iter().find(|spec| spec.code == value) {
            columns.push((column, *spec));
        }
    }
    if columns.len() != SERIES.len() {
        return None;
    }

    let mut points = Vec::new();
    for row in rows {
        let mut period: Option<String> = None;
        let mut amounts: Vec<Option<f64>> = vec![None; columns.len()];
        for cap in cell_re.captures_iter(&row) {
            let column = match cap.get(1) {
                Some(m) => m.as_str(),
                None => continue,
            };
            if column == "A" {
                if let Some(value) = cap.get(3) {
                    period = Some(value.as_str().trim_end_matches(".0").to_string());
                }
                continue;
            }
            if let Some(position) = columns.iter().position(|(name, _)| name == column) {
                amounts[position] = cap
                    .get(3)
                    .and_then(|value| value.as_str().parse::<f64>().ok());
            }
        }
        let period = match period {
            Some(period) if period.len() == 8 => period,
            _ => continue,
        };
        for ((_, spec), amount) in columns.iter().zip(amounts) {
            if let Some(amount) = amount {
                points.push(DebtPoint {
                    period: period.clone(),
                    series_code: spec.code.to_string(),
                    label: spec.label.to_string(),
                    amount,
                });
            }
        }
    }
    Some(points)
}

fn cell_value<'a>(cap: &regex::Captures<'a>, shared_strings: &[String]) -> Option<String> {
    let value = cap.get(3)?.as_str();
    if cap.get(2).map(|m| m.as_str()) == Some("s") {
        shared_strings
            .get(value.parse::<usize>().ok()?)
            .cloned()
            .or_else(|| Some(value.to_string()))
    } else {
        Some(value.to_string())
    }
}

fn decode_entities(text: &str) -> String {
    text.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
}

fn current_year() -> i64 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365 + era * 400
}

fn current_timestamp(conn: &Connection) -> DuckResult<String> {
    conn.query_row("SELECT CAST(current_timestamp AS VARCHAR)", [], |row| {
        row.get(0)
    })
}

pub fn init_national_debt_table(conn: &Connection) -> DuckResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS national_government_debt (
            period TEXT NOT NULL,
            series_code TEXT NOT NULL,
            label TEXT NOT NULL,
            amount DOUBLE NOT NULL,
            unit TEXT NOT NULL,
            issue_label TEXT,
            source_url TEXT,
            retrieved_at TEXT,
            PRIMARY KEY (period, series_code)
        );
        CREATE INDEX IF NOT EXISTS idx_national_debt_period
        ON national_government_debt(period);
        "#,
    )
}
