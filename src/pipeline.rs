use crate::etl::OCDS_SOURCE_ID;
use crate::warehouse;
use duckdb::{params, Connection};
use reqwest::Client;
use serde_json::Value;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const ETENDERS_FILES_URL: &str = "https://data.etenders.gov.za/Home/GetFiles";
pub const ETENDERS_DOWNLOAD_URL: &str = "https://data.etenders.gov.za/Home/DownloadFile/";

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone)]
pub struct MonthlyFile {
    pub month_name: String,
    pub file_name: String,
}

/// List the official monthly release files from the eTenders transparency
/// portal, newest first. The page loads its table via a DataTables-style
/// POST, so we mimic that request rather than scraping HTML.
pub async fn list_monthly_files(client: &Client) -> Result<Vec<MonthlyFile>, BoxError> {
    let response = client
        .post(ETENDERS_FILES_URL)
        .header(
            "Content-Type",
            "application/x-www-form-urlencoded; charset=UTF-8",
        )
        .body("sEcho=1&iDisplayStart=0&iDisplayLength=200")
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(format!(
            "eTenders file list returned HTTP {}",
            response.status()
        )
        .into());
    }
    let data: Value = response.json().await?;
    let rows = data
        .get("aaData")
        .and_then(Value::as_array)
        .ok_or("eTenders file list response did not contain aaData")?;

    let mut files = Vec::new();
    for row in rows {
        let month_name = row
            .get("monthName")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let link = row
            .get("downloadLink")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let json_file = link
            .split("fileName=")
            .skip(1)
            .filter_map(|rest| rest.split('\'').next())
            .find(|name| name.ends_with(".json"));
        if let Some(file_name) = json_file {
            files.push(MonthlyFile {
                month_name,
                file_name: file_name.to_string(),
            });
        }
    }
    Ok(files)
}

/// A monthly file counts as ingested once a completed run recorded its file
/// name, so re-running the pipeline skips months that are already loaded.
pub fn monthly_file_ingested(conn: &Connection, file_name: &str) -> Result<bool, BoxError> {
    let mut stmt = conn.prepare(
        "SELECT COUNT(*) FROM ingestion_runs
         WHERE source_id = ?1 AND status = 'completed' AND date_to = ?2",
    )?;
    let count: i64 = stmt.query_row(params![OCDS_SOURCE_ID, file_name], |row| row.get(0))?;
    Ok(count > 0)
}

/// Download a monthly file into `data_dir` (reusing a previously downloaded
/// copy), returning the local path.
pub async fn download_monthly_file(
    client: &Client,
    file_name: &str,
    data_dir: &Path,
) -> Result<PathBuf, BoxError> {
    std::fs::create_dir_all(data_dir)?;
    let dest = data_dir.join(file_name);
    if dest.exists() && dest.metadata()?.len() > 0 {
        return Ok(dest);
    }
    let url = format!("{ETENDERS_DOWNLOAD_URL}?fileName={file_name}");
    let response = client.get(&url).send().await?;
    if !response.status().is_success() {
        return Err(format!("download of {file_name} returned HTTP {}", response.status()).into());
    }
    let bytes = response.bytes().await?;
    if bytes.is_empty() {
        return Err(format!("download of {file_name} was empty").into());
    }
    std::fs::write(&dest, bytes)?;
    Ok(dest)
}

/// Store releases with `ingestion_runs` bookkeeping. Returns
/// (received, stored, awards).
pub fn ingest_releases(
    conn: &mut Connection,
    releases: &[Value],
    source_url: &str,
    date_from: &str,
    date_to: &str,
) -> Result<(i64, i64, i64), BoxError> {
    let run_id = format!(
        "etl-{}-{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
        std::process::id()
    );
    warehouse::start_ingestion_run(conn, &run_id, date_from, date_to)?;
    match warehouse::store_releases(conn, &run_id, releases, source_url) {
        Ok(summary) => {
            warehouse::finish_ingestion_run(
                conn,
                &run_id,
                "completed",
                releases.len() as i64,
                summary.releases_stored as i64,
                summary.awards_stored as i64,
                None,
            )?;
            Ok((
                releases.len() as i64,
                summary.releases_stored as i64,
                summary.awards_stored as i64,
            ))
        }
        Err(error) => {
            warehouse::finish_ingestion_run(
                conn,
                &run_id,
                "failed",
                releases.len() as i64,
                0,
                0,
                Some(&error.to_string()),
            )?;
            Err(Box::new(error))
        }
    }
}
