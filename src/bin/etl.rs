use create_name::{etl, warehouse};
use duckdb::Connection;
use reqwest::Client;
use serde_json::Value;
use std::error::Error;
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type BoxError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let max_pages = env_usize("ETL_MAX_PAGES", 10)?.max(1);
    let page_size = env_usize("ETL_PAGE_SIZE", 2)?.clamp(1, 500);
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());

    enum Source {
        Api {
            date_from: String,
            date_to: String,
            source_url: String,
        },
        File {
            path: String,
            source_url: String,
        },
    }

    let source = match args.as_slice() {
        [flag, path] if flag == "--file" => Source::File {
            source_url: format!("file://{path}"),
            path: path.clone(),
        },
        [date_from, date_to] => {
            let source_url = format!(
                "{}?dateFrom={date_from}&dateTo={date_to}&PageSize={page_size}",
                etl::OCDS_BASE
            );
            Source::Api {
                date_from: date_from.clone(),
                date_to: date_to.clone(),
                source_url,
            }
        }
        _ => return Err(usage_error().into()),
    };

    let mut conn = Connection::open(&db_path)?;
    warehouse::init_db(&conn)?;

    let run_id = format!(
        "etl-{}-{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
        std::process::id()
    );
    match &source {
        Source::Api {
            date_from, date_to, ..
        } => {
            warehouse::start_ingestion_run(&conn, &run_id, date_from, date_to)?;
        }
        Source::File { path, .. } => {
            let file_name = Path::new(path)
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_else(|| "bulk-file".to_string());
            warehouse::start_ingestion_run(&conn, &run_id, "bulk-file", &file_name)?;
        }
    }

    let source_url = match &source {
        Source::Api { source_url, .. } | Source::File { source_url, .. } => source_url.clone(),
    };
    let date_range = match &source {
        Source::Api {
            date_from, date_to, ..
        } => format!("{date_from} to {date_to}"),
        Source::File { path, .. } => path.clone(),
    };

    let releases: Vec<Value> = match &source {
        Source::Api {
            date_from, date_to, ..
        } => {
            let client = Client::builder().timeout(Duration::from_secs(60)).build()?;
            match etl::fetch_releases(&client, date_from, date_to, page_size, max_pages).await {
                Ok(releases) => releases,
                Err(error) => {
                    warehouse::finish_ingestion_run(
                        &conn,
                        &run_id,
                        "failed",
                        0,
                        0,
                        0,
                        Some(&error.to_string()),
                    )?;
                    return Err(error);
                }
            }
        }
        Source::File { path, .. } => match etl::read_release_file(Path::new(path)) {
            Ok(releases) => releases,
            Err(error) => {
                warehouse::finish_ingestion_run(
                    &conn,
                    &run_id,
                    "failed",
                    0,
                    0,
                    0,
                    Some(&error.to_string()),
                )?;
                return Err(error);
            }
        },
    };

    println!("Read {} releases from {date_range}", releases.len());
    match warehouse::store_releases(&mut conn, &run_id, &releases, &source_url) {
        Ok(summary) => {
            warehouse::finish_ingestion_run(
                &conn,
                &run_id,
                "completed",
                releases.len() as i64,
                summary.releases_stored as i64,
                summary.awards_stored as i64,
                None,
            )?;
            println!(
                "ETL complete: stored {} releases and {} awards in {}",
                summary.releases_stored, summary.awards_stored, db_path
            );
            Ok(())
        }
        Err(error) => {
            warehouse::finish_ingestion_run(
                &conn,
                &run_id,
                "failed",
                releases.len() as i64,
                0,
                0,
                Some(&error.to_string()),
            )?;
            Err(error.into())
        }
    }
}

fn usage_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "Usage: etl <date-from YYYY-MM-DD> <date-to YYYY-MM-DD> OR etl --file <official-monthly.json>. Optional for API mode: ETL_MAX_PAGES, ETL_PAGE_SIZE. All modes: DB_PATH",
    )
}

fn env_usize(name: &str, default: usize) -> Result<usize, BoxError> {
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(Box::new(error)),
    }
}
