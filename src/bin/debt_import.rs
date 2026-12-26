use create_name::debt;
use duckdb::Connection;
use reqwest::Client;
use std::error::Error;
use std::time::Duration;

type BoxError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());
    let mut conn = Connection::open(&db_path)?;
    debt::init_national_debt_table(&conn)?;

    let client = Client::builder()
        .timeout(Duration::from_secs(120))
        .build()?;
    let summary = debt::import_national_debt(&mut conn, &client).await?;
    println!(
        "National debt import complete in {db_path}: {} observations from {}, periods {:?} to {:?} ({})",
        summary.periods,
        summary.issue_label,
        summary.first_period,
        summary.last_period,
        summary.source_url,
    );
    Ok(())
}
