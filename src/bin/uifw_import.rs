use create_name::uifw;
use duckdb::Connection;
use reqwest::Client;
use std::error::Error;
use std::time::Duration;

type BoxError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());
    let mut conn = Connection::open(&db_path)?;
    create_name::warehouse::init_db(&conn)?;

    let client = Client::builder().timeout(Duration::from_secs(60)).build()?;
    let summary = uifw::import_uifw(&mut conn, &client).await?;
    println!(
        "UIFW import complete in {db_path}: {} records across {} municipalities, FY {:?} to FY {:?}",
        summary.records, summary.municipalities, summary.first_year, summary.last_year
    );
    Ok(())
}
