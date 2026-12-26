use create_name::{fiscal, warehouse};
use duckdb::Connection;
use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());
    let mut conn = Connection::open(&db_path)?;
    warehouse::init_db(&conn)?;

    let summary = fiscal::import_fiscal_data(&mut conn).await?;
    println!("Fiscal import complete in {db_path}");
    println!("Fiscal units: {}", summary.fiscal_units);
    println!("Budget allocations: {}", summary.allocations);
    println!(
        "Municipal financial records: {}",
        summary.municipal_financials
    );
    println!("Audit opinions: {}", summary.audit_opinions);
    println!("Mapped tender buyers: {}", summary.buyer_mappings);
    println!("  of which manual: {}", summary.manual_buyer_mappings);
    println!("Unmatched tender buyers: {}", summary.unmatched_buyers);
    Ok(())
}
