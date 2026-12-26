use create_name::{api, warehouse};
use duckdb::Connection;
use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());
    let bind_address = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".to_string());

    {
        let conn = Connection::open(&db_path)?;
        warehouse::init_db(&conn)?;
        warehouse::backfill_buyer_name_norms(&conn)?;
    }

    let listener = tokio::net::TcpListener::bind(&bind_address).await?;
    println!("API listening on http://{bind_address} with database {db_path}");

    axum::serve(listener, api::router(db_path))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        eprintln!("Failed to listen for shutdown signal: {error}");
    }
}
