use create_name::national;
use duckdb::Connection;
use std::error::Error;
use std::path::PathBuf;

type BoxError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());
    let mut source_url = "https://vulekamali.gov.za".to_string();
    let mut paths = Vec::new();

    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--source-url" => {
                index += 1;
                source_url = args
                    .get(index)
                    .ok_or("--source-url requires a value")?
                    .clone();
            }
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}").into()),
            path => paths.push(PathBuf::from(path)),
        }
        index += 1;
    }
    if paths.is_empty() {
        return Err("Usage: national-import <quarterly-national.csv>... [--source-url <url>]".into());
    }

    let mut conn = Connection::open(&db_path)?;
    create_name::warehouse::init_db(&conn)?;
    for path in &paths {
        let summary = national::import_national_expenditure(&mut conn, path, &source_url)?;
        println!(
            "{}: {} rows across {} votes ({}), financial year {:?}",
            path.display(),
            summary.rows,
            summary.votes,
            path.file_name().map(|n| n.to_string_lossy()).unwrap_or_default(),
            summary.financial_year,
        );
    }
    println!("National expenditure import complete in {db_path}");
    Ok(())
}
