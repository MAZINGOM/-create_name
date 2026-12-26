use create_name::etl;
use create_name::fiscal;
use create_name::fiscal_repository::unmatched_buyers;
use create_name::national;
use create_name::pipeline;
use duckdb::Connection;
use reqwest::Client;
use std::error::Error;
use std::path::PathBuf;
use std::time::Duration;

type BoxError = Box<dyn Error + Send + Sync>;

const DEFAULT_DATA_DIR: &str = "data";
const DEFAULT_NATIONAL_SOURCE_URL: &str = "https://vulekamali.gov.za";

struct Options {
    data_dir: PathBuf,
    limit: Option<usize>,
    tenders: bool,
    fiscal: bool,
    uifw: bool,
    national_csvs: Vec<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let options = parse_args()?;
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());
    let mut conn = Connection::open(&db_path)?;
    create_name::warehouse::init_db(&conn)?;

    if options.tenders {
        sync_tenders(&mut conn, &options).await?;
    }
    if options.fiscal {
        println!("Refreshing fiscal money-flow data (Vulekamali + Municipal Money)…");
        let summary = fiscal::import_fiscal_data(&mut conn).await?;
        println!(
            "Fiscal import: {} units, {} allocations, {} municipal records, {} audit opinions",
            summary.fiscal_units, summary.allocations, summary.municipal_financials, summary.audit_opinions
        );
        println!(
            "Buyer map: {} mapped ({} manual), {} unmatched",
            summary.buyer_mappings, summary.manual_buyer_mappings, summary.unmatched_buyers
        );
    }
    if options.uifw {
        println!("Refreshing municipal UIFW expenditure (National Treasury municipal data cube)…");
        let client = Client::builder().timeout(Duration::from_secs(60)).build()?;
        let summary = create_name::uifw::import_uifw(&mut conn, &client).await?;
        println!(
            "UIFW import: {} records across {} municipalities, FY {:?} to FY {:?}",
            summary.records, summary.municipalities, summary.first_year, summary.last_year
        );
    }
    for csv in &options.national_csvs {
        let summary =
            national::import_national_expenditure(&mut conn, csv, DEFAULT_NATIONAL_SOURCE_URL)?;
        println!(
            "National expenditure {}: {} rows across {} votes, FY {:?}",
            csv.display(),
            summary.rows,
            summary.votes,
            summary.financial_year
        );
    }

    let buyers = unmatched_buyers(&conn)?;
    let export_path = options.data_dir.join("unmatched-buyers.csv");
    export_unmatched_buyers(&buyers, &export_path)?;
    println!(
        "Sync complete in {db_path}: {} unmatched buyers exported to {}",
        buyers.len(),
        export_path.display()
    );
    Ok(())
}

async fn sync_tenders(conn: &mut Connection, options: &Options) -> Result<(), BoxError> {
    let client = Client::builder().timeout(Duration::from_secs(120)).build()?;
    let files = pipeline::list_monthly_files(&client).await?;
    if files.is_empty() {
        return Err("eTenders listed no monthly files".into());
    }

    let mut pending = Vec::new();
    for file in &files {
        if !pipeline::monthly_file_ingested(conn, &file.file_name)? {
            pending.push(file);
        }
        if pending.len() >= options.limit.unwrap_or(usize::MAX) {
            break;
        }
    }
    if pending.is_empty() {
        println!("Tenders already up to date ({} months listed)", files.len());
        return Ok(());
    }

    for file in pending {
        println!("Downloading {} ({})…", file.file_name, file.month_name);
        let path = pipeline::download_monthly_file(&client, &file.file_name, &options.data_dir).await?;
        let releases = etl::read_release_file(&path)?;
        let source_url = format!("{}?fileName={}", pipeline::ETENDERS_DOWNLOAD_URL, file.file_name);
        let (received, stored, awards) =
            pipeline::ingest_releases(conn, &releases, &source_url, "monthly-file", &file.file_name)?;
        println!(
            "Ingested {}: {} releases received, {} stored, {} awards",
            file.file_name, received, stored, awards
        );
    }
    Ok(())
}

fn export_unmatched_buyers(
    buyers: &[create_name::models::UnmatchedBuyer],
    path: &std::path::Path,
) -> Result<(), BoxError> {
    let mut writer = csv::Writer::from_path(path)?;
    writer.write_record([
        "buyer_name",
        "tender_count",
        "award_count",
        "disclosed_zar",
        "provinces",
        "sample_titles",
    ])?;
    for buyer in buyers {
        writer.write_record([
            buyer.buyer_name.as_str(),
            buyer.tender_count.to_string().as_str(),
            buyer.award_count.to_string().as_str(),
            buyer
                .disclosed_zar
                .map(|value| format!("{value:.2}"))
                .unwrap_or_default()
                .as_str(),
            buyer.provinces.join(", ").as_str(),
            buyer.sample_titles.join(" | ").as_str(),
        ])?;
    }
    writer.flush()?;
    Ok(())
}

fn parse_args() -> Result<Options, BoxError> {
    let mut options = Options {
        data_dir: PathBuf::from(DEFAULT_DATA_DIR),
        limit: None,
        tenders: true,
        fiscal: true,
        uifw: true,
        national_csvs: Vec::new(),
    };
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--data-dir" => {
                index += 1;
                options.data_dir = PathBuf::from(
                    args.get(index)
                        .ok_or("--data-dir requires a value")?,
                );
            }
            "--limit" => {
                index += 1;
                options.limit = Some(
                    args.get(index)
                        .ok_or("--limit requires a value")?
                        .parse()?,
                );
            }
            "--national" => {
                index += 1;
                options
                    .national_csvs
                    .push(PathBuf::from(args.get(index).ok_or("--national requires a csv path")?));
            }
            "--skip-tenders" => options.tenders = false,
            "--no-fiscal" => options.fiscal = false,
            "--no-uifw" => options.uifw = false,
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}").into()),
            value => return Err(format!("unexpected argument {value}").into()),
        }
        index += 1;
    }
    Ok(options)
}
