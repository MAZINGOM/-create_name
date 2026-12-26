use create_name::fiscal::{normalize_name, rebuild_buyer_map, BuyerMapSummary};
use create_name::fiscal_repository::unmatched_buyers;
use duckdb::{params, Connection};
use std::error::Error;
use std::path::PathBuf;

type BoxError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "tenders.duckdb".to_string());

    match args.as_slice() {
        [command, path] if command == "export" => export(&db_path, PathBuf::from(path)),
        [command, path] if command == "import" => import(&db_path, PathBuf::from(path)),
        _ => Err("Usage: buyer-map export <out.csv> | buyer-map import <reviewed.csv>".into()),
    }
}

/// Export the unmatched eTenders buyer names for manual/official review:
/// one row per buyer with tender and award counts, disclosed ZAR, provinces,
/// and sample tender titles.
fn export(db_path: &str, path: PathBuf) -> Result<(), BoxError> {
    let conn = Connection::open(db_path)?;
    let buyers = unmatched_buyers(&conn)?;
    let mut writer = csv::Writer::from_path(&path)?;
    writer.write_record([
        "buyer_name",
        "tender_count",
        "award_count",
        "disclosed_zar",
        "provinces",
        "sample_titles",
    ])?;
    for buyer in &buyers {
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
    println!(
        "Exported {} unmatched buyers to {}",
        buyers.len(),
        path.display()
    );
    Ok(())
}

/// Load reviewer-confirmed mappings from a CSV with columns
/// `buyer_name,unit_id` (a `match_type` column is accepted but only `manual`
/// is allowed — reviewed mappings must never be silently overwritten by the
/// heuristic rebuild). Unknown unit IDs fail the import.
fn import(db_path: &str, path: PathBuf) -> Result<(), BoxError> {
    let conn = Connection::open(db_path)?;
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_path(&path)?;
    let headers = reader
        .headers()?
        .iter()
        .map(|h| h.trim().to_string())
        .collect::<Vec<_>>();
    let column = |name: &str| -> Result<usize, BoxError> {
        headers
            .iter()
            .position(|h| h == name)
            .ok_or_else(|| format!("{} is missing a `{name}` column", path.display()).into())
    };
    let buyer_col = column("buyer_name")?;
    let unit_col = column("unit_id")?;

    let mut unit_check = conn.prepare("SELECT COUNT(*) FROM fiscal_units WHERE unit_id = ?1")?;
    let mut upsert = conn.prepare(
        "INSERT INTO buyer_unit_map (buyer_name, buyer_name_norm, unit_id, match_type, source_url, retrieved_at)
         VALUES (?1, ?2, ?3, 'manual', 'buyer_map_review', CAST(current_timestamp AS VARCHAR))
         ON CONFLICT (buyer_name) DO UPDATE SET
             buyer_name_norm = excluded.buyer_name_norm,
             unit_id = excluded.unit_id,
             match_type = 'manual',
             source_url = excluded.source_url,
             retrieved_at = excluded.retrieved_at",
    )?;

    let mut applied = 0usize;
    for record in reader.records() {
        let record = record?;
        let buyer = record.get(buyer_col).unwrap_or("").trim().to_string();
        let unit_id = record.get(unit_col).unwrap_or("").trim().to_string();
        if buyer.is_empty() {
            continue;
        }
        if unit_id.is_empty() {
            return Err(format!("row for `{buyer}` has an empty unit_id").into());
        }
        let known: i64 = unit_check.query_row(params![unit_id], |row| row.get(0))?;
        if known == 0 {
            return Err(format!("unit_id `{unit_id}` for `{buyer}` is not in fiscal_units").into());
        }
        upsert.execute(params![buyer, normalize_name(&buyer), unit_id])?;
        applied += 1;
    }

    let summary: BuyerMapSummary = rebuild_buyer_map(&conn)?;
    println!(
        "Applied {applied} manual mappings in {}. Buyer map now: {} mapped ({} manual), {} unmatched.",
        db_path, summary.mapped, summary.manual, summary.unmatched
    );
    Ok(())
}
