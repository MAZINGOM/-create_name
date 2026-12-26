use crate::models::stable_id;
use duckdb::{params, Connection, Result as DuckResult};
use regex::Regex;
use reqwest::Client;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::error::Error;

const VULEKAMALI_BASE: &str = "https://vulekamali.gov.za";
const MUNICIPAL_MONEY_BASE: &str = "https://municipalmoney.gov.za";

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone)]
struct FiscalUnitInput {
    unit_id: String,
    name: String,
    name_norm: String,
    unit_type: &'static str,
    sphere: &'static str,
    parent_unit_id: Option<String>,
    province: Option<String>,
    vote_number: Option<i64>,
    municipality_code: Option<String>,
    is_active: bool,
    url_path: Option<String>,
    source_url: String,
}

#[derive(Debug, Clone)]
struct AllocationInput {
    unit_id: String,
    financial_year: i64,
    phase: String,
    programme: Option<String>,
    amount: f64,
    source_url: String,
}

#[derive(Debug, Clone)]
struct MunicipalFinancialInput {
    unit_id: String,
    financial_year: i64,
    income_budget: Option<f64>,
    income_actual: Option<f64>,
    spending_budget: Option<f64>,
    spending_actual: Option<f64>,
    operating_variance_percent: Option<f64>,
    capital_variance_percent: Option<f64>,
    uifw_expenditure_percent: Option<f64>,
    cash_coverage_months: Option<f64>,
    cash_balance_zar: Option<f64>,
    debtors_collection_rate_percent: Option<f64>,
    repairs_maintenance_percent: Option<f64>,
    contracted_services_percent: Option<f64>,
    equitable_share: Option<f64>,
    national_conditional_grants: Option<f64>,
    source_url: String,
}

#[derive(Debug, Clone)]
struct AuditOpinionInput {
    unit_id: String,
    financial_year: i64,
    rating: Option<String>,
    result: Option<String>,
    report_url: Option<String>,
    source_url: String,
}

#[derive(Debug, Clone, Copy)]
pub struct FiscalImportSummary {
    pub fiscal_units: usize,
    pub allocations: usize,
    pub municipal_financials: usize,
    pub audit_opinions: usize,
    pub buyer_mappings: usize,
    pub manual_buyer_mappings: usize,
    pub unmatched_buyers: usize,
}

#[derive(Debug, Clone)]
struct UnitMatch {
    unit_id: String,
    name_norm: String,
}

pub async fn import_fiscal_data(
    conn: &mut Connection,
) -> std::result::Result<FiscalImportSummary, BoxError> {
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(60))
        .build()?;

    let mut units = Vec::new();
    let mut allocations = Vec::new();
    let mut municipal_financials = Vec::new();
    let mut audit_opinions = Vec::new();

    import_vulekamali(&client, &mut units, &mut allocations).await?;
    import_municipal_money(
        &client,
        &mut units,
        &mut municipal_financials,
        &mut audit_opinions,
    )
    .await?;

    let tx = conn.transaction()?;
    tx.execute_batch(
        "DELETE FROM fiscal_allocations;
         DELETE FROM municipal_financials;
         DELETE FROM audit_opinions;
         DELETE FROM buyer_unit_map;
         DELETE FROM fiscal_units;",
    )?;
    store_fiscal_units(&tx, &units)?;
    store_allocations(&tx, &allocations)?;
    store_municipal_financials(&tx, &municipal_financials)?;
    store_audit_opinions(&tx, &audit_opinions)?;
    tx.commit()?;

    let buyer_result = rebuild_buyer_map(conn)?;
    Ok(FiscalImportSummary {
        fiscal_units: units.len(),
        allocations: allocations.len(),
        municipal_financials: municipal_financials.len(),
        audit_opinions: audit_opinions.len(),
        buyer_mappings: buyer_result.mapped,
        manual_buyer_mappings: buyer_result.manual,
        unmatched_buyers: buyer_result.unmatched,
    })
}

async fn import_vulekamali(
    client: &Client,
    units: &mut Vec<FiscalUnitInput>,
    allocations: &mut Vec<AllocationInput>,
) -> std::result::Result<(), BoxError> {
    let listing = fetch_text(client, &format!("{VULEKAMALI_BASE}/latest/departments")).await?;
    let national: Value = serde_json::from_str(&html_unescape(&extract_attribute(
        &listing,
        "data-national-json",
    )?))?;
    let provincial: Value = serde_json::from_str(&html_unescape(&extract_attribute(
        &listing,
        "data-provincial-json",
    )?))?;

    let root_id = "country:south-africa".to_string();
    units.push(FiscalUnitInput {
        unit_id: root_id.clone(),
        name: "South Africa".to_string(),
        name_norm: normalize_name("South Africa"),
        unit_type: "country",
        sphere: "national",
        parent_unit_id: None,
        province: None,
        vote_number: None,
        municipality_code: None,
        is_active: true,
        url_path: Some("/latest/departments".to_string()),
        source_url: format!("{VULEKAMALI_BASE}/latest/departments"),
    });

    let mut department_pages = Vec::new();
    for department in national["data"]["departments"]
        .as_array()
        .cloned()
        .unwrap_or_default()
    {
        let name =
            string_value(&department["name"]).unwrap_or_else(|| "Unnamed department".to_string());
        let slug = string_value(&department["slug"]).unwrap_or_else(|| normalize_slug(&name));
        let url_path = string_value(&department["url_path"])
            .unwrap_or_else(|| format!("/2026-27/national/departments/{slug}"));
        let unit_id = format!("national:{slug}");
        department_pages.push((unit_id.clone(), format!("{VULEKAMALI_BASE}{url_path}")));
        units.push(FiscalUnitInput {
            unit_id,
            name_norm: normalize_name(&name),
            name,
            unit_type: "department",
            sphere: "national",
            parent_unit_id: Some(root_id.clone()),
            province: None,
            vote_number: json_i64(&department["vote_number"]),
            municipality_code: None,
            is_active: true,
            url_path: Some(url_path.clone()),
            source_url: format!("{VULEKAMALI_BASE}{url_path}"),
        });
    }

    for province in provincial["data"].as_array().cloned().unwrap_or_default() {
        let province_name = string_value(&province["name"]).unwrap_or_default();
        let province_slug =
            string_value(&province["slug"]).unwrap_or_else(|| normalize_slug(&province_name));
        let province_id = format!("province:{province_slug}");
        units.push(FiscalUnitInput {
            unit_id: province_id.clone(),
            name: province_name.clone(),
            name_norm: normalize_name(&province_name),
            unit_type: "province",
            sphere: "provincial",
            parent_unit_id: Some(root_id.clone()),
            province: Some(province_name.clone()),
            vote_number: None,
            municipality_code: None,
            is_active: true,
            url_path: Some(format!("/latest/departments#{province_slug}")),
            source_url: format!("{VULEKAMALI_BASE}/latest/departments"),
        });

        for department in province["departments"]
            .as_array()
            .cloned()
            .unwrap_or_default()
        {
            let name = string_value(&department["name"])
                .unwrap_or_else(|| "Unnamed department".to_string());
            let slug = string_value(&department["slug"]).unwrap_or_else(|| normalize_slug(&name));
            let url_path = string_value(&department["url_path"]).unwrap_or_else(|| {
                format!("/2026-27/provincial/{province_slug}/departments/{slug}")
            });
            let unit_id = format!("provincial:{province_slug}:{slug}");
            department_pages.push((unit_id.clone(), format!("{VULEKAMALI_BASE}{url_path}")));
            units.push(FiscalUnitInput {
                unit_id,
                name_norm: normalize_name(&name),
                name,
                unit_type: "provincial_department",
                sphere: "provincial",
                parent_unit_id: Some(province_id.clone()),
                province: Some(province_name.clone()),
                vote_number: json_i64(&department["vote_number"]),
                municipality_code: None,
                is_active: true,
                url_path: Some(url_path.clone()),
                source_url: format!("{VULEKAMALI_BASE}{url_path}"),
            });
        }
    }

    for (unit_id, url) in department_pages {
        let html = fetch_text(client, &url).await?;
        parse_department_allocations(&unit_id, &url, &html, allocations)?;
    }
    Ok(())
}

async fn import_municipal_money(
    client: &Client,
    units: &mut Vec<FiscalUnitInput>,
    municipal_financials: &mut Vec<MunicipalFinancialInput>,
    audit_opinions: &mut Vec<AuditOpinionInput>,
) -> std::result::Result<(), BoxError> {
    let geographies: Vec<Value> = fetch_json(
        client,
        &format!("{MUNICIPAL_MONEY_BASE}/api/geography/geography/?format=json"),
    )
    .await?;
    let mut existing = units
        .iter()
        .map(|unit| unit.unit_id.clone())
        .collect::<HashSet<_>>();

    for geo in geographies {
        let Some(code) = string_value(&geo["geo_code"]) else {
            continue;
        };
        let name = string_value(&geo["name"]).unwrap_or_else(|| code.clone());
        let province_name = string_value(&geo["province_name"]);
        let province_slug = province_name.as_ref().map(|value| normalize_slug(value));
        let province_id = province_slug
            .as_ref()
            .map(|slug| format!("province:{slug}"));
        if let (Some(province_id), Some(province_name)) = (&province_id, &province_name) {
            if existing.insert(province_id.clone()) {
                units.push(FiscalUnitInput {
                    unit_id: province_id.clone(),
                    name: province_name.clone(),
                    name_norm: normalize_name(province_name),
                    unit_type: "province",
                    sphere: "provincial",
                    parent_unit_id: Some("country:south-africa".to_string()),
                    province: Some(province_name.clone()),
                    vote_number: None,
                    municipality_code: None,
                    is_active: true,
                    url_path: None,
                    source_url: format!("{MUNICIPAL_MONEY_BASE}/api/geography/geography/"),
                });
            }
        }
        let unit_id = format!("municipality:{code}");
        existing.insert(unit_id.clone());
        units.push(FiscalUnitInput {
            unit_id,
            name_norm: normalize_name(&name),
            name,
            unit_type: "municipality",
            sphere: "local",
            parent_unit_id: province_id,
            province: province_name,
            vote_number: None,
            municipality_code: Some(code),
            is_active: !geo["is_disestablished"].as_bool().unwrap_or(false),
            url_path: None,
            source_url: format!("{MUNICIPAL_MONEY_BASE}/api/geography/geography/"),
        });
    }

    let mut offset = 0usize;
    loop {
        let url = format!("{MUNICIPAL_MONEY_BASE}/api/municipality-profile/?format=json&limit=150&offset={offset}");
        let page: Value = fetch_json(client, &url).await?;
        let results = page["results"].as_array().cloned().unwrap_or_default();
        if results.is_empty() {
            break;
        }
        let result_count = results.len();
        for item in results {
            let Some(code) = string_value(&item["demarcation"]["code"]) else {
                continue;
            };
            let unit_id = format!("municipality:{code}");
            let indicators = &item["indicators"];
            let Some(latest_year) = latest_series_year(indicators) else {
                continue;
            };
            municipal_financials.push(MunicipalFinancialInput {
                unit_id: unit_id.clone(),
                financial_year: latest_year,
                income_budget: series_amount(
                    &indicators["income_time_series"],
                    latest_year,
                    "adjusted budget",
                ),
                income_actual: series_amount(
                    &indicators["income_time_series"],
                    latest_year,
                    "audited actual",
                ),
                spending_budget: series_amount(
                    &indicators["spending_time_series"],
                    latest_year,
                    "adjusted budget",
                ),
                spending_actual: series_amount(
                    &indicators["spending_time_series"],
                    latest_year,
                    "audited actual",
                ),
                operating_variance_percent: latest_result_value(
                    &indicators["operating_budget_spending"]["values"],
                ),
                capital_variance_percent: latest_result_value(
                    &indicators["capital_budget_spending"]["values"],
                ),
                uifw_expenditure_percent: latest_result_value(
                    &indicators["uifw_expenditure"]["values"],
                ),
                cash_coverage_months: latest_result_value(&indicators["cash_coverage"]["values"]),
                cash_balance_zar: latest_result_value(&indicators["cash_balance"]["values"]),
                debtors_collection_rate_percent: latest_result_value(
                    &indicators["current_debtors_collection_rate"]["values"],
                ),
                repairs_maintenance_percent: latest_result_value(
                    &indicators["repairs_maintenance_spending"]["values"],
                ),
                contracted_services_percent: latest_result_value(
                    &indicators["expenditure_trends_contracting"]["values"],
                ),
                equitable_share: latest_grants(&indicators["grants"]).0,
                national_conditional_grants: latest_grants(&indicators["grants"]).1,
                source_url: url.clone(),
            });
            if let Some(values) = item["audit_opinions"]["values"].as_array() {
                for opinion in values {
                    let Some(year) = json_i64(&opinion["date"]) else {
                        continue;
                    };
                    audit_opinions.push(AuditOpinionInput {
                        unit_id: unit_id.clone(),
                        financial_year: year,
                        rating: string_value(&opinion["rating"]),
                        result: string_value(&opinion["result"]),
                        report_url: string_value(&opinion["report_url"]),
                        source_url: url.clone(),
                    });
                }
            }
        }
        if page["next"].is_null() {
            break;
        }
        offset += result_count;
    }
    Ok(())
}

fn parse_department_allocations(
    unit_id: &str,
    source_url: &str,
    html: &str,
    allocations: &mut Vec<AllocationInput>,
) -> std::result::Result<(), BoxError> {
    if let Some(total_data) = extract_script_json(html, "budgetActualData") {
        for item in total_data["children"]
            .as_array()
            .cloned()
            .unwrap_or_default()
        {
            let Some(year) = json_i64(&item["name"]).or_else(|| json_i64(&item["Name"])) else {
                continue;
            };
            let phase = string_value(&item["budgetPhase"])
                .or_else(|| string_value(&item["BudgetPhase"]))
                .unwrap_or_else(|| "Unspecified phase".to_string());
            let Some(amount) = item["value"].as_f64().or_else(|| item["Count"].as_f64()) else {
                continue;
            };
            allocations.push(AllocationInput {
                unit_id: unit_id.to_string(),
                financial_year: year,
                phase: phase.clone(),
                programme: None,
                amount,
                source_url: format!(
                    "{source_url}#{}",
                    stable_id("alloc", &format!("{unit_id}:{year}:{phase}:TOTAL"))
                ),
            });
        }
    }

    if let Some(programme_data) = extract_script_json(html, "chartData") {
        for group in programme_data.as_array().cloned().unwrap_or_default() {
            for item in group["children"].as_array().cloned().unwrap_or_default() {
                let Some(year) = json_i64(&item["name"]).or_else(|| json_i64(&item["Name"])) else {
                    continue;
                };
                let phase = string_value(&item["budgetPhase"])
                    .or_else(|| string_value(&item["BudgetPhase"]))
                    .unwrap_or_else(|| "Unspecified phase".to_string());
                let programme =
                    string_value(&item["programme"]).or_else(|| string_value(&item["Programme"]));
                let Some(amount) = item["value"].as_f64().or_else(|| item["Count"].as_f64()) else {
                    continue;
                };
                allocations.push(AllocationInput {
                    unit_id: unit_id.to_string(),
                    financial_year: year,
                    phase: phase.clone(),
                    programme: programme.clone(),
                    amount,
                    source_url: format!(
                        "{source_url}#{}",
                        stable_id(
                            "alloc",
                            &format!(
                                "{unit_id}:{year}:{phase}:{}",
                                programme.clone().unwrap_or_default()
                            )
                        )
                    ),
                });
            }
        }
    }
    Ok(())
}

fn store_fiscal_units(conn: &Connection, units: &[FiscalUnitInput]) -> DuckResult<()> {
    let timestamp = current_timestamp_sql_value(conn)?;
    let mut appender = conn.appender("fiscal_units")?;
    for unit in units {
        appender.append_row(params![
            unit.unit_id.as_str(),
            unit.name.as_str(),
            unit.name_norm.as_str(),
            unit.unit_type,
            unit.sphere,
            unit.parent_unit_id.as_deref(),
            unit.province.as_deref(),
            unit.vote_number,
            unit.municipality_code.as_deref(),
            unit.is_active,
            unit.url_path.as_deref(),
            unit.source_url.as_str(),
            timestamp.as_str()
        ])?;
    }
    appender.flush()
}

fn store_allocations(conn: &Connection, allocations: &[AllocationInput]) -> DuckResult<()> {
    let timestamp = current_timestamp_sql_value(conn)?;
    let mut appender = conn.appender("fiscal_allocations")?;
    for allocation in allocations {
        appender.append_row(params![
            stable_id(
                "alloc",
                &format!(
                    "{}:{}:{}:{}",
                    allocation.unit_id,
                    allocation.financial_year,
                    allocation.phase,
                    allocation.programme.clone().unwrap_or_default()
                )
            ),
            allocation.unit_id.as_str(),
            allocation.financial_year,
            allocation.phase.as_str(),
            allocation.programme.as_deref(),
            allocation.amount,
            allocation.source_url.as_str(),
            timestamp.as_str()
        ])?;
    }
    appender.flush()
}

fn store_municipal_financials(
    conn: &Connection,
    records: &[MunicipalFinancialInput],
) -> DuckResult<()> {
    let timestamp = current_timestamp_sql_value(conn)?;
    let mut appender = conn.appender("municipal_financials")?;
    for record in records {
        appender.append_row(params![
            record.unit_id.as_str(),
            record.financial_year,
            record.income_budget,
            record.income_actual,
            record.spending_budget,
            record.spending_actual,
            record.operating_variance_percent,
            record.capital_variance_percent,
            record.uifw_expenditure_percent,
            record.cash_coverage_months,
            record.cash_balance_zar,
            record.debtors_collection_rate_percent,
            record.repairs_maintenance_percent,
            record.contracted_services_percent,
            record.equitable_share,
            record.national_conditional_grants,
            record.source_url.as_str(),
            timestamp.as_str()
        ])?;
    }
    appender.flush()
}

fn store_audit_opinions(conn: &Connection, records: &[AuditOpinionInput]) -> DuckResult<()> {
    let timestamp = current_timestamp_sql_value(conn)?;
    let mut appender = conn.appender("audit_opinions")?;
    for record in records {
        appender.append_row(params![
            record.unit_id.as_str(),
            record.financial_year,
            record.rating.as_deref(),
            record.result.as_deref(),
            record.report_url.as_deref(),
            record.source_url.as_str(),
            timestamp.as_str()
        ])?;
    }
    appender.flush()
}

pub fn rebuild_buyer_map(conn: &Connection) -> DuckResult<BuyerMapSummary> {
    let units = load_unit_matches(conn)?;
    let mut exact_index: HashMap<String, Vec<UnitMatch>> = HashMap::new();
    for unit in &units {
        exact_index
            .entry(unit.name_norm.clone())
            .or_default()
            .push(unit.clone());
    }

    let mut stmt =
        conn.prepare("SELECT DISTINCT buyer_name FROM tenders WHERE buyer_name IS NOT NULL")?;
    let buyers = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<DuckResult<Vec<_>>>()?;
    drop(stmt);

    let mut manual_buyers = std::collections::HashSet::new();
    let mut manual_stmt =
        conn.prepare("SELECT buyer_name FROM buyer_unit_map WHERE match_type = 'manual'")?;
    let manual_rows = manual_stmt.query_map([], |row| row.get::<_, String>(0))?;
    for buyer in manual_rows {
        manual_buyers.insert(buyer?);
    }
    drop(manual_stmt);

    conn.execute(
        "DELETE FROM buyer_unit_map WHERE match_type <> 'manual'",
        [],
    )?;
    let timestamp = current_timestamp_sql_value(conn)?;
    let mut mapped = 0usize;
    let mut manual = 0usize;
    let mut unmatched = 0usize;
    let mut insert = conn.prepare(
        "INSERT INTO buyer_unit_map (buyer_name, buyer_name_norm, unit_id, match_type, source_url, retrieved_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?;

    for buyer in buyers {
        let buyer_norm = normalize_name(&buyer);
        if manual_buyers.contains(&buyer) {
            // Reviewer-confirmed mapping: keep the existing row untouched.
            mapped += 1;
            manual += 1;
        } else {
            let match_result = find_exact_match(&buyer_norm, &exact_index)
                .or_else(|| find_unique_containment_match(&buyer_norm, &units));
            match match_result {
                Some((unit_id, match_type)) => {
                    mapped += 1;
                    insert.execute(params![
                        buyer.as_str(),
                        buyer_norm.as_str(),
                        unit_id.as_str(),
                        match_type,
                        "buyer_name_match",
                        timestamp.as_str()
                    ])?;
                }
                None => {
                    unmatched += 1;
                    insert.execute(params![
                        buyer.as_str(),
                        buyer_norm.as_str(),
                        Option::<String>::None,
                        "unmatched",
                        "buyer_name_match",
                        timestamp.as_str()
                    ])?;
                }
            }
        }
        conn.execute(
            "UPDATE tenders SET buyer_name_norm = ?1 WHERE buyer_name = ?2",
            params![buyer_norm.as_str(), buyer.as_str()],
        )?;
    }
    Ok(BuyerMapSummary {
        mapped,
        manual,
        unmatched,
    })
}

#[derive(Debug, Clone, Copy)]
pub struct BuyerMapSummary {
    pub mapped: usize,
    pub manual: usize,
    pub unmatched: usize,
}

fn load_unit_matches(conn: &Connection) -> DuckResult<Vec<UnitMatch>> {
    let mut stmt = conn.prepare(
        "SELECT unit_id, name_norm FROM fiscal_units WHERE unit_type IN ('department', 'provincial_department', 'municipality')",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(UnitMatch {
            unit_id: row.get(0)?,
            name_norm: row.get(1)?,
        })
    })?;
    rows.collect()
}

fn find_exact_match(
    buyer_norm: &str,
    exact_index: &HashMap<String, Vec<UnitMatch>>,
) -> Option<(String, &'static str)> {
    for variant in buyer_variants(buyer_norm) {
        if let Some(matches) = exact_index.get(&variant) {
            let mut unique = matches
                .iter()
                .map(|unit| unit.unit_id.clone())
                .collect::<Vec<_>>();
            unique.sort();
            unique.dedup();
            if unique.len() == 1 {
                return Some((unique[0].clone(), "exact"));
            }
        }
    }
    None
}

fn find_unique_containment_match(
    buyer_norm: &str,
    units: &[UnitMatch],
) -> Option<(String, &'static str)> {
    let mut matches = Vec::new();
    for unit in units {
        if unit.name_norm.len() < 8 {
            continue;
        }
        if buyer_norm.contains(&unit.name_norm) || unit.name_norm.contains(buyer_norm) {
            matches.push(unit.unit_id.clone());
        }
    }
    matches.sort();
    matches.dedup();
    if matches.len() == 1 {
        Some((matches[0].clone(), "unique_name_containment"))
    } else {
        None
    }
}

fn buyer_variants(name: &str) -> Vec<String> {
    let mut variants = vec![name.to_string()];
    let municipality = remove_words(name, &["MUNICIPALITY", "LOCAL", "MUNICIPAL"]);
    variants.push(municipality.clone());
    variants.push(remove_words(
        name,
        &["THE", "NATIONAL", "PROVINCIAL", "DEPARTMENT"],
    ));
    variants.push(remove_words(
        &municipality,
        &["THE", "NATIONAL", "PROVINCIAL", "DEPARTMENT"],
    ));
    variants.retain(|value| value.len() >= 4);
    variants.sort();
    variants.dedup();
    variants
}

fn remove_words(value: &str, words: &[&str]) -> String {
    let remove = words.iter().copied().collect::<HashSet<_>>();
    value
        .split_whitespace()
        .filter(|word| !remove.contains(word))
        .collect::<Vec<_>>()
        .join(" ")
}

async fn fetch_text(client: &Client, url: &str) -> std::result::Result<String, BoxError> {
    Ok(client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?)
}

async fn fetch_json<T: serde::de::DeserializeOwned>(
    client: &Client,
    url: &str,
) -> std::result::Result<T, BoxError> {
    Ok(client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json::<T>()
        .await?)
}

fn extract_attribute(html: &str, attribute: &str) -> std::result::Result<String, BoxError> {
    let re = Regex::new(&format!(r#"(?s){}='(.*?)'"#, regex::escape(attribute)))?;
    re.captures(html)
        .and_then(|captures| captures.get(1).map(|value| value.as_str().to_string()))
        .ok_or_else(|| format!("Missing {attribute} on Vulekamali department listing").into())
}

fn extract_script_json(html: &str, id: &str) -> Option<Value> {
    let re = Regex::new(&format!(
        r#"(?s)<script[^>]*id=["']{}["'][^>]*>(.*?)</script>"#,
        regex::escape(id)
    ))
    .ok()?;
    serde_json::from_str(re.captures(html)?.get(1)?.as_str().trim()).ok()
}

fn string_value(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.trim().is_empty() => Some(text.trim().to_string()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn json_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .or_else(|| value.as_f64().map(|number| number as i64))
}

fn latest_series_year(indicators: &Value) -> Option<i64> {
    ["income_time_series", "spending_time_series"]
        .iter()
        .filter_map(|key| indicators[*key].as_array())
        .flat_map(|items| items.iter())
        .filter_map(|item| json_i64(&item["financial_year"]))
        .max()
}

fn series_amount(series: &Value, year: i64, phase_contains: &str) -> Option<f64> {
    series.as_array()?.iter().find_map(|item| {
        let item_year = json_i64(&item["financial_year"])?;
        let phase = item["budget_phase"].as_str()?.to_lowercase();
        (item_year == year && phase.contains(phase_contains))
            .then(|| item["amount"].as_f64())
            .flatten()
    })
}

fn latest_result_value(values: &Value) -> Option<f64> {
    values
        .as_array()?
        .iter()
        .filter_map(|item| Some((json_i64(&item["date"])?, item["result"].as_f64()?)))
        .max_by_key(|(year, _)| *year)
        .map(|(_, value)| value)
}

fn latest_grants(grants: &Value) -> (Option<f64>, Option<f64>) {
    let Some(totals) = grants["totals"].as_object() else {
        return (None, None);
    };
    let Some((_, latest)) = totals
        .iter()
        .filter_map(|(year, value)| Some((year.parse::<i64>().ok()?, value)))
        .max_by_key(|(year, _)| *year)
    else {
        return (None, None);
    };
    (
        latest["ORGB"]["equitable_share"].as_f64(),
        latest["ORGB"]["national_conditional_grants"].as_f64(),
    )
}

fn current_timestamp_sql_value(conn: &Connection) -> DuckResult<String> {
    conn.query_row("SELECT CAST(current_timestamp AS VARCHAR)", [], |row| {
        row.get(0)
    })
}

pub fn normalize_name(value: &str) -> String {
    value
        .to_uppercase()
        .replace('&', " AND ")
        .chars()
        .map(|character| {
            if character.is_alphanumeric() {
                character
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalize_slug(value: &str) -> String {
    value
        .to_lowercase()
        .chars()
        .map(|character| {
            if character.is_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>()
        .split('-')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}

fn html_unescape(value: &str) -> String {
    value
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}
