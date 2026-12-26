use crate::models::{
    stable_id, AwardRecord, Classification, CompanyRecord, ParsedAward, ParsedRelease, TenderRecord,
};
use regex::Regex;
use reqwest::Client;
use serde_json::Value;
use std::error::Error;
use std::sync::OnceLock;
use std::time::Duration;

pub const OCDS_BASE: &str = "https://ocds-api.etenders.gov.za/api/OCDSReleases";
pub const OCDS_SOURCE_ID: &str = "etenders-ocds";
type BoxError = Box<dyn Error + Send + Sync>;

pub fn read_release_file(path: &std::path::Path) -> Result<Vec<Value>, BoxError> {
    let text = std::fs::read_to_string(path)?;
    let data: Value = serde_json::from_str(&text)?;
    if let Some(releases) = data.as_array() {
        return Ok(releases.clone());
    }
    for key in ["Releases", "releases"] {
        if let Some(releases) = data.get(key).and_then(Value::as_array) {
            return Ok(releases.clone());
        }
    }
    Err(format!(
        "{} did not contain a JSON array or a Releases array",
        path.display()
    )
    .into())
}

pub async fn fetch_releases(
    client: &Client,
    date_from: &str,
    date_to: &str,
    page_size: usize,
    max_pages: usize,
) -> Result<Vec<Value>, BoxError> {
    let mut all = Vec::new();
    let page_size_text = page_size.to_string();

    for page in 1..=max_pages {
        let page_text = page.to_string();
        let mut last_error = String::new();
        let mut page_data = None;

        for attempt in 1..=3 {
            let result = client
                .get(OCDS_BASE)
                .query(&[
                    ("dateFrom", date_from),
                    ("dateTo", date_to),
                    ("PageNumber", page_text.as_str()),
                    ("PageSize", page_size_text.as_str()),
                ])
                .send()
                .await;

            match result {
                Ok(response) if response.status().is_success() => {
                    match response.json::<Value>().await {
                        Ok(data) => {
                            page_data = Some(data);
                            break;
                        }
                        Err(error) => last_error = error.to_string(),
                    }
                }
                Ok(response) => {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    last_error = format!(
                        "HTTP {status}: {}",
                        body.chars().take(300).collect::<String>()
                    );
                    if !(status.is_server_error() || status.as_u16() == 429) {
                        break;
                    }
                }
                Err(error) => last_error = error.to_string(),
            }

            if attempt < 3 {
                tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
            }
        }

        let data = page_data.ok_or_else(|| {
            format!(
                "Failed to fetch OCDS page {page} after retries: {last_error}. The list endpoint can fail on pages containing award records; try a smaller ETL_PAGE_SIZE or import an official monthly JSON file with --file."
            )
        })?;
        let releases = data
            .get("releases")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("OCDS page {page} response did not contain a releases array"))?;

        if releases.is_empty() {
            break;
        }

        all.extend(releases.iter().cloned());
    }

    Ok(all)
}

pub fn normalize_name(name: &str) -> String {
    fn pattern() -> &'static Regex {
        static PATTERN: OnceLock<Regex> = OnceLock::new();
        PATTERN.get_or_init(|| {
            Regex::new(r"\s+(?:PTY\s+LTD|PTY|LTD|LIMITED|CLOSE\s+CORPORATION|CC|INCORPORATED|INC|NPC|NPO)$").unwrap()
        })
    }

    let cleaned = name
        .to_uppercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>();
    let mut normalized = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    loop {
        let next = pattern().replace(&normalized, "").to_string();
        if next == normalized {
            break;
        }
        normalized = next;
    }
    normalized
}

pub(crate) fn release_identifiers(release: &Value) -> (String, String) {
    let external_id = value_string(&release["id"]);
    let ocid = value_string(&release["ocid"]);
    let tender_id = ocid.clone().unwrap_or_else(|| {
        external_id.as_ref().map_or_else(
            || stable_id("tender", &release.to_string()),
            |id| stable_id("tender", id),
        )
    });
    let release_id = external_id.unwrap_or_else(|| tender_id.clone());
    (release_id, tender_id)
}

pub(crate) fn parse_release(release: &Value) -> Option<ParsedRelease> {
    if !release.is_object() {
        return None;
    }

    let (release_id, tender_id) = release_identifiers(release);
    let ocid = value_string(&release["ocid"]);
    let tender = &release["tender"];
    let classifications = tender_classifications(tender);
    let primary_field = classifications
        .iter()
        .find_map(|classification| classification.description.clone())
        .or_else(|| value_string(&tender["category"]))
        .or_else(|| value_string(&tender["field"]));

    let estimated_amount = number_value(&tender["value"]["amount"]);
    let currency = value_string(&tender["value"]["currency"]);
    let published_at =
        value_string(&tender["datePublished"]).or_else(|| value_string(&release["date"]));
    let submissions_open_at = value_string(&tender["tenderPeriod"]["startDate"]);
    let closing_at = value_string(&tender["tenderPeriod"]["endDate"]);
    let bid_opening_at = value_string(&tender["bidOpening"]["date"]);

    let buyer_name = value_string(&release["buyer"]["name"])
        .or_else(|| value_string(&tender["procuringEntity"]["name"]));
    let buyer_identifier = value_string(&release["buyer"]["identifier"]["id"])
        .or_else(|| value_string(&release["buyer"]["id"]));
    let province = value_string(&release["buyer"]["address"]["region"])
        .or_else(|| value_string(&tender["procuringEntity"]["address"]["region"]))
        .or_else(|| buyer_party_region(release));
    let municipality = value_string(&release["buyer"]["address"]["municipality"]);

    let tender_record = TenderRecord {
        tender_id: tender_id.clone(),
        ocid,
        release_id,
        title: value_string(&tender["title"]),
        description: value_string(&tender["description"]),
        status: value_string(&tender["status"]),
        procurement_method: value_string(&tender["procurementMethod"]),
        buyer_name,
        buyer_identifier,
        province,
        municipality,
        primary_field,
        published_at,
        submissions_open_at,
        closing_at,
        bid_opening_at,
        estimated_amount,
        currency,
    };

    let mut awards = Vec::new();
    if let Some(source_awards) = release["awards"].as_array() {
        for (index, source_award) in source_awards.iter().enumerate() {
            let award_external_id =
                value_string(&source_award["id"]).unwrap_or_else(|| format!("index-{index}"));
            let award_id = stable_id("award", &format!("{tender_id}:{award_external_id}"));
            let currency = value_string(&source_award["value"]["currency"]);
            let amount = number_value(&source_award["value"]["amount"]);
            let amount_zar = match (&amount, &currency) {
                (Some(value), Some(code)) if code.eq_ignore_ascii_case("ZAR") => Some(*value),
                _ => None,
            };

            let mut suppliers = Vec::new();
            if let Some(source_suppliers) = source_award["suppliers"].as_array() {
                for source_supplier in source_suppliers {
                    if let Some(company) = parse_supplier(source_supplier) {
                        if !suppliers.iter().any(|existing: &CompanyRecord| {
                            existing.company_id == company.company_id
                        }) {
                            suppliers.push(company);
                        }
                    }
                }
            }

            awards.push(ParsedAward {
                award: AwardRecord {
                    award_id,
                    award_date: value_string(&source_award["date"]),
                    status: value_string(&source_award["status"]),
                    amount,
                    currency,
                    amount_zar,
                },
                suppliers,
            });
        }
    }

    Some(ParsedRelease {
        raw_json: release.to_string(),
        tender: tender_record,
        classifications,
        awards,
    })
}

fn parse_supplier(supplier: &Value) -> Option<CompanyRecord> {
    let name = value_string(&supplier["name"]).or_else(|| value_string(&supplier["Name"]))?;
    let normalized_name = normalize_name(&name);
    let supplier_id = supplier["SupplierID"]
        .as_i64()
        .filter(|value| *value > 0)
        .map(|value| value.to_string());
    let identifier_scheme = value_string(&supplier["identifier"]["scheme"]).or_else(|| {
        supplier_id
            .as_ref()
            .map(|_| "eTenders.SupplierID".to_string())
    });
    let identifier_value = value_string(&supplier["identifier"]["id"]).or(supplier_id);
    let identity = match &identifier_value {
        Some(identifier) => format!("identifier:{identifier_scheme:?}:{identifier}"),
        None => format!("name:{normalized_name}"),
    };

    Some(CompanyRecord {
        company_id: stable_id("company", &identity),
        name,
        normalized_name,
        identifier_scheme,
        identifier_value,
        registration_date: None,
        province: value_string(&supplier["address"]["region"]),
    })
}

fn tender_classifications(tender: &Value) -> Vec<Classification> {
    let mut classifications = Vec::new();

    if let Some(main_category) = value_string(&tender["mainProcurementCategory"]) {
        push_classification(
            &mut classifications,
            Classification {
                scheme: Some("eTenders.procurementCategory".to_string()),
                code: Some(main_category.clone()),
                description: Some(main_category),
            },
        );
    }

    if let Some(additional) = tender["additionalProcurementCategories"].as_array() {
        for category in additional.iter().filter_map(value_string) {
            push_classification(
                &mut classifications,
                Classification {
                    scheme: Some("eTenders.additionalProcurementCategory".to_string()),
                    code: Some(category.clone()),
                    description: Some(category),
                },
            );
        }
    }

    if let Some(items) = tender["items"].as_array() {
        for item in items {
            let source = &item["classification"];
            push_classification(
                &mut classifications,
                Classification {
                    scheme: value_string(&source["scheme"]),
                    code: value_string(&source["id"]),
                    description: value_string(&source["description"]),
                },
            );
        }
    }
    classifications
}

fn push_classification(classifications: &mut Vec<Classification>, classification: Classification) {
    if classification.scheme.is_none()
        && classification.code.is_none()
        && classification.description.is_none()
    {
        return;
    }
    if !classifications.iter().any(|existing| {
        existing.scheme == classification.scheme
            && existing.code == classification.code
            && existing.description == classification.description
    }) {
        classifications.push(classification);
    }
}

fn buyer_party_region(release: &Value) -> Option<String> {
    release["parties"].as_array()?.iter().find_map(|party| {
        let is_buyer = party["roles"]
            .as_array()?
            .iter()
            .any(|role| role.as_str() == Some("buyer"));
        is_buyer
            .then(|| value_string(&party["address"]["region"]))
            .flatten()
    })
}

fn value_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.trim().is_empty() => Some(text.trim().to_string()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn number_value(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())
}
