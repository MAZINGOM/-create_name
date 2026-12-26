use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize)]
pub struct TenderSummary {
    pub tender_id: String,
    pub ocid: Option<String>,
    pub title: Option<String>,
    pub status: Option<String>,
    pub buyer_name: Option<String>,
    pub province: Option<String>,
    pub primary_field: Option<String>,
    pub published_at: Option<String>,
    pub submissions_open_at: Option<String>,
    pub closing_at: Option<String>,
    pub bid_opening_at: Option<String>,
    pub estimated_amount: Option<f64>,
    pub currency: Option<String>,
    pub award_count: i64,
    pub total_disclosed_zar: Option<f64>,
    pub source_url: Option<String>,
    pub retrieved_at: Option<String>,
    pub description: Option<String>,
    pub procurement_method: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Classification {
    pub scheme: Option<String>,
    pub code: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompanyRef {
    pub company_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AwardView {
    pub award_id: String,
    pub award_date: Option<String>,
    pub status: Option<String>,
    pub amount: Option<f64>,
    pub currency: Option<String>,
    pub amount_zar: Option<f64>,
    pub source_url: Option<String>,
    pub suppliers: Vec<CompanyRef>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TenderEvent {
    pub event_id: String,
    pub event_type: String,
    pub occurred_at: Option<String>,
    pub detail: Option<String>,
    pub source_url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TenderDetail {
    #[serde(flatten)]
    pub summary: TenderSummary,
    pub classifications: Vec<Classification>,
    pub awards: Vec<AwardView>,
    pub events: Vec<TenderEvent>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TenderListResponse {
    pub items: Vec<TenderSummary>,
    pub limit: i64,
    pub offset: i64,
    pub next_offset: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
pub struct TenderFilter {
    pub province: Option<String>,
    pub field: Option<String>,
    pub status: Option<String>,
    pub buyer: Option<String>,
    pub company: Option<String>,
    pub published_from: Option<String>,
    pub published_to: Option<String>,
    pub closing_from: Option<String>,
    pub closing_to: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Company {
    pub company_id: String,
    pub name: String,
    pub identifier_scheme: Option<String>,
    pub identifier_value: Option<String>,
    pub registration_date: Option<String>,
    pub province: Option<String>,
    pub source_url: Option<String>,
    pub retrieved_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompanyStats {
    pub awards: i64,
    pub total_zar: Option<f64>,
    pub missing_amount_awards: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompanyAward {
    pub award_id: String,
    pub tender_id: String,
    pub tender_title: Option<String>,
    pub province: Option<String>,
    pub award_date: Option<String>,
    pub amount: Option<f64>,
    pub currency: Option<String>,
    pub amount_zar: Option<f64>,
    pub source_url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompanyDetail {
    pub company: Company,
    pub stats: CompanyStats,
    pub awards: Vec<CompanyAward>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompanyStat {
    pub company_id: String,
    pub company: String,
    pub awards: i64,
    pub total_zar: Option<f64>,
    pub missing_amount_awards: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProvinceStat {
    pub province: String,
    pub suppliers: i64,
    pub tenders: i64,
    pub awards: i64,
    pub total_zar: Option<f64>,
    pub missing_amount_awards: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FieldStat {
    pub field: String,
    pub tenders: i64,
    pub awards: i64,
    pub total_zar: Option<f64>,
    pub missing_amount_awards: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DataMeta {
    pub tender_count: i64,
    pub award_count: i64,
    pub company_count: i64,
    pub last_successful_ingestion_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct StatsResponse<T> {
    pub meta: DataMeta,
    pub items: Vec<T>,
}

#[derive(Debug, Clone)]
pub struct CompanyRecord {
    pub company_id: String,
    pub name: String,
    pub normalized_name: String,
    pub identifier_scheme: Option<String>,
    pub identifier_value: Option<String>,
    pub registration_date: Option<String>,
    pub province: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TenderRecord {
    pub tender_id: String,
    pub ocid: Option<String>,
    pub release_id: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub status: Option<String>,
    pub procurement_method: Option<String>,
    pub buyer_name: Option<String>,
    pub buyer_identifier: Option<String>,
    pub province: Option<String>,
    pub municipality: Option<String>,
    pub primary_field: Option<String>,
    pub published_at: Option<String>,
    pub submissions_open_at: Option<String>,
    pub closing_at: Option<String>,
    pub bid_opening_at: Option<String>,
    pub estimated_amount: Option<f64>,
    pub currency: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AwardRecord {
    pub award_id: String,
    pub award_date: Option<String>,
    pub status: Option<String>,
    pub amount: Option<f64>,
    pub currency: Option<String>,
    pub amount_zar: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct ParsedAward {
    pub award: AwardRecord,
    pub suppliers: Vec<CompanyRecord>,
}

#[derive(Debug, Clone)]
pub struct ParsedRelease {
    pub raw_json: String,
    pub tender: TenderRecord,
    pub classifications: Vec<Classification>,
    pub awards: Vec<ParsedAward>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProcurementSummary {
    pub tender_count: i64,
    pub award_count: i64,
    pub disclosed_zar: Option<f64>,
    pub company_count: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct UnitProcurementRollup {
    pub tender_count: i64,
    pub award_count: i64,
    pub disclosed_zar: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FiscalUnitSummary {
    pub unit_id: String,
    pub name: String,
    pub unit_type: String,
    pub sphere: String,
    pub parent_unit_id: Option<String>,
    pub province: Option<String>,
    pub vote_number: Option<i64>,
    pub municipality_code: Option<String>,
    pub is_active: bool,
    pub current_main_budget: Option<f64>,
    pub current_adjusted_budget: Option<f64>,
    pub latest_actual_spend: Option<f64>,
    pub procurement: UnitProcurementRollup,
    pub source_url: Option<String>,
    pub retrieved_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FiscalTreeNode {
    pub unit: FiscalUnitSummary,
    pub children: Vec<FiscalTreeNode>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FiscalAllocationRecord {
    pub financial_year: i64,
    pub phase: String,
    pub programme: Option<String>,
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MunicipalFinancialRecord {
    pub financial_year: i64,
    pub income_budget: Option<f64>,
    pub income_actual: Option<f64>,
    pub spending_budget: Option<f64>,
    pub spending_actual: Option<f64>,
    pub operating_variance_percent: Option<f64>,
    pub capital_variance_percent: Option<f64>,
    pub uifw_expenditure_percent: Option<f64>,
    pub cash_coverage_months: Option<f64>,
    pub cash_balance_zar: Option<f64>,
    pub debtors_collection_rate_percent: Option<f64>,
    pub repairs_maintenance_percent: Option<f64>,
    pub contracted_services_percent: Option<f64>,
    pub equitable_share: Option<f64>,
    pub national_conditional_grants: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UnmatchedBuyer {
    pub buyer_name: String,
    pub tender_count: i64,
    pub award_count: i64,
    pub disclosed_zar: Option<f64>,
    pub provinces: Vec<String>,
    pub sample_titles: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditOpinionRecord {
    pub financial_year: i64,
    pub rating: Option<String>,
    pub result: Option<String>,
    pub report_url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FiscalUnitDetail {
    pub unit: FiscalUnitSummary,
    pub allocations: Vec<FiscalAllocationRecord>,
    pub municipal: Option<MunicipalFinancialRecord>,
    pub audit_opinions: Vec<AuditOpinionRecord>,
    pub procurement: ProcurementSummary,
    pub top_companies: Vec<CompanyStat>,
    pub tenders: Vec<TenderSummary>,
}

pub(crate) fn stable_id(prefix: &str, value: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{prefix}-{hash:016x}")
}
