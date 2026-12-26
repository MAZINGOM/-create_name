use crate::fiscal_repository;
use crate::models::{
    CompanyDetail, CompanyStat, DataMeta, FieldStat, FiscalTreeNode, FiscalUnitDetail,
    ProvinceStat, StatsResponse, TenderDetail, TenderFilter, TenderListResponse, UnmatchedBuyer,
};
use crate::repository;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{routing::get, Json, Router};
use duckdb::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

#[derive(Clone)]
struct AppState {
    db_path: Arc<String>,
}

pub fn router(db_path: String) -> Router {
    let state = AppState {
        db_path: Arc::new(db_path),
    };

    Router::new()
        .route("/healthz", get(healthz))
        .route("/top-companies", get(legacy_top_companies))
        .route("/province-stats", get(legacy_province_stats))
        .route("/director-stats", get(director_stats_unavailable))
        .route("/api/v1/status", get(status))
        .route("/api/v1/tenders", get(list_tenders))
        .route("/api/v1/tenders/{tender_id}", get(get_tender))
        .route("/api/v1/companies/{company_id}", get(get_company))
        .route("/api/v1/fiscal/tree", get(fiscal_tree_handler))
        .route("/api/v1/fiscal/units/{unit_id}", get(fiscal_unit_handler))
        .route("/api/v1/buyers/unmatched", get(unmatched_buyers_handler))
        .route("/api/v1/stats/companies", get(stats_companies))
        .route("/api/v1/stats/provinces", get(stats_provinces))
        .route("/api/v1/stats/fields", get(stats_fields))
        .with_state(state)
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok" }))
}

async fn status(State(state): State<AppState>) -> Result<Json<DataMeta>, ApiError> {
    let meta = db_call(&state, repository::metadata).await?;
    Ok(Json(meta))
}

async fn list_tenders(
    State(state): State<AppState>,
    Query(filter): Query<TenderFilter>,
) -> Result<Json<TenderListResponse>, ApiError> {
    let result = db_call(&state, move |conn| repository::list_tenders(conn, &filter)).await?;
    Ok(Json(result))
}

async fn get_tender(
    State(state): State<AppState>,
    Path(tender_id): Path<String>,
) -> Result<Json<TenderDetail>, ApiError> {
    let result = db_call(&state, move |conn| repository::get_tender(conn, &tender_id)).await?;
    match result {
        Some(detail) => Ok(Json(detail)),
        None => Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "tender_not_found",
            "Tender not found. The ETL may not have loaded it yet.",
        )),
    }
}

#[derive(Deserialize)]
struct LimitQuery {
    limit: Option<i64>,
}

async fn get_company(
    State(state): State<AppState>,
    Path(company_id): Path<String>,
    Query(query): Query<LimitQuery>,
) -> Result<Json<CompanyDetail>, ApiError> {
    let award_limit = query.limit.unwrap_or(50);
    let result = db_call(&state, move |conn| {
        repository::get_company(conn, &company_id, award_limit)
    })
    .await?;
    match result {
        Some(detail) => Ok(Json(detail)),
        None => Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "company_not_found",
            "Company not found in the normalized tender data.",
        )),
    }
}

async fn fiscal_tree_handler(
    State(state): State<AppState>,
) -> Result<Json<FiscalTreeNode>, ApiError> {
    let tree = db_call(&state, fiscal_repository::fiscal_tree).await?;
    Ok(Json(tree))
}

async fn fiscal_unit_handler(
    State(state): State<AppState>,
    Path(unit_id): Path<String>,
) -> Result<Json<FiscalUnitDetail>, ApiError> {
    let result = db_call(&state, move |conn| {
        fiscal_repository::fiscal_unit_detail(conn, &unit_id)
    })
    .await?;
    match result {
        Some(detail) => Ok(Json(detail)),
        None => Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "fiscal_unit_not_found",
            "Fiscal unit not found. Run the fiscal importer to load the official hierarchy.",
        )),
    }
}

#[derive(Deserialize)]
struct BuyerExportQuery {
    format: Option<String>,
}

async fn unmatched_buyers_handler(
    State(state): State<AppState>,
    Query(query): Query<BuyerExportQuery>,
) -> Result<Response, ApiError> {
    let buyers = db_call(&state, fiscal_repository::unmatched_buyers).await?;
    if query.format.as_deref() == Some("csv") {
        Ok(unmatched_buyers_csv(&buyers))
    } else {
        Ok(Json(buyers).into_response())
    }
}

fn csv_field(value: &str) -> String {
    if value.contains([',', '"', '\n']) {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

fn unmatched_buyers_csv(buyers: &[UnmatchedBuyer]) -> Response {
    let mut out =
        String::from("buyer_name,tender_count,award_count,disclosed_zar,provinces,sample_titles\n");
    for buyer in buyers {
        let row = [
            csv_field(&buyer.buyer_name),
            buyer.tender_count.to_string(),
            buyer.award_count.to_string(),
            buyer
                .disclosed_zar
                .map(|value| value.to_string())
                .unwrap_or_default(),
            csv_field(&buyer.provinces.join("; ")),
            csv_field(&buyer.sample_titles.join(" | ")),
        ];
        out.push_str(&row.join(","));
        out.push('\n');
    }
    ([("content-type", "text/csv; charset=utf-8")], out).into_response()
}

#[derive(Deserialize)]
struct TopQuery {
    limit: Option<i64>,
}

async fn stats_companies(
    State(state): State<AppState>,
    Query(query): Query<TopQuery>,
) -> Result<Json<StatsResponse<CompanyStat>>, ApiError> {
    let limit = query.limit.unwrap_or(100);
    let items = db_call(&state, move |conn| repository::top_companies(conn, limit)).await?;
    let meta = db_call(&state, repository::metadata).await?;
    Ok(Json(StatsResponse { meta, items }))
}

async fn stats_provinces(
    State(state): State<AppState>,
) -> Result<Json<StatsResponse<ProvinceStat>>, ApiError> {
    let items = db_call(&state, repository::province_stats).await?;
    let meta = db_call(&state, repository::metadata).await?;
    Ok(Json(StatsResponse { meta, items }))
}

async fn stats_fields(
    State(state): State<AppState>,
) -> Result<Json<StatsResponse<FieldStat>>, ApiError> {
    let items = db_call(&state, repository::field_stats).await?;
    let meta = db_call(&state, repository::metadata).await?;
    Ok(Json(StatsResponse { meta, items }))
}

async fn legacy_top_companies(
    State(state): State<AppState>,
    Query(query): Query<TopQuery>,
) -> Result<Json<Vec<CompanyStat>>, ApiError> {
    let limit = query.limit.unwrap_or(100);
    let items = db_call(&state, move |conn| repository::top_companies(conn, limit)).await?;
    Ok(Json(items))
}

async fn legacy_province_stats(
    State(state): State<AppState>,
) -> Result<Json<Vec<ProvinceStat>>, ApiError> {
    let items = db_call(&state, repository::province_stats).await?;
    Ok(Json(items))
}

async fn director_stats_unavailable() -> ApiError {
    ApiError::new(
        StatusCode::NOT_IMPLEMENTED,
        "director_data_unavailable",
        "Director data is not connected yet. The hard-coded sample endpoint has been retired.",
    )
}

async fn db_call<T, F>(state: &AppState, operation: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce(&Connection) -> duckdb::Result<T> + Send + 'static,
{
    let db_path = state.db_path.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = Connection::open(db_path.as_str())?;
        operation(&conn)
    })
    .await
    .map_err(|error| {
        eprintln!("Database worker failed: {error}");
        ApiError::internal()
    })?;

    result.map_err(ApiError::database)
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: &str) -> Self {
        Self {
            status,
            code,
            message: message.to_string(),
        }
    }

    fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "The server could not complete the request.",
        )
    }

    fn database(error: duckdb::Error) -> Self {
        eprintln!("Database query failed: {error}");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "database_error",
            "The database could not complete the query. This is not an empty result.",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorResponse {
            error: ErrorBody {
                code: self.code,
                message: self.message,
            },
        };
        (self.status, Json(body)).into_response()
    }
}

#[derive(Serialize)]
struct ErrorResponse {
    error: ErrorBody,
}

#[derive(Serialize)]
struct ErrorBody {
    code: &'static str,
    message: String,
}
