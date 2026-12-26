use crate::models::{
    AwardView, Classification, Company, CompanyAward, CompanyDetail, CompanyRef, CompanyStat,
    CompanyStats, DataMeta, FieldStat, ProvinceStat, TenderDetail, TenderEvent, TenderFilter,
    TenderListResponse, TenderSummary,
};
use duckdb::{params, Connection, OptionalExt, Result};

pub(crate) const SUMMARY_SELECT: &str = r#"
    SELECT
        t.tender_id,
        t.ocid,
        t.title,
        t.status,
        t.buyer_name,
        t.province,
        t.primary_field,
        t.published_at,
        t.submissions_open_at,
        t.closing_at,
        t.bid_opening_at,
        t.estimated_amount,
        t.currency,
        COALESCE(stats.award_count, 0),
        stats.total_disclosed_zar,
        t.source_url,
        t.retrieved_at,
        t.description,
        t.procurement_method
    FROM tenders t
    LEFT JOIN (
        SELECT tender_id, COUNT(*) AS award_count, SUM(amount_zar) AS total_disclosed_zar
        FROM tender_awards
        GROUP BY tender_id
    ) stats ON stats.tender_id = t.tender_id
"#;

pub fn metadata(conn: &Connection) -> Result<DataMeta> {
    let tender_count = conn.query_row("SELECT COUNT(*) FROM tenders", [], |row| row.get(0))?;
    let award_count = conn.query_row("SELECT COUNT(*) FROM tender_awards", [], |row| row.get(0))?;
    let company_count = conn.query_row("SELECT COUNT(*) FROM companies", [], |row| row.get(0))?;
    let last_successful_ingestion_at: Option<String> = conn.query_row(
        "SELECT MAX(finished_at) FROM ingestion_runs WHERE status = 'completed'",
        [],
        |row| row.get(0),
    )?;

    Ok(DataMeta {
        tender_count,
        award_count,
        company_count,
        last_successful_ingestion_at,
    })
}

pub fn list_tenders(conn: &Connection, filter: &TenderFilter) -> Result<TenderListResponse> {
    let limit = filter.limit.unwrap_or(50).clamp(1, 200);
    let offset = filter.offset.unwrap_or(0).max(0);
    let field_pattern = filter.field.as_ref().map(|value| format!("%{value}%"));
    let buyer_pattern = filter.buyer.as_ref().map(|value| format!("%{value}%"));
    let company_pattern = filter.company.as_ref().map(|value| format!("%{value}%"));

    let sql = format!(
        "{SUMMARY_SELECT}
         WHERE
             (?1 IS NULL OR LOWER(t.province) = LOWER(?1))
             AND (?2 IS NULL OR LOWER(COALESCE(t.primary_field, '')) LIKE LOWER(?2)
                  OR EXISTS (
                      SELECT 1 FROM tender_classifications tc
                      WHERE tc.tender_id = t.tender_id
                        AND (LOWER(COALESCE(tc.description, '')) LIKE LOWER(?2)
                             OR LOWER(COALESCE(tc.code, '')) LIKE LOWER(?2))
                  ))
             AND (?3 IS NULL OR LOWER(COALESCE(t.status, '')) = LOWER(?3))
             AND (?4 IS NULL OR LOWER(COALESCE(t.buyer_name, '')) LIKE LOWER(?4))
             AND (?5 IS NULL OR t.published_at >= ?5)
             AND (?6 IS NULL OR t.published_at <= ?6)
             AND (?7 IS NULL OR t.closing_at >= ?7)
             AND (?8 IS NULL OR t.closing_at <= ?8)
             AND (?9 IS NULL OR EXISTS (
                 SELECT 1
                 FROM tender_awards a
                 JOIN tender_award_suppliers aps ON aps.award_id = a.award_id
                 JOIN companies c ON c.company_id = aps.company_id
                 WHERE a.tender_id = t.tender_id
                   AND (LOWER(c.canonical_name) LIKE LOWER(?9)
                             OR LOWER(c.company_id) LIKE LOWER(?9))
             ))
         ORDER BY COALESCE(t.published_at, '') DESC, t.tender_id
         LIMIT ?10 OFFSET ?11"
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(
        params![
            filter.province.as_deref(),
            field_pattern.as_deref(),
            filter.status.as_deref(),
            buyer_pattern.as_deref(),
            filter.published_from.as_deref(),
            filter.published_to.as_deref(),
            filter.closing_from.as_deref(),
            filter.closing_to.as_deref(),
            company_pattern.as_deref(),
            limit + 1,
            offset
        ],
        summary_from_row,
    )?;
    let mut items = rows.collect::<Result<Vec<_>>>()?;
    let has_more = items.len() > limit as usize;
    if has_more {
        items.truncate(limit as usize);
    }

    Ok(TenderListResponse {
        items,
        limit,
        offset,
        next_offset: if has_more { Some(offset + limit) } else { None },
    })
}

pub fn get_tender(conn: &Connection, tender_id: &str) -> Result<Option<TenderDetail>> {
    let summary = conn
        .query_row(
            &format!("{SUMMARY_SELECT} WHERE t.tender_id = ?1"),
            params![tender_id],
            summary_from_row,
        )
        .optional()?;
    let Some(summary) = summary else {
        return Ok(None);
    };

    let mut stmt = conn.prepare(
        "SELECT scheme, code, description
         FROM tender_classifications
         WHERE tender_id = ?1
         ORDER BY COALESCE(description, ''), COALESCE(code, '')",
    )?;
    let classifications = stmt
        .query_map(params![tender_id], |row| {
            Ok(Classification {
                scheme: row.get(0)?,
                code: row.get(1)?,
                description: row.get(2)?,
            })
        })?
        .collect::<Result<Vec<_>>>()?;
    drop(stmt);

    let mut stmt = conn.prepare(
        "SELECT award_id, award_date, status, amount, currency, amount_zar, source_url
         FROM tender_awards
         WHERE tender_id = ?1
         ORDER BY COALESCE(award_date, '') DESC, award_id",
    )?;
    let mut awards = stmt
        .query_map(params![tender_id], |row| {
            Ok(AwardView {
                award_id: row.get(0)?,
                award_date: row.get(1)?,
                status: row.get(2)?,
                amount: row.get(3)?,
                currency: row.get(4)?,
                amount_zar: row.get(5)?,
                source_url: row.get(6)?,
                suppliers: Vec::new(),
            })
        })?
        .collect::<Result<Vec<_>>>()?;
    drop(stmt);

    for award in &mut awards {
        award.suppliers = suppliers_for_award(conn, &award.award_id)?;
    }

    let mut stmt = conn.prepare(
        "SELECT event_id, event_type, occurred_at, detail, source_url
         FROM tender_events
         WHERE tender_id = ?1
         ORDER BY COALESCE(occurred_at, '') DESC, event_id
         LIMIT 200",
    )?;
    let events = stmt
        .query_map(params![tender_id], |row| {
            Ok(TenderEvent {
                event_id: row.get(0)?,
                event_type: row.get(1)?,
                occurred_at: row.get(2)?,
                detail: row.get(3)?,
                source_url: row.get(4)?,
            })
        })?
        .collect::<Result<Vec<_>>>()?;

    Ok(Some(TenderDetail {
        summary,
        classifications,
        awards,
        events,
    }))
}

pub fn get_company(
    conn: &Connection,
    company_id: &str,
    award_limit: i64,
) -> Result<Option<CompanyDetail>> {
    let company = conn
        .query_row(
            "SELECT company_id, canonical_name, identifier_scheme, identifier_value,
                    registration_date, province, source_url, retrieved_at
             FROM companies WHERE company_id = ?1",
            params![company_id],
            company_from_row,
        )
        .optional()?;
    let Some(company) = company else {
        return Ok(None);
    };

    let stats = conn.query_row(
        "SELECT COUNT(*),
                SUM(a.amount_zar),
                COUNT(*) FILTER (WHERE a.amount_zar IS NULL)
         FROM tender_awards a
         JOIN tender_award_suppliers aps ON aps.award_id = a.award_id
         WHERE aps.company_id = ?1",
        params![company_id],
        |row| {
            Ok(CompanyStats {
                awards: row.get(0)?,
                total_zar: row.get(1)?,
                missing_amount_awards: row.get(2)?,
            })
        },
    )?;

    let limit = award_limit.clamp(1, 200);
    let mut stmt = conn.prepare(
        "SELECT a.award_id, a.tender_id, t.title, t.province, a.award_date,
                a.amount, a.currency, a.amount_zar, a.source_url
         FROM tender_awards a
         JOIN tender_award_suppliers aps ON aps.award_id = a.award_id
         JOIN tenders t ON t.tender_id = a.tender_id
         WHERE aps.company_id = ?1
         ORDER BY COALESCE(a.award_date, '') DESC, a.award_id
         LIMIT ?2",
    )?;
    let awards = stmt
        .query_map(params![company_id, limit], |row| {
            Ok(CompanyAward {
                award_id: row.get(0)?,
                tender_id: row.get(1)?,
                tender_title: row.get(2)?,
                province: row.get(3)?,
                award_date: row.get(4)?,
                amount: row.get(5)?,
                currency: row.get(6)?,
                amount_zar: row.get(7)?,
                source_url: row.get(8)?,
            })
        })?
        .collect::<Result<Vec<_>>>()?;

    Ok(Some(CompanyDetail {
        company,
        stats,
        awards,
    }))
}

pub fn top_companies(conn: &Connection, limit: i64) -> Result<Vec<CompanyStat>> {
    let limit = limit.clamp(1, 500);
    let mut stmt = conn.prepare(
        "SELECT c.company_id, c.canonical_name, COUNT(*),
                SUM(a.amount_zar),
                COUNT(*) FILTER (WHERE a.amount_zar IS NULL)
         FROM companies c
         JOIN tender_award_suppliers aps ON aps.company_id = c.company_id
         JOIN tender_awards a ON a.award_id = aps.award_id
         GROUP BY c.company_id, c.canonical_name
         ORDER BY SUM(a.amount_zar) DESC NULLS LAST, c.canonical_name
         LIMIT ?1",
    )?;
    stmt.query_map(params![limit], |row| {
        Ok(CompanyStat {
            company_id: row.get(0)?,
            company: row.get(1)?,
            awards: row.get(2)?,
            total_zar: row.get(3)?,
            missing_amount_awards: row.get(4)?,
        })
    })?
    .collect::<Result<Vec<_>>>()
}

pub fn province_stats(conn: &Connection) -> Result<Vec<ProvinceStat>> {
    let mut stmt = conn.prepare(
        "WITH province_awards AS (
             SELECT COALESCE(t.province, 'Unspecified') AS province,
                    a.award_id, a.tender_id, a.amount_zar
             FROM tender_awards a
             JOIN tenders t ON t.tender_id = a.tender_id
         ), province_suppliers AS (
             SELECT province, COUNT(*) AS suppliers
             FROM (
                 SELECT DISTINCT pa.province, aps.company_id
                 FROM province_awards pa
                 JOIN tender_award_suppliers aps ON aps.award_id = pa.award_id
             ) supplier_rows
             GROUP BY province
         )
         SELECT pa.province,
                COALESCE(ps.suppliers, 0),
                COUNT(DISTINCT pa.tender_id),
                COUNT(pa.award_id),
                SUM(pa.amount_zar),
                COUNT(pa.award_id) FILTER (WHERE pa.amount_zar IS NULL)
         FROM province_awards pa
         LEFT JOIN province_suppliers ps ON ps.province = pa.province
         GROUP BY pa.province, ps.suppliers
         ORDER BY SUM(pa.amount_zar) DESC NULLS LAST, pa.province",
    )?;
    stmt.query_map([], |row| {
        Ok(ProvinceStat {
            province: row.get(0)?,
            suppliers: row.get(1)?,
            tenders: row.get(2)?,
            awards: row.get(3)?,
            total_zar: row.get(4)?,
            missing_amount_awards: row.get(5)?,
        })
    })?
    .collect::<Result<Vec<_>>>()
}

pub fn field_stats(conn: &Connection) -> Result<Vec<FieldStat>> {
    let mut stmt = conn.prepare(
        "SELECT COALESCE(t.primary_field, 'Unspecified'),
                COUNT(DISTINCT t.tender_id),
                COUNT(a.award_id),
                SUM(a.amount_zar),
                COUNT(a.award_id) FILTER (WHERE a.amount_zar IS NULL)
         FROM tender_awards a
         JOIN tenders t ON t.tender_id = a.tender_id
         GROUP BY COALESCE(t.primary_field, 'Unspecified')
         ORDER BY SUM(a.amount_zar) DESC NULLS LAST, COALESCE(t.primary_field, 'Unspecified')",
    )?;
    stmt.query_map([], |row| {
        Ok(FieldStat {
            field: row.get(0)?,
            tenders: row.get(1)?,
            awards: row.get(2)?,
            total_zar: row.get(3)?,
            missing_amount_awards: row.get(4)?,
        })
    })?
    .collect::<Result<Vec<_>>>()
}

pub(crate) fn summary_from_row(row: &duckdb::Row<'_>) -> Result<TenderSummary> {
    Ok(TenderSummary {
        tender_id: row.get(0)?,
        ocid: row.get(1)?,
        title: row.get(2)?,
        status: row.get(3)?,
        buyer_name: row.get(4)?,
        province: row.get(5)?,
        primary_field: row.get(6)?,
        published_at: row.get(7)?,
        submissions_open_at: row.get(8)?,
        closing_at: row.get(9)?,
        bid_opening_at: row.get(10)?,
        estimated_amount: row.get(11)?,
        currency: row.get(12)?,
        award_count: row.get(13)?,
        total_disclosed_zar: row.get(14)?,
        source_url: row.get(15)?,
        retrieved_at: row.get(16)?,
        description: row.get(17)?,
        procurement_method: row.get(18)?,
    })
}

fn company_from_row(row: &duckdb::Row<'_>) -> Result<Company> {
    Ok(Company {
        company_id: row.get(0)?,
        name: row.get(1)?,
        identifier_scheme: row.get(2)?,
        identifier_value: row.get(3)?,
        registration_date: row.get(4)?,
        province: row.get(5)?,
        source_url: row.get(6)?,
        retrieved_at: row.get(7)?,
    })
}

fn suppliers_for_award(conn: &Connection, award_id: &str) -> Result<Vec<CompanyRef>> {
    let mut stmt = conn.prepare(
        "SELECT aps.company_id, COALESCE(c.canonical_name, aps.supplier_name)
         FROM tender_award_suppliers aps
         LEFT JOIN companies c ON c.company_id = aps.company_id
         WHERE aps.award_id = ?1
         ORDER BY COALESCE(c.canonical_name, aps.supplier_name)",
    )?;
    stmt.query_map(params![award_id], |row| {
        Ok(CompanyRef {
            company_id: row.get(0)?,
            name: row.get(1)?,
        })
    })?
    .collect::<Result<Vec<_>>>()
}
