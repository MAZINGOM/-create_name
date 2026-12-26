use crate::models::{
    AuditOpinionRecord, CompanyStat, FiscalAllocationRecord, FiscalTreeNode, FiscalUnitDetail,
    FiscalUnitSummary, MunicipalFinancialRecord, ProcurementSummary, TenderSummary,
    UnitProcurementRollup, UnmatchedBuyer,
};
use crate::repository::{summary_from_row, SUMMARY_SELECT};
use duckdb::{params, Connection, Result};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
struct UnitRow {
    unit_id: String,
    name: String,
    unit_type: String,
    sphere: String,
    parent_unit_id: Option<String>,
    province: Option<String>,
    vote_number: Option<i64>,
    municipality_code: Option<String>,
    is_active: bool,
    source_url: Option<String>,
    retrieved_at: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct BudgetValues {
    main: Option<f64>,
    adjusted: Option<f64>,
    actual: Option<f64>,
}

pub fn fiscal_tree(conn: &Connection) -> Result<FiscalTreeNode> {
    let rows = load_unit_rows(conn)?;
    if rows.is_empty() {
        return Ok(FiscalTreeNode {
            unit: empty_root(),
            children: Vec::new(),
        });
    }

    let budgets = load_budget_values(conn)?;
    let direct_procurement = load_direct_procurement(conn)?;
    let global_procurement = load_global_procurement(conn)?;
    let summaries = rows
        .iter()
        .map(|row| {
            (
                row.unit_id.clone(),
                unit_summary(
                    row,
                    budgets.get(&row.unit_id),
                    direct_procurement
                        .get(&row.unit_id)
                        .copied()
                        .map(rollup_from_tuple),
                ),
            )
        })
        .collect::<HashMap<_, _>>();
    let mut children_by_parent: HashMap<Option<String>, Vec<&UnitRow>> = HashMap::new();
    for row in &rows {
        children_by_parent
            .entry(row.parent_unit_id.clone())
            .or_default()
            .push(row);
    }

    fn build(
        unit_id: &str,
        children_by_parent: &HashMap<Option<String>, Vec<&UnitRow>>,
        summaries: &HashMap<String, FiscalUnitSummary>,
    ) -> Option<FiscalTreeNode> {
        let unit = summaries.get(unit_id)?.clone();
        let mut children = children_by_parent
            .get(&Some(unit_id.to_string()))
            .map(|children| {
                children
                    .iter()
                    .filter_map(|child| build(&child.unit_id, children_by_parent, summaries))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        children.sort_by_key(|child| (unit_rank(&child.unit.unit_type), child.unit.name.clone()));
        Some(FiscalTreeNode { unit, children })
    }

    let mut tree =
        build("country:south-africa", &children_by_parent, &summaries).ok_or_else(|| {
            duckdb::Error::FromSqlConversionFailure(
                0,
                duckdb::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "fiscal root unit is missing",
                )),
            )
        })?;
    accumulate_procurement(&mut tree);
    // The country root reports every tender, including buyers that are not
    // mapped to any fiscal unit — matching the unit-detail read path.
    tree.unit.procurement = rollup_from_tuple(global_procurement);
    Ok(tree)
}

/// Post-order rollup: each unit's procurement total includes its whole
/// subtree, so national ≥ provincial ≥ municipal along any path.
fn accumulate_procurement(node: &mut FiscalTreeNode) {
    for child in &mut node.children {
        accumulate_procurement(child);
    }
    for child in &node.children {
        node.unit.procurement.tender_count += child.unit.procurement.tender_count;
        node.unit.procurement.award_count += child.unit.procurement.award_count;
        node.unit.procurement.disclosed_zar = add_optional(
            node.unit.procurement.disclosed_zar,
            child.unit.procurement.disclosed_zar,
        );
    }
}

fn add_optional(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left + right),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
    }
}

fn rollup_from_tuple(
    (tender_count, award_count, disclosed_zar): (i64, i64, f64),
) -> UnitProcurementRollup {
    UnitProcurementRollup {
        tender_count,
        award_count,
        disclosed_zar: if disclosed_zar > 0.0 {
            Some(disclosed_zar)
        } else {
            None
        },
    }
}

/// Procurement recorded directly against each unit through buyer_unit_map
/// (one row per buyer, so no double counting across units).
fn load_direct_procurement(conn: &Connection) -> Result<HashMap<String, (i64, i64, f64)>> {
    let mut stmt = conn.prepare(
        "SELECT m.unit_id,
                COUNT(DISTINCT t.tender_id) AS tender_count,
                COUNT(DISTINCT a.award_id) AS award_count,
                COALESCE(SUM(a.amount_zar), 0) AS disclosed_zar
         FROM buyer_unit_map m
         JOIN tenders t ON t.buyer_name = m.buyer_name
         LEFT JOIN tender_awards a ON a.tender_id = t.tender_id
         WHERE m.unit_id IS NOT NULL
         GROUP BY m.unit_id",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, f64>(3)?,
        ))
    })?;
    Ok(rows
        .filter_map(|row| row.ok())
        .map(|(unit_id, tenders, awards, zar)| (unit_id, (tenders, awards, zar)))
        .collect())
}

fn load_global_procurement(conn: &Connection) -> Result<(i64, i64, f64)> {
    conn.query_row(
        "SELECT COUNT(DISTINCT t.tender_id),
                COUNT(DISTINCT a.award_id),
                COALESCE(SUM(a.amount_zar), 0)
         FROM tenders t
         LEFT JOIN tender_awards a ON a.tender_id = t.tender_id",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
}

pub fn unmatched_buyers(conn: &Connection) -> Result<Vec<UnmatchedBuyer>> {
    let mut stmt = conn.prepare(
        "SELECT m.buyer_name,
                COUNT(DISTINCT t.tender_id) AS tender_count,
                COUNT(DISTINCT a.award_id) AS award_count,
                SUM(a.amount_zar) AS disclosed_zar,
                string_agg(DISTINCT COALESCE(NULLIF(t.province, ''), 'Unspecified'), ', ') AS provinces
         FROM buyer_unit_map m
         JOIN tenders t ON t.buyer_name = m.buyer_name
         LEFT JOIN tender_awards a ON a.tender_id = t.tender_id
         WHERE m.unit_id IS NULL
         GROUP BY m.buyer_name
         ORDER BY disclosed_zar DESC NULLS LAST, tender_count DESC",
    )?;
    let mut rows = stmt.query_map([], |row| {
        let provinces: Option<String> = row.get(4)?;
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, Option<f64>>(3)?,
            provinces.unwrap_or_default(),
        ))
    })?;
    let mut buyers = Vec::new();
    let mut sample_stmt = conn.prepare(
        "SELECT buyer_name, title FROM (
             SELECT m.buyer_name, t.title,
                    ROW_NUMBER() OVER (PARTITION BY m.buyer_name
                                       ORDER BY COALESCE(t.published_at, '') DESC) AS rn
             FROM buyer_unit_map m
             JOIN tenders t ON t.buyer_name = m.buyer_name
             WHERE m.unit_id IS NULL
         ) ranked
         WHERE rn <= 3",
    )?;
    let mut samples: HashMap<String, Vec<String>> = HashMap::new();
    let sample_rows = sample_stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
    })?;
    for sample in sample_rows {
        let (buyer, title) = sample?;
        if let Some(title) = title {
            samples.entry(buyer).or_default().push(title);
        }
    }
    drop(sample_stmt);
    for row in rows.by_ref() {
        let (buyer_name, tender_count, award_count, disclosed_zar, provinces) = row?;
        buyers.push(UnmatchedBuyer {
            sample_titles: samples.remove(&buyer_name).unwrap_or_default(),
            provinces: provinces
                .split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(str::to_string)
                .collect(),
            buyer_name,
            tender_count,
            award_count,
            disclosed_zar,
        });
    }
    Ok(buyers)
}

pub fn fiscal_unit_detail(conn: &Connection, unit_id: &str) -> Result<Option<FiscalUnitDetail>> {
    let rows = load_unit_rows(conn)?;
    let Some(unit_row) = rows.iter().find(|row| row.unit_id == unit_id) else {
        return Ok(None);
    };
    let subtree_ids = subtree_unit_ids(unit_id, &rows);
    let budgets = load_budget_values(conn)?;
    let direct_procurement = load_direct_procurement(conn)?;
    let global_procurement = load_global_procurement(conn)?;
    let subtree_contains_root = subtree_ids.contains("country:south-africa");
    let unit_procurement = if subtree_contains_root {
        rollup_from_tuple(global_procurement)
    } else {
        let mut rollup = UnitProcurementRollup::default();
        for id in &subtree_ids {
            if let Some((tenders, awards, zar)) = direct_procurement.get(id).copied() {
                rollup.tender_count += tenders;
                rollup.award_count += awards;
                rollup.disclosed_zar = add_optional(
                    rollup.disclosed_zar,
                    if zar > 0.0 { Some(zar) } else { None },
                );
            }
        }
        rollup
    };
    let unit = unit_summary(unit_row, budgets.get(unit_id), Some(unit_procurement));

    let mut allocation_stmt = conn.prepare(
        "SELECT financial_year, phase, programme, amount
         FROM fiscal_allocations
         WHERE unit_id = ?1
         ORDER BY financial_year DESC, phase, programme
         LIMIT 500",
    )?;
    let allocations = allocation_stmt
        .query_map(params![unit_id], |row| {
            Ok(FiscalAllocationRecord {
                financial_year: row.get(0)?,
                phase: row.get(1)?,
                programme: row.get(2)?,
                amount: row.get(3)?,
            })
        })?
        .collect::<Result<Vec<_>>>()?;
    drop(allocation_stmt);

    let municipal = conn
        .query_row(
            "SELECT financial_year, income_budget, income_actual, spending_budget, spending_actual,
                    operating_variance_percent, capital_variance_percent, uifw_expenditure_percent,
                    cash_coverage_months, cash_balance_zar, debtors_collection_rate_percent,
                    repairs_maintenance_percent, contracted_services_percent,
                    equitable_share, national_conditional_grants
             FROM municipal_financials
             WHERE unit_id = ?1
             ORDER BY financial_year DESC
             LIMIT 1",
            params![unit_id],
            |row| {
                Ok(MunicipalFinancialRecord {
                    financial_year: row.get(0)?,
                    income_budget: row.get(1)?,
                    income_actual: row.get(2)?,
                    spending_budget: row.get(3)?,
                    spending_actual: row.get(4)?,
                    operating_variance_percent: row.get(5)?,
                    capital_variance_percent: row.get(6)?,
                    uifw_expenditure_percent: row.get(7)?,
                    cash_coverage_months: row.get(8)?,
                    cash_balance_zar: row.get(9)?,
                    debtors_collection_rate_percent: row.get(10)?,
                    repairs_maintenance_percent: row.get(11)?,
                    contracted_services_percent: row.get(12)?,
                    equitable_share: row.get(13)?,
                    national_conditional_grants: row.get(14)?,
                })
            },
        )
        .ok();

    let mut audit_stmt = conn.prepare(
        "SELECT financial_year, rating, result, report_url
         FROM audit_opinions
         WHERE unit_id = ?1
         ORDER BY financial_year DESC
         LIMIT 20",
    )?;
    let audit_opinions = audit_stmt
        .query_map(params![unit_id], |row| {
            Ok(AuditOpinionRecord {
                financial_year: row.get(0)?,
                rating: row.get(1)?,
                result: row.get(2)?,
                report_url: row.get(3)?,
            })
        })?
        .collect::<Result<Vec<_>>>()?;
    drop(audit_stmt);

    let procurement = load_procurement_detail(conn, &subtree_ids)?;
    Ok(Some(FiscalUnitDetail {
        unit,
        allocations,
        municipal,
        audit_opinions,
        procurement: procurement.summary,
        top_companies: procurement.top_companies,
        tenders: procurement.tenders,
    }))
}

fn load_unit_rows(conn: &Connection) -> Result<Vec<UnitRow>> {
    let mut stmt = conn.prepare(
        "SELECT unit_id, name, unit_type, sphere, parent_unit_id, province, vote_number,
                municipality_code, is_active, source_url, retrieved_at
         FROM fiscal_units",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(UnitRow {
            unit_id: row.get(0)?,
            name: row.get(1)?,
            unit_type: row.get(2)?,
            sphere: row.get(3)?,
            parent_unit_id: row.get(4)?,
            province: row.get(5)?,
            vote_number: row.get(6)?,
            municipality_code: row.get(7)?,
            is_active: row.get(8)?,
            source_url: row.get(9)?,
            retrieved_at: row.get(10)?,
        })
    })?;
    rows.collect()
}

fn load_budget_values(conn: &Connection) -> Result<HashMap<String, BudgetValues>> {
    let mut stmt = conn.prepare(
        "SELECT unit_id, financial_year, phase, amount
         FROM fiscal_allocations
         WHERE programme IS NULL",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, f64>(3)?,
        ))
    })?;

    let rows = rows.collect::<Result<Vec<_>>>()?;
    let mut latest_years = HashMap::new();
    for (unit_id, year, _, _) in &rows {
        let year_entry = latest_years.entry(unit_id.clone()).or_insert(*year);
        if year > year_entry {
            *year_entry = *year;
        }
    }

    let mut values: HashMap<String, BudgetValues> = HashMap::new();
    for (unit_id, year, phase, amount) in rows {
        if latest_years.get(&unit_id).copied() != Some(year) {
            continue;
        }
        let phase = phase.to_lowercase();
        let budget = values.entry(unit_id).or_default();
        if phase.contains("main appropriation") {
            budget.main = Some(amount);
        } else if phase.contains("adjusted appropriation") {
            budget.adjusted = Some(amount);
        } else if phase.contains("audited") || phase.contains("audit outcome") {
            budget.actual = Some(amount);
        }
    }
    Ok(values)
}

fn unit_summary(
    row: &UnitRow,
    budgets: Option<&BudgetValues>,
    procurement: Option<UnitProcurementRollup>,
) -> FiscalUnitSummary {
    let budgets = budgets.cloned().unwrap_or_default();
    FiscalUnitSummary {
        unit_id: row.unit_id.clone(),
        name: row.name.clone(),
        unit_type: row.unit_type.clone(),
        sphere: row.sphere.clone(),
        parent_unit_id: row.parent_unit_id.clone(),
        province: row.province.clone(),
        vote_number: row.vote_number,
        municipality_code: row.municipality_code.clone(),
        is_active: row.is_active,
        current_main_budget: budgets.main,
        current_adjusted_budget: budgets.adjusted,
        latest_actual_spend: budgets.actual,
        procurement: procurement.unwrap_or_default(),
        source_url: row.source_url.clone(),
        retrieved_at: row.retrieved_at.clone(),
    }
}

fn empty_root() -> FiscalUnitSummary {
    FiscalUnitSummary {
        unit_id: "country:south-africa".to_string(),
        name: "South Africa".to_string(),
        unit_type: "country".to_string(),
        sphere: "national".to_string(),
        parent_unit_id: None,
        province: None,
        vote_number: None,
        municipality_code: None,
        is_active: true,
        current_main_budget: None,
        current_adjusted_budget: None,
        latest_actual_spend: None,
        procurement: UnitProcurementRollup::default(),
        source_url: None,
        retrieved_at: None,
    }
}

fn subtree_unit_ids(unit_id: &str, rows: &[UnitRow]) -> HashSet<String> {
    let children = rows
        .iter()
        .filter_map(|row| {
            row.parent_unit_id
                .as_ref()
                .map(|parent| (parent.clone(), row.unit_id.clone()))
        })
        .fold(
            HashMap::<String, Vec<String>>::new(),
            |mut map, (parent, child)| {
                map.entry(parent).or_default().push(child);
                map
            },
        );
    let mut result = HashSet::new();
    let mut stack = vec![unit_id.to_string()];
    while let Some(current) = stack.pop() {
        if result.insert(current.clone()) {
            if let Some(children) = children.get(&current) {
                stack.extend(children.iter().cloned());
            }
        }
    }
    result
}

fn unit_rank(unit_type: &str) -> u8 {
    match unit_type {
        "province" => 0,
        "department" => 1,
        "provincial_department" => 2,
        "municipality" => 3,
        _ => 4,
    }
}

struct ProcurementDetail {
    summary: ProcurementSummary,
    top_companies: Vec<CompanyStat>,
    tenders: Vec<TenderSummary>,
}

fn load_procurement_detail(
    conn: &Connection,
    subtree_ids: &HashSet<String>,
) -> Result<ProcurementDetail> {
    let empty = || ProcurementDetail {
        summary: ProcurementSummary {
            tender_count: 0,
            award_count: 0,
            disclosed_zar: None,
            company_count: 0,
        },
        top_companies: Vec::new(),
        tenders: Vec::new(),
    };

    let is_country = subtree_ids.contains("country:south-africa");
    let buyer_to_unit = load_buyer_to_unit(conn)?;

    // Filter tenders in SQL through the stored normalized buyer name. The
    // country root keeps every tender (including unmatched buyers); deeper
    // units only see tenders whose buyer maps into their subtree.
    let mut tender_sql = SUMMARY_SELECT.to_string();
    if !is_country {
        let norms = subtree_buyer_norms(subtree_ids, &buyer_to_unit);
        if norms.is_empty() {
            return Ok(empty());
        }
        let list = sql_list(&norms);
        tender_sql.push_str(&format!(" WHERE t.buyer_name_norm IN ({list})"));
    }
    tender_sql.push_str(" ORDER BY COALESCE(t.published_at, '') DESC, t.tender_id LIMIT 2000");

    let mut tender_stmt = conn.prepare(&tender_sql)?;
    let tender_rows = tender_stmt
        .query_map([], summary_from_row)?
        .collect::<Result<Vec<_>>>()?;
    drop(tender_stmt);
    if tender_rows.is_empty() {
        return Ok(empty());
    }

    let tender_ids = tender_rows
        .iter()
        .map(|tender| tender.tender_id.clone())
        .collect::<Vec<_>>();

    let mut award_stmt = conn.prepare(&format!(
        "SELECT award_id, tender_id, amount_zar FROM tender_awards WHERE tender_id IN ({})",
        sql_list(&tender_ids)
    ))?;
    let award_rows = award_stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<f64>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>>>()?;
    drop(award_stmt);

    let award_amounts: HashMap<String, Option<f64>> = award_rows
        .iter()
        .map(|(award_id, _, amount)| (award_id.clone(), *amount))
        .collect();
    let award_ids = award_rows
        .iter()
        .map(|(award_id, _, _)| award_id.clone())
        .collect::<Vec<_>>();
    let disclosed_zar = award_amounts.values().flatten().copied().sum::<f64>();

    let supplier_rows = if award_ids.is_empty() {
        Vec::new()
    } else {
        let mut supplier_stmt = conn.prepare(&format!(
            "SELECT award_id, company_id FROM tender_award_suppliers WHERE award_id IN ({})",
            sql_list(&award_ids)
        ))?;
        let rows = supplier_stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>>>()?;
        drop(supplier_stmt);
        rows
    };
    let company_ids = supplier_rows
        .iter()
        .map(|(_, company_id)| company_id.clone())
        .collect::<HashSet<_>>();
    let company_count = company_ids.len() as i64;

    let names = if company_ids.is_empty() {
        HashMap::new()
    } else {
        let id_list = sql_list(&company_ids.iter().cloned().collect::<Vec<_>>());
        let mut company_names = conn.prepare(&format!(
            "SELECT company_id, canonical_name FROM companies WHERE company_id IN ({id_list})"
        ))?;
        let names = company_names
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<HashMap<_, _>>>()?;
        drop(company_names);
        names
    };

    let mut company_stats: HashMap<String, (i64, f64, i64)> = HashMap::new();
    for (award_id, company_id) in &supplier_rows {
        let amount = award_amounts.get(award_id).copied().flatten();
        let entry = company_stats
            .entry(company_id.clone())
            .or_insert((0, 0.0, 0));
        entry.0 += 1;
        if let Some(amount) = amount {
            entry.1 += amount;
        } else {
            entry.2 += 1;
        }
    }
    let mut top_companies = company_stats
        .into_iter()
        .map(|(company_id, (awards, total, missing))| CompanyStat {
            company: names
                .get(&company_id)
                .cloned()
                .unwrap_or(company_id.clone()),
            company_id,
            awards,
            total_zar: if total > 0.0 { Some(total) } else { None },
            missing_amount_awards: missing,
        })
        .collect::<Vec<_>>();
    top_companies.sort_by(|left, right| {
        right
            .total_zar
            .partial_cmp(&left.total_zar)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left.company.cmp(&right.company))
    });
    top_companies.truncate(10);

    Ok(ProcurementDetail {
        summary: ProcurementSummary {
            tender_count: tender_rows.len() as i64,
            award_count: award_rows.len() as i64,
            disclosed_zar: if disclosed_zar > 0.0 {
                Some(disclosed_zar)
            } else {
                None
            },
            company_count,
        },
        top_companies,
        tenders: tender_rows.into_iter().take(8).collect(),
    })
}

fn subtree_buyer_norms(
    subtree_ids: &HashSet<String>,
    buyer_to_unit: &HashMap<String, String>,
) -> Vec<String> {
    buyer_to_unit
        .iter()
        .filter(|(_, unit_id)| subtree_ids.contains(*unit_id))
        .map(|(norm, _)| norm.clone())
        .collect()
}

fn sql_list(values: &[String]) -> String {
    values
        .iter()
        .map(|value| format!("'{}'", value.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ")
}

fn load_buyer_to_unit(conn: &Connection) -> Result<HashMap<String, String>> {
    let mut stmt = conn
        .prepare("SELECT buyer_name_norm, unit_id FROM buyer_unit_map WHERE unit_id IS NOT NULL")?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    rows.collect()
}
