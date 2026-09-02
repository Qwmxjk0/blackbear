use crate::{discovery::PostgresDiscoveryPlan, safe_postgres_error};
use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CollectionBatch, CollectionRequest, ConnectorError,
    QueryTextPolicy, RawQueryObservation, SupportState,
};
use blackbear_core_domain::{DatabaseScope, MetricTemporality, QuerySeriesIdentity};
use chrono::Utc;
use tokio_postgres::{Client, Error as PostgresError};

pub(crate) async fn collect_queries(
    client: &mut Client,
    scope: &DatabaseScope,
    plan: PostgresDiscoveryPlan,
    request: CollectionRequest,
) -> Result<CollectionBatch, ConnectorError> {
    if request.max_observations == 0 {
        return Ok(empty_batch(plan, false));
    }
    if request.max_query_bytes < 4 {
        return Err(ConnectorError::Collection(
            "max_query_bytes must be at least four".into(),
        ));
    }
    if !matches!(
        &plan.report.support,
        SupportState::Supported | SupportState::Preview
    ) {
        return Ok(empty_batch(plan, false));
    }
    let query_analytics_available = plan
        .report
        .capability(&CapabilityId::query_analytics())
        .is_some_and(|status| status.state == CapabilityState::Available);
    let query_text_available = plan
        .report
        .capability(&CapabilityId::query_text())
        .is_some_and(|status| status.state == CapabilityState::Available);
    let Some(statement_stats) = plan.statement_stats.clone() else {
        return Ok(empty_batch(plan, false));
    };
    if !query_analytics_available
        || !plan
            .report
            .capability(&CapabilityId::least_privilege())
            .is_some_and(|status| status.state == CapabilityState::Available)
    {
        return Ok(empty_batch(plan, false));
    }
    let collect_query_text =
        matches!(request.query_text_policy, QueryTextPolicy::Collect) && query_text_available;
    let mut plan = plan;
    if !collect_query_text {
        if let Some(status) = plan
            .report
            .capabilities
            .iter_mut()
            .find(|status| status.capability == CapabilityId::query_text())
        {
            status.state = CapabilityState::Unavailable;
            status.reason_code = Some(
                if matches!(request.query_text_policy, QueryTextPolicy::Omit) {
                    "query_text_policy_disabled".into()
                } else {
                    "query_text_unavailable".into()
                },
            );
        }
    }

    let transaction = client.transaction().await.map_err(collection_error)?;
    transaction
        .batch_execute("SET TRANSACTION READ ONLY")
        .await
        .map_err(collection_error)?;
    let timeout_ms = request.deadline.as_millis().clamp(1, 1_000) as i32;
    let timeout_setting = format!("{timeout_ms}ms");
    transaction
        .query_one(
            "SELECT pg_catalog.set_config('statement_timeout', $1, true)",
            &[&timeout_setting],
        )
        .await
        .map_err(collection_error)?;

    const HARD_MAX_QUERY_BYTES: usize = 256 * 1024;
    const HARD_MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
    const ESTIMATED_ROW_OVERHEAD: usize = 512;
    let batch_byte_limit = request.max_batch_bytes.min(HARD_MAX_BATCH_BYTES);
    if batch_byte_limit <= ESTIMATED_ROW_OVERHEAD + 4 {
        return Err(ConnectorError::Collection(
            "max_batch_bytes is too small for one bounded observation".into(),
        ));
    }
    let query_byte_limit = request
        .max_query_bytes
        .min(HARD_MAX_QUERY_BYTES)
        .min(batch_byte_limit - ESTIMATED_ROW_OVERHEAD);
    let max_rows_by_bytes = batch_byte_limit / (query_byte_limit + ESTIMATED_ROW_OVERHEAD);
    let limit = request.max_observations.min(max_rows_by_bytes).min(10_000);
    if limit == 0 {
        return Ok(empty_batch(plan, false));
    }
    let source_epoch_before =
        source_epoch(&transaction, statement_stats.info_relation.as_deref()).await?;
    let query_character_limit = query_byte_limit / 4;
    let timing = statement_stats.timing.sql_name();
    let query_projection = if collect_query_text {
        format!("pg_catalog.left(query, {query_character_limit})")
    } else {
        "''::text".into()
    };
    let query_predicate = if collect_query_text {
        " AND query IS NOT NULL"
    } else {
        ""
    };
    let sql = format!(
        "SELECT userid::text, dbid::text, queryid::text, toplevel::text, {query_projection}, calls::bigint, {timing}::double precision, rows::bigint FROM {} WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()) AND queryid IS NOT NULL{query_predicate} ORDER BY {timing} DESC LIMIT {limit}",
        statement_stats.relation,
    );
    let rows = transaction
        .query(&sql, &[])
        .await
        .map_err(collection_error)?;
    let complete = rows.len() < limit;
    let observed_at = Utc::now();
    let mut observations = Vec::with_capacity(rows.len());
    for row in rows {
        let user_id: String = row.get(0);
        let database_id: String = row.get(1);
        let query_id: String = row.get(2);
        let statement_kind: String = row.get(3);
        let sql: String = row.get(4);
        let calls = nonnegative(row.get::<_, i64>(5), "calls")?;
        let total_duration_ms: f64 = row.get(6);
        let result_rows = nonnegative(row.get::<_, i64>(7), "rows")?;
        observations.push(RawQueryObservation {
            observation_id: format!(
                "postgresql:{user_id}:{database_id}:{query_id}:{statement_kind}:{}",
                observed_at.timestamp_micros()
            ),
            observed_at,
            window_start: None,
            scope: scope.clone(),
            series: QuerySeriesIdentity {
                source: "postgres.pg_stat_statements".into(),
                native_query_id: query_id,
                native_statement_id: Some(statement_kind),
                native_user_id: Some(user_id),
                native_database_id: Some(database_id),
            },
            sql: truncate_utf8(sql, query_byte_limit),
            calls,
            total_duration_ms,
            rows: result_rows,
        });
    }
    let source_epoch_after =
        source_epoch(&transaction, statement_stats.info_relation.as_deref()).await?;
    if source_epoch_before != source_epoch_after {
        return Err(ConnectorError::Collection(
            "statement statistics reset during collection".into(),
        ));
    }
    transaction.commit().await.map_err(collection_error)?;
    Ok(CollectionBatch {
        observations,
        discovery: plan.report,
        collected_at: observed_at,
        source_epoch: source_epoch_after,
        temporality: MetricTemporality::Cumulative,
        complete,
    })
}

async fn source_epoch(
    transaction: &tokio_postgres::Transaction<'_>,
    info_relation: Option<&str>,
) -> Result<Option<String>, ConnectorError> {
    let sql = info_relation.map_or_else(
        || "SELECT ((EXTRACT(EPOCH FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint)::text".to_owned(),
        |relation| {
            format!(
                "SELECT COALESCE((SELECT ((EXTRACT(EPOCH FROM stats_reset) * 1000000)::bigint)::text FROM {relation} LIMIT 1), ((EXTRACT(EPOCH FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint)::text)"
            )
        },
    );
    transaction
        .query_opt(&sql, &[])
        .await
        .map(|row| row.map(|value| value.get(0)))
        .map_err(collection_error)
}

fn collection_error(error: PostgresError) -> ConnectorError {
    if error.code().is_some_and(|code| code.code() == "57014") {
        ConnectorError::Timeout
    } else {
        ConnectorError::Collection(safe_postgres_error(&error))
    }
}

fn empty_batch(plan: PostgresDiscoveryPlan, complete: bool) -> CollectionBatch {
    CollectionBatch {
        observations: Vec::new(),
        discovery: plan.report,
        collected_at: Utc::now(),
        source_epoch: None,
        temporality: MetricTemporality::Cumulative,
        complete,
    }
}

fn nonnegative(value: i64, field: &'static str) -> Result<u64, ConnectorError> {
    u64::try_from(value).map_err(|_| {
        ConnectorError::Collection(format!("database returned a negative {field} counter"))
    })
}

fn truncate_utf8(mut value: String, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value;
    }
    let mut boundary = max_bytes;
    while !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    value.truncate(boundary);
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_text_truncation_preserves_utf8() {
        assert_eq!(truncate_utf8("abcหมี".into(), 6), "abcห");
    }
}
