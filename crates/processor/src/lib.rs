use blackbear_connector_sdk::RawQueryObservation;
use blackbear_core_domain::{MetricTemporality, QueryObservation};
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProcessError {
    #[error("cumulative query observation is missing its source epoch")]
    MissingSourceEpoch,
    #[error("query observation is missing its native query identity")]
    MissingNativeQueryIdentity,
    #[error("query observation contains invalid total duration evidence")]
    InvalidTotalDuration,
}

pub fn process_query(
    raw: RawQueryObservation,
    temporality: MetricTemporality,
    source_epoch: Option<&str>,
    collection_id: &str,
) -> Result<QueryObservation, ProcessError> {
    if raw.series.native_query_id.is_empty() {
        return Err(ProcessError::MissingNativeQueryIdentity);
    }
    if temporality == MetricTemporality::Cumulative && source_epoch.is_none() {
        return Err(ProcessError::MissingSourceEpoch);
    }
    if !raw.total_duration_ms.is_finite() || raw.total_duration_ms < 0.0 {
        return Err(ProcessError::InvalidTotalDuration);
    }
    let normalized_sql = normalize_sql(&raw.sql);
    // Native series identity is stable when query-text policy or visibility changes. SQL remains
    // a redacted display/search attribute and must not split one engine series into two metrics.
    let fingerprint_material = format!(
        "{}:{}:{}:{}:{}",
        raw.series.source,
        raw.series.native_database_id.as_deref().unwrap_or(""),
        raw.series.native_user_id.as_deref().unwrap_or(""),
        raw.series.native_query_id,
        raw.series.native_statement_id.as_deref().unwrap_or("")
    );
    let fingerprint = hex::encode(Sha256::digest(fingerprint_material.as_bytes()));

    Ok(QueryObservation {
        observation_id: raw.observation_id,
        collection_id: Some(collection_id.into()),
        observed_at: raw.observed_at,
        window_start: raw.window_start,
        scope: raw.scope,
        series: raw.series,
        source_epoch: source_epoch.map(str::to_owned),
        temporality,
        fingerprint,
        normalized_sql,
        calls: raw.calls,
        total_duration_ms: raw.total_duration_ms,
        rows: raw.rows,
    })
}

#[must_use]
pub fn normalize_sql(sql: &str) -> String {
    let mut normalized = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut previous_was_space = true;

    while let Some(character) = chars.next() {
        if character.is_whitespace() {
            if !previous_was_space {
                normalized.push(' ');
                previous_was_space = true;
            }
            continue;
        }

        if character == '\'' {
            normalized.push('?');
            previous_was_space = false;
            while let Some(quoted) = chars.next() {
                if quoted == '\'' {
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                    } else {
                        break;
                    }
                }
            }
            continue;
        }

        let starts_number = character.is_ascii_digit()
            && normalized
                .chars()
                .last()
                .is_none_or(|previous| !previous.is_ascii_alphanumeric() && previous != '_');

        if starts_number {
            normalized.push('?');
            while chars
                .peek()
                .is_some_and(|next| next.is_ascii_digit() || matches!(next, '.' | '_'))
            {
                chars.next();
            }
            previous_was_space = false;
            continue;
        }

        normalized.extend(character.to_lowercase());
        previous_was_space = false;
    }

    normalized
        .trim()
        .trim_end_matches(';')
        .trim_end()
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use blackbear_core_domain::{DatabaseEngine, DatabaseScope, QuerySeriesIdentity};
    use chrono::Utc;

    #[test]
    fn normalization_redacts_literals_and_collapses_whitespace() {
        let normalized =
            normalize_sql(" SELECT  *\nFROM users WHERE id = 42 AND email = 'a@b.test'; ");

        assert_eq!(normalized, "select * from users where id = ? and email = ?");
    }

    #[test]
    fn normalization_preserves_digits_inside_identifiers() {
        assert_eq!(
            normalize_sql("SELECT col2 FROM table1"),
            "select col2 from table1"
        );
    }

    #[test]
    fn equivalent_queries_have_the_same_fingerprint() {
        let first = normalize_sql("SELECT * FROM users WHERE id = 1");
        let second = normalize_sql(" select * from users where id = 200 ");

        assert_eq!(
            Sha256::digest(first.as_bytes()).to_vec(),
            Sha256::digest(second.as_bytes()).to_vec()
        );
    }

    #[test]
    fn native_fingerprint_survives_query_text_policy_changes() {
        let raw = |sql: &str| RawQueryObservation {
            observation_id: format!("observation-{sql}"),
            observed_at: Utc::now(),
            window_start: None,
            scope: DatabaseScope {
                project_id: "project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "resource-1".into(),
                database_name: "app".into(),
            },
            series: QuerySeriesIdentity {
                source: "postgresql.pg_stat_statements".into(),
                native_query_id: "42".into(),
                native_statement_id: None,
                native_user_id: Some("10".into()),
                native_database_id: Some("20".into()),
            },
            sql: sql.into(),
            calls: 1,
            total_duration_ms: 1.0,
            rows: 1,
        };
        let omitted = process_query(raw(""), MetricTemporality::Cumulative, Some("epoch"), "a")
            .expect("omitted query should process");
        let collected = process_query(
            raw("SELECT * FROM users WHERE id = 42"),
            MetricTemporality::Cumulative,
            Some("epoch"),
            "b",
        )
        .expect("visible query should process");
        assert_eq!(omitted.fingerprint, collected.fingerprint);
        assert!(omitted.normalized_sql.is_empty());
        assert!(!collected.normalized_sql.is_empty());
    }

    #[test]
    fn invalid_duration_evidence_is_rejected_before_persistence() {
        let fixture = RawQueryObservation {
            observation_id: "invalid-duration".into(),
            observed_at: Utc::now(),
            window_start: None,
            scope: DatabaseScope {
                project_id: "project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "resource-1".into(),
                database_name: "app".into(),
            },
            series: QuerySeriesIdentity {
                source: "fixture".into(),
                native_query_id: "42".into(),
                native_statement_id: None,
                native_user_id: None,
                native_database_id: None,
            },
            sql: String::new(),
            calls: 1,
            total_duration_ms: 1.0,
            rows: 1,
        };

        for invalid in [f64::NAN, f64::INFINITY, -1.0] {
            let mut observation = fixture.clone();
            observation.total_duration_ms = invalid;
            assert!(matches!(
                process_query(observation, MetricTemporality::Delta, None, "collection"),
                Err(ProcessError::InvalidTotalDuration)
            ));
        }
    }
}
