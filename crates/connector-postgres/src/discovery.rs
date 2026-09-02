use crate::{compatibility, safe_postgres_error};
use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CapabilityStatus, ConnectorError, DISCOVERY_SCHEMA_VERSION,
    DiscoveryReport, EngineIdentity, SupportState,
};
use blackbear_core_domain::{DatabaseEngine, DatabaseScope};
use chrono::Utc;
use std::collections::HashSet;
use tokio_postgres::{Client, error::SqlState};

#[derive(Clone, Debug)]
pub(crate) struct StatementStatsPlan {
    pub(crate) relation: String,
    pub(crate) info_relation: Option<String>,
    pub(crate) timing: compatibility::QueryTimingColumn,
}

#[derive(Clone, Debug)]
pub(crate) struct PostgresDiscoveryPlan {
    pub(crate) report: DiscoveryReport,
    pub(crate) statement_stats: Option<StatementStatsPlan>,
}

pub(crate) async fn discover(
    client: &mut Client,
    scope: &DatabaseScope,
) -> Result<PostgresDiscoveryPlan, ConnectorError> {
    let transaction = client
        .transaction()
        .await
        .map_err(|error| discovery_error(&error))?;
    transaction
        .batch_execute("SET TRANSACTION READ ONLY; SET LOCAL statement_timeout = '1000ms'; SET LOCAL lock_timeout = '250ms'; SET LOCAL idle_in_transaction_session_timeout = '1000ms'; SET LOCAL search_path = pg_catalog")
        .await
        .map_err(|error| discovery_error(&error))?;

    let identity_row = transaction
        .query_one(
            "SELECT current_setting('server_version'), current_setting('server_version_num'), current_database()",
            &[],
        )
        .await
        .map_err(|error| discovery_error(&error))?;
    let version_display: String = identity_row.get(0);
    let version_number: String = identity_row.get(1);
    let database_name: String = identity_row.get(2);
    if database_name != scope.database_name {
        return Err(ConnectorError::Discovery(
            "connected database does not match the configured database scope".into(),
        ));
    }
    let version_number = version_number.parse::<u32>().map_err(|_| {
        ConnectorError::Discovery("server_version_num was not a valid unsigned integer".into())
    })?;
    let version = compatibility::parse_version(version_display, version_number)
        .map_err(|message| ConnectorError::Discovery(message.into()))?;

    let extension = transaction
        .query_opt(
            "SELECT e.extversion, n.nspname FROM pg_catalog.pg_extension AS e JOIN pg_catalog.pg_namespace AS n ON n.oid = e.extnamespace WHERE e.extname = 'pg_stat_statements'",
            &[],
        )
        .await
        .map_err(|error| discovery_error(&error))?;

    let mut statement_stats = None;
    let mut extension_version = None;
    if let Some(row) = extension {
        let version: String = row.get(0);
        let schema: String = row.get(1);
        let relation = qualified_relation(&schema, "pg_stat_statements");
        let info_relation = qualified_relation(&schema, "pg_stat_statements_info");
        let columns = transaction
            .query(
                "SELECT a.attname FROM pg_catalog.pg_attribute AS a WHERE a.attrelid = pg_catalog.to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped",
                &[&relation],
            )
            .await
            .map_err(|error| discovery_error(&error))?
            .into_iter()
            .map(|column| column.get::<_, String>(0))
            .collect::<HashSet<_>>();
        let has_required_columns = [
            "userid", "dbid", "queryid", "toplevel", "query", "calls", "rows",
        ]
        .iter()
        .all(|column| columns.contains(*column));
        if has_required_columns {
            if let Some(timing) = compatibility::query_timing_column(&columns) {
                let info_exists: bool = transaction
                    .query_one(
                        "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
                        &[&info_relation],
                    )
                    .await
                    .map_err(|error| discovery_error(&error))?
                    .get(0);
                statement_stats = Some(StatementStatsPlan {
                    relation,
                    info_relation: info_exists.then_some(info_relation),
                    timing,
                });
            }
        }
        extension_version = Some(version);
    }

    let visibility_row = transaction
        .query_one(
            "SELECT r.rolsuper, r.rolcreatedb, r.rolcreaterole, r.rolreplication, r.rolbypassrls, r.rolconnlimit, pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE'), EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m JOIN pg_catalog.pg_roles granted ON granted.oid = m.roleid WHERE m.member = r.oid AND (granted.rolname <> 'pg_read_all_stats' OR m.admin_option)) FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user",
            &[],
        )
        .await
        .map_err(|error| discovery_error(&error))?;
    let is_superuser: bool = visibility_row.get(0);
    let has_excessive_role_attribute = is_superuser
        || visibility_row.get::<_, bool>(1)
        || visibility_row.get::<_, bool>(2)
        || visibility_row.get::<_, bool>(3)
        || visibility_row.get::<_, bool>(4)
        || visibility_row.get::<_, bool>(7);
    let connection_limit: i32 = visibility_row.get(5);
    let can_read_all_stats = is_superuser || visibility_row.get::<_, bool>(6);
    let least_privilege = if has_excessive_role_attribute {
        status(
            CapabilityId::least_privilege(),
            CapabilityState::Restricted,
            Some("collector_role_has_excessive_privileges"),
            Some("postgres.pg_roles"),
        )
    } else if connection_limit <= 0 {
        status(
            CapabilityId::least_privilege(),
            CapabilityState::Restricted,
            Some("collector_role_connection_limit_unbounded"),
            Some("postgres.pg_roles"),
        )
    } else if connection_limit > 2 {
        status(
            CapabilityId::least_privilege(),
            CapabilityState::Restricted,
            Some("collector_role_connection_limit_excessive"),
            Some("postgres.pg_roles"),
        )
    } else {
        status(
            CapabilityId::least_privilege(),
            CapabilityState::Available,
            None,
            Some("postgres.pg_roles"),
        )
    };

    let sources_row = transaction
        .query_one(
            "SELECT pg_catalog.to_regclass('pg_catalog.pg_stat_activity') IS NOT NULL, EXISTS (SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = pg_catalog.to_regclass('pg_catalog.pg_stat_activity') AND attname = 'wait_event' AND NOT attisdropped), pg_catalog.to_regprocedure('pg_catalog.pg_blocking_pids(integer)') IS NOT NULL, pg_catalog.to_regclass('pg_catalog.pg_stat_io') IS NOT NULL",
            &[],
        )
        .await
        .map_err(|error| discovery_error(&error))?;
    let has_activity: bool = sources_row.get(0);
    let has_waits: bool = sources_row.get(1);
    let has_blocking: bool = sources_row.get(2);
    let has_io: bool = sources_row.get(3);

    let support = compatibility::support_state(version.major);
    let discovered_query_analytics = if least_privilege.state != CapabilityState::Available {
        status(
            CapabilityId::query_analytics(),
            CapabilityState::Restricted,
            least_privilege.reason_code.as_deref(),
            Some("postgres.pg_roles"),
        )
    } else {
        match (&extension_version, &statement_stats) {
            (None, _) => status(
                CapabilityId::query_analytics(),
                CapabilityState::Unavailable,
                Some("extension_not_installed"),
                Some("postgres.pg_stat_statements"),
            ),
            (Some(_), None) => status(
                CapabilityId::query_analytics(),
                CapabilityState::Unsupported,
                Some("unsupported_source_shape"),
                Some("postgres.pg_stat_statements"),
            ),
            (Some(_), Some(plan)) => {
                let probe = format!("SELECT 1 FROM {} LIMIT 1", plan.relation);
                transaction
                    .batch_execute("SAVEPOINT source_probe")
                    .await
                    .map_err(|error| discovery_error(&error))?;
                let probe_result = transaction.query(&probe, &[]).await;
                if probe_result.is_err() {
                    transaction
                        .batch_execute("ROLLBACK TO SAVEPOINT source_probe")
                        .await
                        .map_err(|error| discovery_error(&error))?;
                }
                transaction
                    .batch_execute("RELEASE SAVEPOINT source_probe")
                    .await
                    .map_err(|error| discovery_error(&error))?;
                match probe_result {
                    Ok(_) => status(
                        CapabilityId::query_analytics(),
                        CapabilityState::Available,
                        None,
                        Some("postgres.pg_stat_statements"),
                    ),
                    Err(error) if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
                        status(
                            CapabilityId::query_analytics(),
                            CapabilityState::Restricted,
                            Some("insufficient_privilege"),
                            Some("postgres.pg_stat_statements"),
                        )
                    }
                    Err(error) if error.code().is_some_and(|code| code.code() == "55000") => {
                        status(
                            CapabilityId::query_analytics(),
                            CapabilityState::Unavailable,
                            Some("extension_not_preloaded"),
                            Some("postgres.pg_stat_statements"),
                        )
                    }
                    Err(error)
                        if error.code() == Some(&SqlState::QUERY_CANCELED)
                            || error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) =>
                    {
                        return Err(ConnectorError::Timeout);
                    }
                    Err(_) => status(
                        CapabilityId::query_analytics(),
                        CapabilityState::Unknown,
                        Some("probe_failed"),
                        Some("postgres.pg_stat_statements"),
                    ),
                }
            }
        }
    };
    transaction
        .commit()
        .await
        .map_err(|error| discovery_error(&error))?;
    let mut query_analytics = match &support {
        SupportState::Unsupported => status(
            CapabilityId::query_analytics(),
            CapabilityState::Unsupported,
            Some("unsupported_version"),
            Some("postgres.pg_stat_statements"),
        ),
        SupportState::Untested => status(
            CapabilityId::query_analytics(),
            CapabilityState::Unknown,
            Some("untested_version"),
            Some("postgres.pg_stat_statements"),
        ),
        SupportState::Supported | SupportState::Preview => discovered_query_analytics,
    };
    if query_analytics.state == CapabilityState::Available && !can_read_all_stats {
        query_analytics = status(
            CapabilityId::query_analytics(),
            CapabilityState::Restricted,
            Some("partial_workload_visibility"),
            Some("postgres.pg_stat_statements"),
        );
    }
    let query_text = if query_analytics.state != CapabilityState::Available {
        status(
            CapabilityId::query_text(),
            query_analytics.state.clone(),
            query_analytics.reason_code.as_deref(),
            Some("postgres.pg_stat_statements.query"),
        )
    } else if can_read_all_stats {
        status(
            CapabilityId::query_text(),
            CapabilityState::Available,
            None,
            Some("postgres.pg_stat_statements.query"),
        )
    } else {
        status(
            CapabilityId::query_text(),
            CapabilityState::Restricted,
            Some("other_users_query_text_hidden"),
            Some("postgres.pg_stat_statements.query"),
        )
    };

    let report = DiscoveryReport {
        schema_version: DISCOVERY_SCHEMA_VERSION,
        discovered_at: Utc::now(),
        scope: scope.clone(),
        identity: EngineIdentity {
            engine: DatabaseEngine::PostgreSql,
            version: version.clone(),
            variant: Some("postgresql".into()),
            edition: None,
        },
        support,
        capabilities: vec![
            status(
                CapabilityId::inventory(),
                CapabilityState::Available,
                None,
                Some("postgres.catalog"),
            ),
            least_privilege,
            query_analytics,
            query_text,
            source_status(
                CapabilityId::current_activity(),
                has_activity,
                false,
                "postgres.pg_stat_activity",
            ),
            source_status(
                CapabilityId::waits(),
                has_waits,
                false,
                "postgres.pg_stat_activity.wait_event",
            ),
            source_status(
                CapabilityId::blocking(),
                has_blocking,
                false,
                "postgres.pg_blocking_pids",
            ),
            source_status(
                CapabilityId::io_statistics(),
                has_io,
                false,
                "postgres.pg_stat_io",
            ),
        ],
    };
    Ok(PostgresDiscoveryPlan {
        report,
        statement_stats,
    })
}

fn status(
    capability: CapabilityId,
    state: CapabilityState,
    reason_code: Option<&str>,
    evidence_source: Option<&str>,
) -> CapabilityStatus {
    CapabilityStatus {
        capability,
        state,
        reason_code: reason_code.map(str::to_owned),
        evidence_source: evidence_source.map(str::to_owned),
    }
}

fn source_status(
    capability: CapabilityId,
    exists: bool,
    implemented: bool,
    source: &str,
) -> CapabilityStatus {
    if exists && implemented {
        status(capability, CapabilityState::Available, None, Some(source))
    } else if exists {
        status(
            capability,
            CapabilityState::Unavailable,
            Some("collector_not_implemented"),
            Some(source),
        )
    } else {
        status(
            capability,
            CapabilityState::Unsupported,
            Some("source_not_available"),
            Some(source),
        )
    }
}

fn qualified_relation(schema: &str, relation: &str) -> String {
    format!(
        "{}.{}",
        quote_identifier(schema),
        quote_identifier(relation)
    )
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn discovery_error(error: &tokio_postgres::Error) -> ConnectorError {
    if error.code() == Some(&SqlState::QUERY_CANCELED)
        || error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE)
    {
        ConnectorError::Timeout
    } else {
        ConnectorError::Discovery(safe_postgres_error(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_catalog_identifiers_instead_of_trusting_search_path() {
        assert_eq!(
            qualified_relation("odd\"schema", "pg_stat_statements"),
            "\"odd\"\"schema\".\"pg_stat_statements\""
        );
    }
}
