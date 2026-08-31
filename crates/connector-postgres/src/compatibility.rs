use blackbear_connector_sdk::{EngineVersion, SupportState};
use std::collections::HashSet;

pub(crate) const MIN_PREVIEW_MAJOR: u32 = 14;
pub(crate) const MAX_PREVIEW_MAJOR: u32 = 18;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueryTimingColumn {
    TotalExecutionTime,
    LegacyTotalTime,
}

impl QueryTimingColumn {
    pub(crate) fn sql_name(self) -> &'static str {
        match self {
            Self::TotalExecutionTime => "total_exec_time",
            Self::LegacyTotalTime => "total_time",
        }
    }
}

pub(crate) fn parse_version(
    display: String,
    server_version_num: u32,
) -> Result<EngineVersion, &'static str> {
    if server_version_num >= 100_000 {
        return Ok(EngineVersion {
            display,
            major: server_version_num / 10_000,
            minor: server_version_num % 10_000,
            patch: None,
        });
    }
    if server_version_num >= 10_000 {
        return Ok(EngineVersion {
            display,
            major: server_version_num / 10_000,
            minor: (server_version_num / 100) % 100,
            patch: Some(server_version_num % 100),
        });
    }
    Err("server_version_num is outside the recognized PostgreSQL format")
}

pub(crate) fn support_state(major: u32) -> SupportState {
    match major {
        MIN_PREVIEW_MAJOR..=MAX_PREVIEW_MAJOR => SupportState::Preview,
        0..MIN_PREVIEW_MAJOR => SupportState::Unsupported,
        _ => SupportState::Untested,
    }
}

pub(crate) fn query_timing_column(columns: &HashSet<String>) -> Option<QueryTimingColumn> {
    if columns.contains("total_exec_time") {
        Some(QueryTimingColumn::TotalExecutionTime)
    } else if columns.contains("total_time") {
        Some(QueryTimingColumn::LegacyTotalTime)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_current_and_legacy_postgres_version_numbers() {
        assert_eq!(
            parse_version("18.6".into(), 180_006).expect("current version should parse"),
            EngineVersion {
                display: "18.6".into(),
                major: 18,
                minor: 6,
                patch: None,
            }
        );
        assert_eq!(
            parse_version("9.6.24".into(), 90_624).expect("legacy version should parse"),
            EngineVersion {
                display: "9.6.24".into(),
                major: 9,
                minor: 6,
                patch: Some(24),
            }
        );
    }

    #[test]
    fn future_versions_are_untested_and_eol_versions_are_unsupported() {
        assert_eq!(support_state(18), SupportState::Preview);
        assert_eq!(support_state(13), SupportState::Unsupported);
        assert_eq!(support_state(19), SupportState::Untested);
    }

    #[test]
    fn selects_query_timing_by_source_shape() {
        let modern = HashSet::from(["total_exec_time".to_owned()]);
        let legacy = HashSet::from(["total_time".to_owned()]);
        assert_eq!(
            query_timing_column(&modern),
            Some(QueryTimingColumn::TotalExecutionTime)
        );
        assert_eq!(
            query_timing_column(&legacy),
            Some(QueryTimingColumn::LegacyTotalTime)
        );
        assert_eq!(query_timing_column(&HashSet::new()), None);
    }
}
