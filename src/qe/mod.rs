pub mod eventconfignode;

use std::collections::HashMap;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime};
use qxsql::{QxSqlApi, sql::DbValue};
use rpc_type_derive::RpcTypeStr;
use serde::{Deserialize, Serialize};

const KEY_NAME: &str = "event.name";
const KEY_PLACE: &str = "event.place";
const KEY_COUNTRY: &str = "event.country";
const KEY_STAGE_COUNT: &str = "event.stageCount";
const KEY_CURRENT_STAGE: &str = "event.currentStageId";
const KEY_DATE: &str = "event.date";
const KEY_TIME: &str = "event.time";
const KEY_DIRECTOR: &str = "event.director";
const KEY_MAIN_REFEREE: &str = "event.mainReferee";

pub(crate) fn stage_start_date_time_key(stage: usize) -> String {
    format!("stage.{stage}.startDateTime")
}

/// Event config stored in the event database `config` table.
#[derive(Debug, Clone, Default, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct EventConfig {
    name: String,
    place: String,
    country: String,
    stage_count: usize,
    current_stage: usize,
    /// Local date `YYYY-MM-DD`, empty if not set.
    date: String,
    /// Local time `HH:MM:SS`, empty if not set.
    time: String,
    director: String,
    main_referee: String,
    /// Stage `n` is `stages[n - 1]`, there are `stage_count` of them.
    stages: Vec<StageConfig>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, RpcTypeStr)]
struct StageConfig {
    #[serde(with = "crate::rpctype::chrono_datetime")]
    start_date_time: DateTime<FixedOffset>,
}

impl EventConfig {
    /// Missing or invalid values are replaced by defaults.
    pub(crate) async fn load(sql_api: &(impl QxSqlApi + ?Sized)) -> anyhow::Result<Self> {
        let result = sql_api.query("SELECT id, CAST(cvalue AS TEXT) AS cvalue FROM config WHERE id IS NOT NULL", None).await?;
        let config = config_values(&result.rows);
        let string = |key: &str| config.get(key).map(|v| v.to_string()).unwrap_or_default();

        let (stage_count, current_stage) = stages_from(&config);
        let stages = (1..=stage_count)
            .map(|stage| StageConfig {
                start_date_time: config.get(stage_start_date_time_key(stage).as_str())
                    .and_then(|v| DateTime::parse_from_rfc3339(v).ok())
                    .unwrap_or_default(),
            })
            .collect();
        Ok(Self {
            name: string(KEY_NAME),
            place: string(KEY_PLACE),
            country: string(KEY_COUNTRY),
            stage_count,
            current_stage,
            date: config.get(KEY_DATE).and_then(|v| normalize_date(v)).unwrap_or_default(),
            time: config.get(KEY_TIME).and_then(|v| normalize_time(v)).unwrap_or_default(),
            director: string(KEY_DIRECTOR),
            main_referee: string(KEY_MAIN_REFEREE),
            stages,
        })
    }

    /// Loads just `(stage_count, current_stage)`, with the same defaults as [`EventConfig::load`].
    /// Entries of stages before the current one, the stage being run, cannot be changed anymore.
    pub(crate) async fn load_stages(sql_api: &(impl QxSqlApi + ?Sized)) -> anyhow::Result<(usize, usize)> {
        let query = format!("SELECT id, CAST(cvalue AS TEXT) AS cvalue FROM config WHERE id IN ('{KEY_STAGE_COUNT}', '{KEY_CURRENT_STAGE}')");
        let result = sql_api.query(&query, None).await?;
        Ok(stages_from(&config_values(&result.rows)))
    }

    /// Stage being run at `time`, the last one started at `time` or before, the first one if `time`
    /// is before all stage starts. Stages without the start time are skipped,
    /// it is the current stage if no stage has it.
    pub(crate) fn stage_at(&self, time: DateTime<FixedOffset>) -> usize {
        let starts = || self.stages.iter().enumerate()
            .filter(|(_, stage)| stage.start_date_time != DateTime::<FixedOffset>::default())
            .map(|(ix, stage)| (stage.start_date_time, ix + 1));
        starts().filter(|(start, _)| *start <= time).max()
            .or_else(|| starts().min())
            .map_or(self.current_stage, |(_, stage)| stage)
    }

    fn stage(&self, stage: usize) -> Option<&StageConfig> {
        stage.checked_sub(1).and_then(|ix| self.stages.get(ix))
    }
}

/// `config` table `(id, cvalue)` rows as a map of trimmed values.
fn config_values(rows: &[Vec<DbValue>]) -> HashMap<&str, &str> {
    rows.iter()
        .filter_map(|row| {
            let key = row.first()?.as_str()?;
            let value = row.get(1).and_then(DbValue::as_str).unwrap_or_default();
            Some((key, value.trim()))
        })
        .collect()
}

/// `(stage_count, current_stage)` from config values, both default to 1 if missing or invalid.
fn stages_from(config: &HashMap<&str, &str>) -> (usize, usize) {
    let int = |key: &str| config.get(key).and_then(|v| v.parse::<usize>().ok());
    (int(KEY_STAGE_COUNT).unwrap_or(1), int(KEY_CURRENT_STAGE).unwrap_or(1))
}

/// `YYYY-MM-DD` date, `None` if invalid.
pub(crate) fn normalize_date(date: &str) -> Option<String> {
    NaiveDate::parse_from_str(date, "%Y-%m-%d").ok().map(|d| d.format("%Y-%m-%d").to_string())
}

/// `HH:MM:SS` time from `HH:MM[:SS]`, `None` if invalid.
pub(crate) fn normalize_time(time: &str) -> Option<String> {
    NaiveTime::parse_from_str(time, "%H:%M:%S")
        .or_else(|_| NaiveTime::parse_from_str(time, "%H:%M"))
        .ok()
        .map(|t| t.format("%H:%M:%S").to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(time: &str) -> DateTime<FixedOffset> {
        DateTime::parse_from_rfc3339(time).unwrap()
    }

    #[test]
    fn stage_at_time() {
        let config = |starts: &[Option<&str>]| EventConfig {
            stage_count: starts.len(),
            current_stage: 2,
            stages: starts.iter().map(|start| StageConfig { start_date_time: start.map(time).unwrap_or_default() }).collect(),
            ..Default::default()
        };
        let config3 = config(&[Some("2026-12-01T10:00:00+01:00"), Some("2026-12-02T10:00:00+01:00"), Some("2026-12-03T10:00:00+01:00")]);
        assert_eq!(config3.stage_at(time("2026-12-01T09:00:00+01:00")), 1);
        assert_eq!(config3.stage_at(time("2026-12-01T10:00:00+01:00")), 1);
        assert_eq!(config3.stage_at(time("2026-12-02T08:00:00+00:00")), 1);
        assert_eq!(config3.stage_at(time("2026-12-02T09:00:00+00:00")), 2);
        assert_eq!(config3.stage_at(time("2026-12-10T10:00:00+01:00")), 3);
        // stages without the start time are skipped
        let config2 = config(&[None, Some("2026-12-02T10:00:00+01:00"), Some("2026-12-03T10:00:00+01:00")]);
        assert_eq!(config2.stage_at(time("2026-12-01T10:00:00+01:00")), 2);
        assert_eq!(config2.stage_at(time("2026-12-03T10:00:00+01:00")), 3);
        // the current stage without any start time
        assert_eq!(config(&[None, None, None]).stage_at(time("2026-12-03T10:00:00+01:00")), 2);
    }
}
