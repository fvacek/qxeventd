use anyhow::bail;
use async_trait::async_trait;
use qxsql::{RecId, Record};
use serde::{Deserialize, Serialize};

use crate::rpctype::{RecordChange, RpcTypeStr};

/// Change of a run, param of `updateRun`.
///
/// Only the fields present are changed, a nullable one is cleared by null.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub struct RunChange {
    pub run_id: i64,
    pub run: RunsRecordChange,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

/// Columns of `runs` which can be changed, the times are in msec, start and finish since the stage start.
/// `timems` is not computed from them, the caller has to set it too.
#[allow(dead_code)] // only the generated change struct is used
#[derive(RecordChange)]
#[record_change(derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize))]
#[record_change(rpc_type_str)]
pub struct RunsRecord {
    pub siid: Option<i64>,
    pub starttimems: Option<i64>,
    pub finishtimems: Option<i64>,
    pub timems: Option<i64>,
    pub disqualifiedbyorganizer: bool,
    pub mispunch: bool,
    pub badcheck: bool,
    pub notstart: bool,
    pub notfinish: bool,
    pub overtime: bool,
    pub notcompeting: bool,
}

/// Change of a competitor, param of `updateCompetitor`, it shows in all the stages.
///
/// Only the fields present are changed, a nullable one is cleared by null.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub struct CompetitorChange {
    pub competitor_id: i64,
    pub competitor: CompetitorsRecordChange,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

/// Columns of `competitors` which can be changed.
#[allow(dead_code)] // only the generated change struct is used
#[derive(RecordChange)]
#[record_change(derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize))]
#[record_change(rpc_type_str)]
pub struct CompetitorsRecord {
    pub firstname: Option<String>,
    pub lastname: Option<String>,
    pub registration: Option<String>,
}

/// Access to the master event DB, local or remote.
#[async_trait]
pub trait EffectiveMasterDbSqlApi: Send + Sync {
    /// Updates the record, the side holding the DB emits `recchng` with the issuer.
    async fn update_record(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool>;
}

/// Changes the run in the master event DB.
pub async fn update_run(sql_api: &dyn EffectiveMasterDbSqlApi, change: RunChange) -> anyhow::Result<()> {
    update_existing_record(sql_api, "runs", change.run_id, &change.run.to_record(), change.issuer).await
}

/// Changes the competitor in the master event DB.
pub async fn update_competitor(sql_api: &dyn EffectiveMasterDbSqlApi, change: CompetitorChange) -> anyhow::Result<()> {
    update_existing_record(sql_api, "competitors", change.competitor_id, &change.competitor.to_record(), change.issuer).await
}

async fn update_existing_record(sql_api: &dyn EffectiveMasterDbSqlApi, table: &str, id: i64, record: &Record, issuer: Option<String>) -> anyhow::Result<()> {
    if record.is_empty() {
        bail!("Nothing to update");
    }
    if !sql_api.update_record(table, id.into(), record, issuer).await? {
        bail!("Record {id} does not exist in {table}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use qxsql::{DbValue, sql::record_from_slice};
    use shvproto::RpcValue;

    fn parse<T: serde::de::DeserializeOwned>(cpon: &str) -> Result<T, String> {
        shvproto::from_rpcvalue(&RpcValue::from_cpon(cpon).unwrap()).map_err(|err| err.to_string())
    }

    #[test]
    fn null_clears_and_missing_keeps() {
        let change: RunChange = parse(r#"{"run_id":1,"run":{"siid":null,"timems":5,"mispunch":false}}"#).unwrap();
        assert_eq!(change.run.to_record(), record_from_slice(&[("siid", DbValue::Null), ("timems", 5.into()), ("mispunch", false.into())]));
        let value = shvproto::to_rpcvalue(&change).unwrap();
        assert_eq!(shvproto::from_rpcvalue::<RunChange>(&value).unwrap(), change);

        let change: CompetitorChange = parse(r#"{"competitor_id":1,"competitor":{"lastname":"Novak","registration":null}}"#).unwrap();
        assert_eq!(change.competitor.to_record(), record_from_slice(&[("lastname", "Novak".into()), ("registration", DbValue::Null)]));
        let value = shvproto::to_rpcvalue(&change).unwrap();
        assert_eq!(shvproto::from_rpcvalue::<CompetitorChange>(&value).unwrap(), change);

        assert!(parse::<RunChange>(r#"{"run_id":1,"run":{}}"#).unwrap().run.to_record().is_empty());
    }

    #[test]
    fn ignores_unknown_fields() {
        let change: RunChange = parse(r#"{"run_id":1,"run":{"siid":2,"stageid":2},"foo":1}"#).unwrap();
        assert_eq!(change.run.to_record(), record_from_slice(&[("siid", 2.into())]));
        assert!(parse::<CompetitorChange>(r#"{"competitor_id":1,"competitor":{"classid":2}}"#).unwrap().competitor.to_record().is_empty());
    }

    #[test]
    fn rejects_missing_fields() {
        assert!(parse::<RunChange>(r#"{"run":{"siid":2}}"#).is_err());
        assert!(parse::<RunChange>(r#"{"run_id":1}"#).is_err());
        assert!(parse::<CompetitorChange>(r#"{"competitor":{"lastname":"Novak"}}"#).is_err());
    }

    #[test]
    fn rpc_type() {
        assert_eq!(RunChange::RPC_TYPE_STR, concat!(
            "{i:run_id,{i|n:siid,i|n:starttimems,i|n:finishtimems,i|n:timems,",
            "b|n:disqualifiedbyorganizer,b|n:mispunch,b|n:badcheck,b|n:notstart,b|n:notfinish,b|n:overtime,b|n:notcompeting}:run,s|n:issuer}",
        ));
        assert_eq!(CompetitorChange::RPC_TYPE_STR, "{i:competitor_id,{s|n:firstname,s|n:lastname,s|n:registration}:competitor,s|n:issuer}");
    }
}
