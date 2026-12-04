use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use qxsql::{RecId, RecOp, RecSqlCommand, Record, TransactionBatchParam};
use serde::{Deserialize, Serialize};
use shvproto::RpcValue;

use crate::rpctype::{RecordChange, RpcTypeStr};
use crate::rpcvalueext::RpcValueExt;

/// Change of a run, param of `updateRun`.
///
/// `Insert` generates the ID when it is missing, `Update` and `Delete` require it.
/// `Insert` and `Update` set only the fields present, a nullable one is cleared by null.
#[derive(Debug, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub struct RunChange {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunsRecordChange>,
    pub op: RecOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

/// Columns of `runs` which can be set, the times are in msec, start and finish since the stage start.
/// `timems` is not computed from them, the caller has to set it too.
#[allow(dead_code)] // only the generated change struct is used
#[derive(RecordChange)]
#[record_change(derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize))]
#[record_change(rpc_type_str)]
pub struct RunsRecord {
    pub competitorid: Option<i64>,
    pub stageid: i64,
    pub siid: Option<i64>,
    pub starttimems: Option<i64>,
    pub finishtimems: Option<i64>,
    pub timems: Option<i64>,
    pub isrunning: bool,
    pub disqualifiedbyorganizer: bool,
    pub mispunch: bool,
    pub badcheck: bool,
    pub notstart: bool,
    pub notfinish: bool,
    pub overtime: bool,
    pub notcompeting: bool,
    pub cardlent: bool,
    pub cardreturned: bool,
}

/// Change of a competitor, param of `updateCompetitor`, it shows in all the stages.
///
/// `Insert` generates the ID when it is missing, `Update` and `Delete` require it.
/// `Insert` and `Update` set only the fields present, a nullable one is cleared by null.
#[derive(Debug, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub struct CompetitorChange {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub competitor_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub competitor: Option<CompetitorsRecordChange>,
    pub op: RecOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

/// Columns of `competitors` which can be set.
#[allow(dead_code)] // only the generated change struct is used
#[derive(RecordChange)]
#[record_change(derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize))]
#[record_change(rpc_type_str)]
pub struct CompetitorsRecord {
    pub classid: Option<i64>,
    pub firstname: Option<String>,
    pub lastname: Option<String>,
    pub registration: Option<String>,
}

/// Access to the master event DB, local or remote, the side holding the DB emits `recchng` with the issuer.
#[async_trait]
pub trait EffectiveMasterDbSqlApi: Send + Sync {
    async fn create_record(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<RecId>;
    async fn update_record(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool>;
    async fn delete_record(&self, table: &str, id: RecId, issuer: Option<String>) -> anyhow::Result<bool>;
    async fn transaction_batch(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>>;
}

/// Changes the run in the master event DB, see [`change_record`].
pub async fn update_run(sql_api: &dyn EffectiveMasterDbSqlApi, change: RunChange) -> anyhow::Result<RpcValue> {
    let record = change.run.map(|run| run.to_record()).unwrap_or_default();
    change_record(sql_api, "runs", change.op, change.run_id, record, change.issuer).await
}

/// Changes the competitor in the master event DB, see [`change_record`].
pub async fn update_competitor(sql_api: &dyn EffectiveMasterDbSqlApi, change: CompetitorChange) -> anyhow::Result<RpcValue> {
    let record = change.competitor.map(|competitor| competitor.to_record()).unwrap_or_default();
    change_record(sql_api, "competitors", change.op, change.competitor_id, record, change.issuer).await
}

/// Returns ID of the inserted record, true for the other operations.
async fn change_record(sql_api: &dyn EffectiveMasterDbSqlApi, table: &str, op: RecOp, id: Option<i64>, mut record: Record, issuer: Option<String>) -> anyhow::Result<RpcValue> {
    let existing_id = || id.ok_or_else(|| anyhow!("{op:?} in {table} requires the record ID"));
    let (id, found) = match op {
        RecOp::Insert => {
            if record.is_empty() {
                bail!("Nothing to insert");
            }
            if let Some(id) = id {
                record.insert("id".to_string(), id.into());
            }
            return Ok(sql_api.create_record(table, &record, issuer).await?.to_rpcvalue());
        }
        RecOp::Update => {
            let id = existing_id()?;
            if record.is_empty() {
                bail!("Nothing to update");
            }
            (id, sql_api.update_record(table, id.into(), &record, issuer).await?)
        }
        RecOp::Delete => {
            let id = existing_id()?;
            (id, sql_api.delete_record(table, id.into(), issuer).await?)
        }
    };
    if !found {
        bail!("Record {id} does not exist in {table}");
    }
    Ok(true.into())
}

/// Executes the commands in the master event DB in a single transaction, returns the record ID for each of them.
/// Only what [`update_run`] and [`update_competitor`] can change is allowed.
pub async fn update_batch(sql_api: &dyn EffectiveMasterDbSqlApi, param: TransactionBatchParam) -> anyhow::Result<Vec<RecId>> {
    for (ix, command) in param.commands.iter().enumerate() {
        check_batch_command(command).with_context(|| format!("Batch command {ix}"))?;
    }
    sql_api.transaction_batch(&param.commands, param.issuer).await
}

fn check_batch_command(command: &RecSqlCommand) -> anyhow::Result<()> {
    let table = command.table();
    match command {
        RecSqlCommand::Create { record, .. } => {
            let mut record = record.clone();
            if record.remove("id").is_some_and(|id| id.to_int().is_none()) {
                bail!("ID of {table} record must be an integer");
            }
            check_columns(table, &record)
        }
        RecSqlCommand::Update { id, record, expected, .. } => {
            check_int_id(table, id)?;
            check_columns(table, record)?;
            expected.as_ref().map_or(Ok(()), |expected| check_columns(table, expected))
        }
        RecSqlCommand::Delete { id, .. } => {
            check_int_id(table, id)?;
            check_columns(table, &Record::new())
        }
    }
}

fn check_int_id(table: &str, id: &RecId) -> anyhow::Result<()> {
    id.as_int().map(|_| ()).ok_or_else(|| anyhow!("ID of {table} record must be an integer"))
}

/// The table and column names get to the SQL text, so they must be the known ones.
fn check_columns(table: &str, record: &Record) -> anyhow::Result<()> {
    let value = shvproto::to_rpcvalue(record)?;
    let known = match table {
        "runs" => shvproto::from_rpcvalue::<RunsRecordChange>(&value)?.to_record(),
        "competitors" => shvproto::from_rpcvalue::<CompetitorsRecordChange>(&value)?.to_record(),
        _ => bail!("Table {table} cannot be changed"),
    };
    match record.keys().find(|key| !known.contains_key(*key)) {
        Some(key) => bail!("Column {key} of {table} cannot be changed"),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qxsql::{DbValue, sql::record_from_slice};

    fn parse<T: serde::de::DeserializeOwned>(cpon: &str) -> Result<T, String> {
        shvproto::from_rpcvalue(&RpcValue::from_cpon(cpon).unwrap()).map_err(|err| err.to_string())
    }

    #[test]
    fn null_clears_and_missing_keeps() {
        let change: RunChange = parse(r#"{"run_id":1,"run":{"siid":null,"timems":5,"isrunning":false,"mispunch":false},"op":"Update"}"#).unwrap();
        assert_eq!(change.run.as_ref().unwrap().to_record(), record_from_slice(&[("siid", DbValue::Null), ("timems", 5.into()), ("isrunning", false.into()), ("mispunch", false.into())]));
        let value = shvproto::to_rpcvalue(&change).unwrap();
        assert_eq!(shvproto::from_rpcvalue::<RunChange>(&value).unwrap(), change);

        let change: CompetitorChange = parse(r#"{"competitor_id":1,"competitor":{"lastname":"Novak","registration":null},"op":"Update"}"#).unwrap();
        assert_eq!(change.competitor.as_ref().unwrap().to_record(), record_from_slice(&[("lastname", "Novak".into()), ("registration", DbValue::Null)]));
        let value = shvproto::to_rpcvalue(&change).unwrap();
        assert_eq!(shvproto::from_rpcvalue::<CompetitorChange>(&value).unwrap(), change);

        assert!(parse::<RunChange>(r#"{"run_id":1,"run":{},"op":"Update"}"#).unwrap().run.unwrap().to_record().is_empty());
    }

    #[test]
    fn ignores_unknown_fields() {
        let change: RunChange = parse(r#"{"run_id":1,"run":{"siid":2,"relayid":2},"op":"Update","foo":1}"#).unwrap();
        assert_eq!(change.run.unwrap().to_record(), record_from_slice(&[("siid", 2.into())]));
        assert!(parse::<CompetitorChange>(r#"{"competitor_id":1,"competitor":{"importid":2},"op":"Update"}"#).unwrap().competitor.unwrap().to_record().is_empty());
    }

    #[test]
    fn only_op_is_required() {
        assert_eq!(parse::<RunChange>(r#"{"run_id":1,"op":"Delete"}"#).unwrap(), RunChange { run_id: Some(1), run: None, op: RecOp::Delete, issuer: None });
        assert!(parse::<CompetitorChange>(r#"{"competitor":{"lastname":"Novak"},"op":"Insert"}"#).unwrap().competitor_id.is_none());
        assert!(parse::<RunChange>(r#"{"run_id":1,"run":{"siid":2}}"#).is_err());
        assert!(parse::<CompetitorChange>(r#"{"competitor_id":1,"op":"Read"}"#).is_err());
    }

    #[test]
    fn batch_is_limited_to_known_columns() {
        let check = |cpon: &str| check_batch_command(&parse::<RecSqlCommand>(cpon).unwrap()).map_err(|err| err.to_string());
        for allowed in [
            r#"{"Update":{"table":"runs","id":1,"record":{"starttimems":null},"expected":{"starttimems":5,"siid":null}}}"#,
            r#"{"Create":{"table":"competitors","record":{"id":5,"lastname":"Novak"}}}"#,
            r#"{"Delete":{"table":"runs","id":1}}"#,
        ] {
            check(allowed).unwrap();
        }
        for (denied, error) in [
            (r#"{"Update":{"table":"config","id":"event.name","record":{"cvalue":"x"}}}"#, "must be an integer"),
            (r#"{"Update":{"table":"classes","id":1,"record":{"name":"x"}}}"#, "Table classes cannot be changed"),
            (r#"{"Delete":{"table":"classes","id":1}}"#, "Table classes cannot be changed"),
            (r#"{"Delete":{"table":"runs WHERE 1=1; --","id":1}}"#, "cannot be changed"),
            (r#"{"Update":{"table":"runs","id":1,"record":{"relayid":1}}}"#, "Column relayid of runs cannot be changed"),
            (r#"{"Update":{"table":"runs","id":1,"record":{"siid = 1 --":1}}}"#, "cannot be changed"),
            (r#"{"Update":{"table":"runs","id":1,"record":{"siid":1},"expected":{"1=1 OR siid":1}}}"#, "cannot be changed"),
            (r#"{"Create":{"table":"runs","record":{"id":"x"}}}"#, "must be an integer"),
        ] {
            let err = check(denied).unwrap_err();
            assert!(err.contains(error), "{denied}: {err}");
        }
        check(r#"{"Update":{"table":"runs","id":1,"record":{"siid":"x"}}}"#).expect_err("wrong type");
    }

    #[test]
    fn rpc_type() {
        assert_eq!(RunChange::RPC_TYPE_STR, concat!(
            "{i|n:run_id,{i|n:competitorid,i|n:stageid,i|n:siid,i|n:starttimems,i|n:finishtimems,i|n:timems,",
            "b|n:isrunning,b|n:disqualifiedbyorganizer,b|n:mispunch,b|n:badcheck,b|n:notstart,b|n:notfinish,b|n:overtime,b|n:notcompeting,b|n:cardlent,b|n:cardreturned}|n:run,s[Insert,Update,Delete]:op,s|n:issuer}",
        ));
        assert_eq!(CompetitorChange::RPC_TYPE_STR, "{i|n:competitor_id,{i|n:classid,s|n:firstname,s|n:lastname,s|n:registration}|n:competitor,s[Insert,Update,Delete]:op,s|n:issuer}");
    }
}
