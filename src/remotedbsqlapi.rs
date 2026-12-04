use async_trait::async_trait;
use qxsql::{QxSqlApi, RecDeleteParam, RecId, RecSqlCommand, RecUpdateParam, TransactionBatchParam};
use qxsql::sql::{ExecResult, QueryResult, RecInsertParam};
use qxsql::sql::Record;
use shvclient::ClientCommandSender;
use shvproto::{RpcValue, make_list, to_rpcvalue, from_rpcvalue};
use crate::runchange::EffectiveMasterDbSqlApi;
use crate::state::remote_event_sql_path;
use crate::{call_rpc_error_to_anyhow, state::EventId};

pub struct RemoteEventSqlApi {
    event_id: EventId,
    rpc_client: ClientCommandSender,
}

impl RemoteEventSqlApi {
    pub fn new(event_id: EventId, rpc_client: ClientCommandSender) -> Self {
        Self {
            event_id,
            rpc_client,
        }
    }
}

#[async_trait]
impl QxSqlApi for RemoteEventSqlApi {
    async fn query(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> {
        let params = to_rpcvalue(&params)?;
        let rpc_value = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "query", Some(make_list![query, params].into()), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        let res: QueryResult = from_rpcvalue(&rpc_value)?;
        Ok(res)
    }

    async fn exec(&self, query: &str, params: Option<&Record>) -> anyhow::Result<ExecResult> {
        let params = to_rpcvalue(&params)?;
        let rpc_value = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "exec", Some(make_list![query, params].into()), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        let res: ExecResult = from_rpcvalue(&rpc_value)?;
        Ok(res)
    }

    // Record operations are forwarded as RPC calls, so the remote side emits the recchng signals.
    async fn create_record(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<RecId> {
        let param = RecInsertParam {
            table: table.to_string(),
            record: record.clone(),
            issuer,
        };
        let id: RpcValue = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "create", Some(to_rpcvalue(&param)?), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        Ok(from_rpcvalue(&id)?)
    }

    async fn update_record(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
        let param = RecUpdateParam {
            table: table.to_string(),
            id,
            record: record.clone(),
            issuer,
        };
        let updated: bool = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "update", Some(to_rpcvalue(&param)?), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        Ok(updated)
    }

    async fn delete_record(&self, table: &str, id: RecId, issuer: Option<String>) -> anyhow::Result<bool> {
        let param = RecDeleteParam {
            table: table.to_string(),
            id,
            issuer,
        };
        let deleted: bool = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "delete", Some(to_rpcvalue(&param)?), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        Ok(deleted)
    }

    async fn transaction_batch(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        let param = TransactionBatchParam {
            commands: commands.to_vec(),
            issuer,
        };
        let ids: RpcValue = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "transactionBatch", Some(to_rpcvalue(&param)?), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        Ok(from_rpcvalue(&ids)?)
    }
}

#[async_trait]
impl EffectiveMasterDbSqlApi for RemoteEventSqlApi {
    async fn create_record(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<RecId> {
        QxSqlApi::create_record(self, table, record, issuer).await
    }

    async fn update_record(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
        QxSqlApi::update_record(self, table, id, record, issuer).await
    }

    async fn delete_record(&self, table: &str, id: RecId, issuer: Option<String>) -> anyhow::Result<bool> {
        QxSqlApi::delete_record(self, table, id, issuer).await
    }

    async fn transaction_batch(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        QxSqlApi::transaction_batch(self, commands, issuer).await
    }
}
