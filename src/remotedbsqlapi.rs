use async_trait::async_trait;
use qxsql::{RecDeleteParam, RecId, RecUpdateParam};
use qxsql::sql::{ExecResult, QueryResult, RecInsertParam};
use qxsql::sql::Record;
use shvclient::ClientCommandSender;
use shvproto::{RpcValue, make_list, to_rpcvalue, from_rpcvalue};
use crate::runchange::MasterDbSqlApi;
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
impl qxsql::QxSqlApi for RemoteEventSqlApi {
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
    async fn create_record(&self, table: &str, record: &Record) -> anyhow::Result<RecId> {
        let param = RecInsertParam {
            table: table.to_string(),
            record: record.clone(),
            issuer: None,
        };
        let id: RpcValue = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "create", Some(to_rpcvalue(&param)?), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        Ok(from_rpcvalue(&id)?)
    }

    async fn update_record(&self, table: &str, id: RecId, record: &Record) -> anyhow::Result<bool> {
        self.update_record_by_issuer(table, id, record, None).await
    }

    async fn delete_record(&self, table: &str, id: RecId) -> anyhow::Result<bool> {
        let param = RecDeleteParam {
            table: table.to_string(),
            id,
            issuer: None,
        };
        let deleted: bool = self.rpc_client.call_rpc_method(remote_event_sql_path(self.event_id), "delete", Some(to_rpcvalue(&param)?), None, None, None::<fn(f64)>).await
            .map_err(call_rpc_error_to_anyhow)?;
        Ok(deleted)
    }
}

#[async_trait]
impl MasterDbSqlApi for RemoteEventSqlApi {
    async fn update_record_by_issuer(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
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
}
