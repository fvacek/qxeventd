use std::sync::Arc;

use async_sqlite::{Pool, rusqlite::Connection};
use async_trait::async_trait;
use qxsql::sql::{ExecResult, QueryResult, RecChng};
use qxsql::sql::Record;
use qxsql::{QxSqlApiRecChng, RecId, RecSqlCommand};
use shvclient::ClientCommandSender;
use crate::localdbsqlapi::LocalDbSqlApi;
use crate::runchange::EffectiveMasterDbSqlApi;
use crate::state::{EventId, OpenEventCtl, SharedAppState};

pub struct LocalEventSqlApi {
    event_id: EventId,
    app_state: SharedAppState,
    rpc_client: ClientCommandSender,
}

impl LocalEventSqlApi {
    pub fn new(event_id: EventId, app_state: SharedAppState, rpc_client: ClientCommandSender) -> Self {
        Self {
            event_id,
            app_state,
            rpc_client,
        }
    }
    fn opened_event(&self) -> anyhow::Result<Arc<OpenEventCtl>> {
        self.app_state.opened_event(self.event_id)
    }
    /// See [`LocalDbSqlApi::query_read_only`].
    pub async fn query_read_only(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> {
        let event = self.opened_event()?;
        let db = event.use_db().await?;
        LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone()).query_read_only(query, params).await
    }
    /// Runs `func` in a transaction of the event DB, then emits `recchng` for the changes it returns.
    pub async fn transaction_with_recchng<T: Send + 'static>(&self, func: impl FnOnce(&Connection) -> anyhow::Result<(T, Vec<RecChng>)> + Send + 'static) -> anyhow::Result<T> {
        let (result, changes) = {
            let event = self.opened_event()?;
            let db = event.use_db().await?;
            LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone()).transaction(func).await?
        };
        for change in changes {
            // It is committed already, an error would tell the caller that nothing was changed.
            if let Err(err) = self.emit_recchng(change).await {
                log::error!("Cannot emit recchng of event {}: {err}", self.event_id);
            }
        }
        Ok(result)
    }
    // pub async fn create_record_event(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<i64> {
    //         return self.create_record_with_recchng(table, record, issuer).await;
    // }
    // pub async fn update_record_event(&self, table: &str, id: i64, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
    //     return self.update_record_with_recchng(table, id, record, issuer).await;
    // }
    // pub async fn delete_record_event(&self, table: &str, id: i64, issuer: Option<String>) -> anyhow::Result<bool> {
    //     return self.delete_record_with_recchng(table, id, issuer).await;
    // }
}

#[async_trait]
impl qxsql::QxSqlApi for LocalEventSqlApi {
    async fn query(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> {
        let event = self.opened_event()?;
        let db = event.use_db().await?;
        let qxsql = LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone());
        qxsql.query(query, params).await
    }

    async fn exec(&self, query: &str, params: Option<&Record>) -> anyhow::Result<ExecResult> {
        let event = self.opened_event()?;
        let db = event.use_db().await?;
        let qxsql = LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone());
        qxsql.exec(query, params).await
    }

    async fn transaction_batch(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        let event = self.opened_event()?;
        let db = event.use_db().await?;
        let qxsql = LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone());
        qxsql.transaction_batch(commands, issuer).await
    }
}

#[async_trait]
impl qxsql::QxSqlApiRecChng for LocalEventSqlApi {
    fn filter_recchng(&self, recchng: RecChng) -> Option<RecChng>  {
        Some(recchng)
    }

    async fn client_command_sender(&self) -> Option<ClientCommandSender>  {
            Some(self.rpc_client.clone())
    }

    fn recchng_shv_path(&self) -> String {
        format!("eventctl/{}/sql", self.event_id)
    }
}

#[async_trait]
impl EffectiveMasterDbSqlApi for LocalEventSqlApi {
    async fn create_record(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<RecId> {
        self.create_record_with_recchng(table, record, issuer).await
    }

    async fn update_record(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
        self.update_record_with_recchng(table, id, record, issuer).await
    }

    async fn delete_record(&self, table: &str, id: RecId, issuer: Option<String>) -> anyhow::Result<bool> {
        self.delete_record_with_recchng(table, id, issuer).await
    }

    async fn transaction_batch(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        self.transaction_batch_with_recchng(commands, issuer).await
    }
}
