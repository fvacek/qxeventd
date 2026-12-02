use std::sync::Arc;

use anyhow::{anyhow, bail};
use async_sqlite::Pool;
use async_trait::async_trait;
use qxsql::sql::{ExecResult, QueryResult, RecChng, record_from_slice};
use qxsql::sql::Record;
use qxsql::{QxSqlApi, QxSqlApiRecChng};
use shvclient::ClientCommandSender;
use crate::localdbsqlapi::LocalDbSqlApi;
use crate::runchange::RunChange;
use crate::state::{EventId, OpenEventCtl, SharedAppState, State};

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
    /// The app state lock is released when this returns, it must not be held during
    /// [`OpenEventCtl::use_db`] usage, see [`OpenEventCtl`].
    async fn opened_event(&self) -> anyhow::Result<Arc<OpenEventCtl>> {
        State::opened_event(&self.app_state, self.event_id).await
    }
    /// See [`LocalDbSqlApi::query_read_only`].
    pub async fn query_read_only(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> {
        let event = self.opened_event().await?;
        let db = event.use_db().await?;
        LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone()).query_read_only(query, params).await
    }
    /// Changes the run and its competitor and emits `recchng` for each record changed.
    /// Not atomic, the competitor can stay changed when the run update fails, the call can be repeated then.
    pub async fn update_run(&self, change: &RunChange) -> anyhow::Result<()> {
        let run_id = change.run_id;
        let (run, competitor) = (change.run.to_record(), change.competitor.to_record());
        if run.is_empty() && competitor.is_empty() {
            bail!("Nothing to update");
        }
        // The competitor goes first, so that nothing is changed when the run has none.
        if !competitor.is_empty() {
            let result = self.query("SELECT competitorId FROM runs WHERE id = :id", Some(&record_from_slice(&[("id", run_id.into())]))).await?;
            let row = result.rows.first().ok_or_else(|| anyhow!("Run {run_id} does not exist"))?;
            let competitor_id = row.first().and_then(|id| id.to_int())
                .ok_or_else(|| anyhow!("Run {run_id} has no competitor"))?;
            if !self.update_record_with_recchng("competitors", competitor_id.into(), &competitor, change.issuer.clone()).await? {
                bail!("Competitor {competitor_id} does not exist");
            }
        }
        if !run.is_empty() && !self.update_record_with_recchng("runs", run_id.into(), &run, change.issuer.clone()).await? {
            bail!("Run {run_id} does not exist");
        }
        Ok(())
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
        let event = self.opened_event().await?;
        let db = event.use_db().await?;
        let qxsql = LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone());
        qxsql.query(query, params).await
    }

    async fn exec(&self, query: &str, params: Option<&Record>) -> anyhow::Result<ExecResult> {
        let event = self.opened_event().await?;
        let db = event.use_db().await?;
        let qxsql = LocalDbSqlApi::new(Pool::clone(&db), self.rpc_client.clone());
        qxsql.exec(query, params).await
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
