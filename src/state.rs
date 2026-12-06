use std::collections::HashMap;
use std::{collections::BTreeMap, sync::Arc};
use std::sync::atomic::{AtomicI64, Ordering};
use std::mem::DropGuard;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use futures::StreamExt;
use anyhow::bail;
use anyhow::anyhow;
use chrono::DateTime;
use chrono::Local;
use log::*;
use qxsql::{QxSqlApiRecChng, RecChng, RecId, RecOp};
use qxsql::{DbValue, Record, ToRecord};
use qxsql::{sql::{QxSqlApi, record_from_slice}};
use serde::{Deserialize, Serialize};
use shvclient::ClientCommandSender;

use shvproto::{RpcValue};
use shvproto::make_map;
use shvrpc::rpc::ShvRI;
use shvrpc::{RpcMessage, RpcMessageMetaTags};
use smol::{lock::RwLock, channel};

use crate::eventctlnode::{METH_EVENT_DB_MODE, METH_EVENT_RECORD, METH_EVENT_IS_OPEN, replay_queued_late_entries};
use crate::localdbsqlapi::LocalDbSqlApi;
use crate::eventdb::{import_event_db_file, migrate_event_db};
use crate::eventsqlapi::LocalEventSqlApi;
use crate::generate_api_token;
use crate::global_config;
use crate::qefeed::open_qefeed_db;
use crate::qxeventconfig::QxEventConfig;
use crate::rpctype::{RecordChange, RpcTypeStr};
use crate::rpcvalueext::RpcValueExt;


pub type EventId = i64;

pub type SharedAppState = Arc<RwLock<State>>;

pub(crate) struct State {
    pub db_pool: async_sqlite::Pool,
    pub open_events: BTreeMap<EventId, Arc<OpenEventCtl>>,
    /// Cache of event records, it has its own lock, so it can be used without
    /// the app state write lock, see [`State::event_record`].
    pub event_records: Arc<smol::lock::Mutex<HashMap<EventId, Arc<RwLock<EventRecordWithToken>>>>>,
    pub shutdown_sender: Option<channel::Sender<()>>,
}

impl State {
    pub async fn quit_app(&mut self, client_command_sender: ClientCommandSender) -> anyhow::Result<()> {
        let event_ids: Vec<_> = self.open_events.keys().copied().collect();
        for event_id in event_ids {
            if let Err(e) = self.close_event_locked(event_id, client_command_sender.clone()).await {
                bail!("Failed to close event {}: {}", event_id, e);
            }
        }
        if let Some(sender) = self.shutdown_sender.take() {
            let _ = sender.try_send(());
        }
        Ok(())
    }

    pub async fn list_events(&self) -> anyhow::Result<Vec<EventListItem>> {
        let qxsql = LocalDbSqlApi::new_without_recchng(self.db_pool.clone());
        let records = qxsql.list_records("events", Some(vec!["id", "name", "stage_count", "date", "time", "owner", "db_mode"]), None, None).await?;
        records.iter().map(EventListItem::from_record).collect()
    }

    /// The app state lock is not held during the broker call.
    pub async fn create_event(app_state: &SharedAppState, owner: String, rpc_client: ClientCommandSender) -> anyhow::Result<(EventId, String)> {
        if owner.is_empty() {
            return Err(anyhow::anyhow!("Owner cannot be empty"));
        }
        let api_token = generate_api_token();
        let mut record = EventRecord {
            // assigned by the DB, to_record() skips it
            id: 0,
            db_mode: EventDbMode::Archived,
            name: String::new(),
            date: default_event_date(),
            time: default_event_time(),
            owner: owner.clone(),
            stage_count: default_stage_count(),
            config: QxEventConfig::default(),
        }.to_record();
        record.insert("api_token".to_string(), api_token.clone().into());
        let db_pool = app_state.read().await.db_pool.clone();
        let qxsql = LocalDbSqlApi::new(db_pool, rpc_client.clone());
        let event_id = qxsql.create_record_with_recchng("events", &record, Some(owner)).await?;
        let event_id = event_id.as_int().ok_or_else(|| anyhow!("Created event has non-integer id: {event_id}"))?;
        info!("Created event {event_id}");
        Ok((event_id, api_token))
    }

    /// The app state lock is not held during the broker call.
    pub async fn update_event_record(app_state: &SharedAppState, event_id: EventId, mut record: EventRecordChange, rpc_client: ClientCommandSender) -> anyhow::Result<bool> {
        let db_pool = app_state.read().await.db_pool.clone();
        let orig_event_record = load_event_record_from_pool(&db_pool, event_id).await?;
        let new_db_mode = record.db_mode.take().filter(|&db_mode| db_mode != orig_event_record.db_mode);
        let rec = record.to_record();
        let record_updated = if rec.is_empty() {
            false
        } else {
            let qxsql = LocalDbSqlApi::new(db_pool.clone(), rpc_client.clone());
            let updated = qxsql.update_record_with_recchng("events", event_id.into(), &rec, None).await?;
            Self::forget_event_record(app_state, event_id).await;
            updated
        };
        let db_mode_updated = match new_db_mode {
            Some(new_db_mode) => Self::set_event_db_mode(app_state, event_id, new_db_mode, rpc_client.clone()).await,
            None => Ok(false),
        };
        // set_event_db_mode() emits eventRecordChng of an updated DB mode, so the record change is emitted once
        if record_updated && !matches!(db_mode_updated, Ok(true)) {
            emit_event_record_chng(&db_pool, &rpc_client, event_id).await;
        }
        Ok(record_updated | db_mode_updated?)
    }

    pub async fn set_event_db_mode(app_state: &SharedAppState, event_id: EventId, db_mode: EventDbMode, rpc_client: ClientCommandSender) -> anyhow::Result<bool> {
        let db_pool = app_state.read().await.db_pool.clone();
        let EventRecordWithToken { record: orig_event_record, api_token } = load_event_from_pool(&db_pool, event_id).await?;

        // Update the broker mount point first, so a broker failure leaves the DB untouched.
        // Replica mode needs the mount point, other modes must not have it.
        let mount_event_id = |mode: EventDbMode| (mode == EventDbMode::Replica).then_some(event_id);
        Self::register_qe_mount_point_in_broker(mount_event_id(db_mode), &api_token, rpc_client.clone()).await?;
        if orig_event_record.db_mode == db_mode {
            // mount point re-synced, nothing to change in DB
            return Ok(false);
        }

        let mut record = Record::new();
        record.insert("db_mode".to_string(), db_mode.as_record_value().into());
        let qxsql = LocalDbSqlApi::new(db_pool.clone(), rpc_client.clone());
        let result = qxsql.update_record_with_recchng("events", event_id.into(), &record, None).await;
        Self::forget_event_record(app_state, event_id).await;
        if matches!(result, Ok(true)) {
            emit_event_db_mode_chng(&rpc_client, event_id, db_mode);
            emit_event_record_chng(&db_pool, &rpc_client, event_id).await;
            if orig_event_record.db_mode == EventDbMode::Replica && db_mode == EventDbMode::Master {
                // A closed event replays them when it is opened.
                let is_open = app_state.read().await.open_events.contains_key(&event_id);
                if is_open {
                    replay_queued_late_entries_logged(app_state, event_id, &rpc_client).await;
                }
            }
            return Ok(true);
        }
        // DB not updated, restore the mount point of the original mode.
        if let Err(e) = Self::register_qe_mount_point_in_broker(mount_event_id(orig_event_record.db_mode), &api_token, rpc_client).await {
            error!("Event {event_id}: failed to restore broker mount point after db_mode update failure: {e}");
        }
        result
    }

    async fn register_qe_mount_point_in_broker(event_id: Option<EventId>, api_token: &str, client_cmd_tx: ClientCommandSender) -> anyhow::Result<()> {
        // The broker deletes the mount only when the second param item itself is null,
        // a map with null mountPoint is rejected.
        let mount = match event_id {
            Some(id) => {
                make_map!( "mountPoint".to_string() => RpcValue::from(remote_event_mount_point(id)),).into()
            }
            None => RpcValue::null(),
        };
        let param: Vec<RpcValue> = vec![api_token.into(), mount];
        let _res: RpcValue = client_cmd_tx.call_rpc_method(".broker/access/mounts", "setValue", Some(param.into()), None, None, None::<fn(f64)>)
            .await.map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(())
    }

    pub async fn opened_event_status(&self, event_id: EventId) -> anyhow::Result<EventStatus> {
        let event = self.open_events.get(&event_id)
            .ok_or_else(|| anyhow!("Invalid event id: {event_id}"))?
            .clone();
        Ok(EventStatus {
            master_db_mode: EventDbMode::ReadOnly,
            open_at: event.open_at.with_timezone(&Local).fixed_offset(),
            expires_at: event.expires_at().with_timezone(&Local).fixed_offset(),
        })
    }

    /// Cached event record with its API token, only the cache lock is held during the DB read on cache miss.
    pub async fn event_record(app_state: &SharedAppState, event_id: EventId) -> anyhow::Result<Arc<RwLock<EventRecordWithToken>>> {
        let (event_records, db_pool) = {
            let state = app_state.read().await;
            (state.event_records.clone(), state.db_pool.clone())
        };
        // Held across the DB read, so forget_event_record() called after a record update
        // cannot interleave with a load of the old record and leave it cached.
        let mut event_records = event_records.lock().await;
        if let Some(record) = event_records.get(&event_id) {
            return Ok(record.clone());
        }
        let record = Arc::new(RwLock::new(load_event_from_pool(&db_pool, event_id).await?));
        event_records.insert(event_id, record.clone());
        Ok(record)
    }

    pub async fn event_db_mode(app_state: &SharedAppState, event_id: EventId) -> anyhow::Result<EventDbMode> {
        let record = Self::event_record(app_state, event_id).await?;
        Ok(record.read().await.record.db_mode)
    }

    /// The API token of the event, QuickEvent uses it to access the event.
    pub async fn event_api_token(app_state: &SharedAppState, event_id: EventId) -> anyhow::Result<String> {
        let record = Self::event_record(app_state, event_id).await?;
        Ok(record.read().await.api_token.clone())
    }

    /// The event, if it is open. The app state lock is released when this returns, it must not be held
    /// during [`OpenEventCtl::use_db`] usage, see [`OpenEventCtl`].
    pub async fn opened_event(app_state: &SharedAppState, event_id: EventId) -> anyhow::Result<Arc<OpenEventCtl>> {
        app_state.read().await.open_events.get(&event_id)
            .cloned()
            .ok_or_else(|| anyhow!("Event id: {event_id} is not open."))
    }

    async fn forget_event_record(app_state: &SharedAppState, event_id: EventId) {
        let event_records = app_state.read().await.event_records.clone();
        event_records.lock().await.remove(&event_id);
    }

    pub async fn load_event_record(&self, event_id: EventId) -> anyhow::Result<EventRecord> {
        load_event_record_from_pool(&self.db_pool, event_id).await
    }

    /// Install the zlib compressed database uploaded using the pushDb file node. The uploaded
    /// file is kept if it cannot be installed, so the upload does not have to be repeated.
    /// `expected_sha1` is the SHA-1 of the uncompressed database.
    pub async fn commit_pushed_event_db(app_state: SharedAppState, event_id: EventId, expected_sha1: Vec<u8>, client_command_sender: ClientCommandSender) -> anyhow::Result<()> {
        let pushed_file = pushed_event_db_file(event_id);
        info!("commit pushed event db: {pushed_file}");
        // Removes the decompressed file and its SQLite journal files on any failure, including
        // a panic or cancellation of this future. Once it is installed, there is nothing left to remove.
        let tmp_file = DropGuard::new(format!("{pushed_file}.inflate-tmp-{:016x}", rand::random::<u64>()), |path| {
            for file in [format!("{path}-journal"), format!("{path}-wal"), format!("{path}-shm"), path] {
                if let Err(err) = std::fs::remove_file(&file) && err.kind() != std::io::ErrorKind::NotFound {
                    warn!("Failed to remove temporary file {file}: {err}");
                }
            }
        });

        // Decode and verify before closing the event so an invalid upload does not interrupt
        // a currently running event.
        // The blocking task owns the guard, so the file is not removed while the task, which
        // keeps running when this future is dropped, is still writing it.
        let (tmp_file, imported_qx_event_info) = {
            let pushed_file = pushed_file.clone();
            smol::unblock(move || {
                let result = (|| {
                    inflate_file(&pushed_file, &tmp_file)
                        .map_err(|err| anyhow!("Failed to decompress event {event_id} database: {err}"))?;
                    if crate::filenode::sha1(std::path::Path::new(&*tmp_file), 0, None)? != expected_sha1 {
                        bail!("Event {event_id} database does not match the expected SHA-1");
                    }
                    import_event_db_file(&tmp_file)
                        .map_err(|err| anyhow!("Invalid event {event_id} database: {err}"))
                })();
                (tmp_file, result)
            }).await
        };
        // The upload is kept on failure, so it can be inspected or fixed and committed again.
        let qx_ecent_record_change = imported_qx_event_info?;
        Self::install_event_db(app_state.clone(), event_id, &tmp_file, client_command_sender.clone()).await?;
        // The file has been moved into place, there is nothing left to clean up.
        DropGuard::dismiss(tmp_file);
        if let Err(err) = std::fs::remove_file(&pushed_file) {
            warn!("Failed to remove pushed event DB file {pushed_file}: {err}");
        }

        if let rec = qx_ecent_record_change.to_record() && !rec.is_empty() {
            Self::update_event_record(&app_state, event_id, qx_ecent_record_change, client_command_sender).await
                .map_err(|err| anyhow!("Event {event_id} database installed, but the event record update failed: {err}"))?;
        }
        Ok(())
    }

    /// Replace the event database with `new_db_file`, the file is moved.
    /// It must be located in the same file system as the event database.
    async fn install_event_db(app_state: SharedAppState, event_id: EventId, new_db_file: &str, client_command_sender: ClientCommandSender) -> anyhow::Result<()> {
        let db_file = event_db_file(event_id);
        let was_open = {
            // An open SQLite pool would continue using the old database after the file
            // is replaced. Close it first, then install the new file atomically. The lock
            // is held until the file is replaced, so the event cannot be opened meanwhile.
            let mut state = app_state.write().await;
            // Checked before closing, so missing file does not interrupt a running event.
            std::fs::metadata(new_db_file)
                .map_err(|err| anyhow!("Cannot install event {event_id} database {new_db_file}: {err}"))?;
            let was_open = state.open_events.contains_key(&event_id);
            state.close_event_locked(event_id, client_command_sender.clone()).await?;
            // SQLite would replay WAL left over from the old database over the new one.
            for stale_file in [format!("{db_file}-wal"), format!("{db_file}-shm")] {
                if let Err(err) = std::fs::remove_file(&stale_file) && err.kind() != std::io::ErrorKind::NotFound {
                    return Err(err.into());
                }
            }
            std::fs::rename(new_db_file, &db_file)?;
            was_open
        };

        if was_open {
            open_event(app_state, event_id, client_command_sender).await?;
        }
        Ok(())
    }

    /// Create the zlib compressed file served by the pullDb file node, it replaces the previous
    /// one atomically.
    pub async fn snapshot_event_db(app_state: SharedAppState, event_id: EventId) -> anyhow::Result<()> {
        let snapshot_file = pulled_event_db_file(event_id);
        let tmp_file = format!("{snapshot_file}.tmp-{:016x}", rand::random::<u64>());
        let create_result: anyhow::Result<()> = {
            // The lock is held until the copy is done, so the event database cannot be
            // replaced, nor the event opened or closed meanwhile.
            let state = app_state.read().await;
            match state.open_events.get(&event_id).cloned() {
                Some(event) => match event.use_db().await {
                    Ok(db) => backup_open_event_db(&db, event_id, &tmp_file).await,
                    Err(err) => Err(err),
                },
                None => {
                    let db_file = event_db_file(event_id);
                    let tmp_file = tmp_file.clone();
                    smol::unblock(move || std::fs::copy(db_file, tmp_file)).await
                        .map(|_| ())
                        .map_err(|e| anyhow!("Failed to copy event {event_id} DB: {e}"))
                }
            }
        };
        // The copy is not affected by database changes, the lock is not needed for compression.
        let compressed_tmp_file = format!("{tmp_file}.zlib");
        let result = match create_result {
            Ok(()) => {
                let tmp_file = tmp_file.clone();
                let compressed_tmp_file = compressed_tmp_file.clone();
                smol::unblock(move || {
                    deflate_file(&tmp_file, &compressed_tmp_file)
                        .map_err(|e| anyhow!("Failed to compress event {event_id} DB: {e}"))?;
                    std::fs::rename(&compressed_tmp_file, &snapshot_file)?;
                    Ok(())
                }).await
            }
            Err(err) => Err(err),
        };
        let _ = std::fs::remove_file(&tmp_file);
        if result.is_err() {
            let _ = std::fs::remove_file(&compressed_tmp_file);
        }
        result
    }

    /// Close the event while the app state write lock is held by the caller,
    /// use it when the event must not be reopened before the lock is released.
    pub async fn close_event_locked(&mut self, event_id: EventId, client_command_sender: ClientCommandSender) -> anyhow::Result<bool> {
        match self.open_events.remove(&event_id) {
            Some(event) => {
                close_unlinked_event(event_id, &event, &client_command_sender).await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// The app state write lock is held only to remove the event from open events,
    /// the DB is checkpointed and closed without it.
    pub async fn close_event(app_state: &SharedAppState, event_id: EventId, client_command_sender: ClientCommandSender) -> anyhow::Result<bool> {
        let event = app_state.write().await.open_events.remove(&event_id);
        match event {
            Some(event) => {
                close_unlinked_event(event_id, &event, &client_command_sender).await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    pub async fn delete_event(app_state: &SharedAppState, event_id: EventId, rpc_client: ClientCommandSender) -> anyhow::Result<bool> {
        log::info!("Deleting event {}", event_id);
        let db_pool = app_state.read().await.db_pool.clone();
        // Load the record before closing the event, so a missing record does not leave it half deleted.
        let event = load_event_from_pool(&db_pool, event_id).await?;
        // Remove the broker mount point before the DB row, a broker failure aborts the deletion,
        // so it can be retried. The removal is done regardless of db_mode, to clean up
        // a stale mount point left by a failed mount point restore in set_event_db_mode().
        Self::register_qe_mount_point_in_broker(None, &event.api_token, rpc_client.clone()).await
            .map_err(|e| anyhow!("Failed to remove mount point of event {event_id}: {e}"))?;
        Self::close_event(app_state, event_id, rpc_client.clone()).await?;
        let qxsql = LocalDbSqlApi::new(db_pool, rpc_client);
        let was_deleted = qxsql.delete_record_with_recchng("events", event_id.into(), None).await?;
        Self::forget_event_record(app_state, event_id).await;
        Ok(was_deleted)
    }

    /// The app state write lock is held only to remove expired events from open events,
    /// their DBs are checkpointed and closed without it.
    pub async fn gc_expired_events(app_state: &SharedAppState, client_command_sender: ClientCommandSender) -> anyhow::Result<()> {
        let expired_events = {
            let mut state = app_state.write().await;
            let now = chrono::Utc::now();
            let expired_ids = state.open_events.iter()
                .filter(|(_, event)| event.expires_at() < now)
                .map(|(event_id, _)| *event_id)
                .collect::<Vec<_>>();
            expired_ids.into_iter()
                .filter_map(|event_id| state.open_events.remove(&event_id).map(|event| (event_id, event)))
                .collect::<Vec<_>>()
        };
        let mut result = Ok(());
        for (event_id, event) in expired_events {
            info!("Closing event: {event_id} as expired.");
            if let Err(err) = close_unlinked_event(event_id, &event, &client_command_sender).await {
                error!("Failed to close expired event {event_id}: {err}");
                result = Err(err);
            }
        }
        result
    }

    /// The app state lock is not held during the query.
    pub async fn api_token_to_event_id(app_state: &SharedAppState, api_token: &str) -> anyhow::Result<EventId> {
        let db_pool = app_state.read().await.db_pool.clone();
        let qxsql = LocalDbSqlApi::new_without_recchng(db_pool);
        let result = qxsql
            .query("SELECT id FROM events WHERE api_token = :api_token", Some(&record_from_slice(&[("api_token", api_token.into())])))
            .await?;
        let event_id = result.rows.first()
            .and_then(|row| row.first())
            .and_then(|cell| cell.to_int());
        event_id.ok_or_else(|| anyhow::anyhow!("API token not found"))
    }

}

/// Make consistent snapshot of an open event DB using SQLite online backup API
async fn backup_open_event_db(db: &async_sqlite::Pool, event_id: EventId, backup_file: &str) -> anyhow::Result<()> {
    let backup_file = backup_file.to_string();
    db.conn(move |conn| conn.backup(async_sqlite::rusqlite::MAIN_DB, &backup_file, None)).await
        .map_err(|e| anyhow!("Failed to backup event {event_id} DB: {e}"))
}

/// Checkpoint WAL and close connections, so the whole database is stored in the main DB file.
/// The checkpoint has to be explicit, the pool closes its connections concurrently and
/// SQLite does not checkpoint on close in that case, leaving the data in the WAL file.
async fn close_event_db(db: &async_sqlite::Pool) -> anyhow::Result<()> {
    let checkpoint_busy = db.conn(|conn| conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get::<_, i64>(0))).await;
    db.close().await?;
    if checkpoint_busy? != 0 {
        bail!("WAL checkpoint was blocked");
    }
    Ok(())
}

async fn load_event_from_pool(db_pool: &async_sqlite::Pool, event_id: EventId) -> anyhow::Result<EventRecordWithToken> {
    let qxsql = LocalDbSqlApi::new_without_recchng(db_pool.clone());
    let record = qxsql.read_record("events", event_id.into(), None).await?
        .ok_or_else(||anyhow!("Event id: {event_id} not found"))?;
    EventRecordWithToken::from_record(&record)
}

async fn load_event_record_from_pool(db_pool: &async_sqlite::Pool, event_id: EventId) -> anyhow::Result<EventRecord> {
    load_event_from_pool(db_pool, event_id).await.map(|event| event.record)
}

/// Close DB of an event already removed from open events and notify clients.
async fn close_unlinked_event(event_id: EventId, event: &OpenEventCtl, client_command_sender: &ClientCommandSender) -> anyhow::Result<()> {
    let close_result = event.close().await;

    let message = RpcMessage::new_signal("event", "lsmod").with_param(false);
    client_command_sender.send_message(message)
        .map_err(|e| anyhow!("Failed to send message {}", e))?;
    emit_event_open_chng(client_command_sender, event_id, false);
    close_result.map_err(|e| e.context(format!("Failed to close event {event_id} DB")))
}

pub(crate) async fn open_event(app_state: SharedAppState, event_id: EventId, rpc_client: ClientCommandSender) -> anyhow::Result<String> {
    let event_shv_path = event_api_shv_path(event_id);
    // The lock is held until the event is registered, so the DB file cannot be replaced by
    // commit_pushed_event_db after the pool is opened, nor can the event be opened twice.
    let mut state = app_state.write().await;
    if let Some(event) = state.open_events.get(&event_id).cloned() {
        event.touch();
        return Ok(event_shv_path);
    }

    let event_record = state.load_event_record(event_id).await?;
    let db_file = format!("{}/{event_id}/event.qbe", global_config().data_dir);
    let pool = migrate_event_db(&db_file, &event_record, rpc_client.clone()).await?;
    let qefeed_db = match open_qefeed_db(&qefeed_db_file(event_id)).await {
        Ok(qefeed_db) => qefeed_db,
        Err(err) => {
            if let Err(close_err) = close_event_db(&pool).await {
                error!("Failed to close event {event_id} DB: {close_err}");
            }
            return Err(err);
        }
    };
    let event = Arc::new(OpenEventCtl::new(pool, qefeed_db));
    state.open_events.insert(event_id, event.clone());
    drop(state);

    let message = RpcMessage::new_signal("event", "lsmod").with_param(true);
    rpc_client.send_message(message)
        .map_err(|e| anyhow!("Failed to send message {}", e))?;
    emit_event_open_chng(&rpc_client, event_id, true);
    if event_record.db_mode == EventDbMode::Master {
        // Late entries queued in Replica DB mode, which were not replayed, because the event was closed.
        replay_queued_late_entries_logged(&app_state, event_id, &rpc_client).await;
    }

    Ok(event_shv_path)
}

/// Replays late entries queued in Replica DB mode, see [`replay_queued_late_entries`], errors are logged only,
/// the rest of the updates is replayed next time the event is opened.
async fn replay_queued_late_entries_logged(app_state: &SharedAppState, event_id: EventId, rpc_client: &ClientCommandSender) {
    match replay_queued_late_entries(app_state, event_id, rpc_client).await {
        Ok(0) => {}
        Ok(applied) => info!("Event {event_id}: applied {applied} late entries queued in Replica DB mode"),
        Err(err) => error!("Event {event_id}: failed to apply late entries queued in Replica DB mode: {err}"),
    }
}

/// Monitors recchng signals of all remote event DBs mounted under `remote_events_mount_point`
/// and applies them to open events in Replica DB mode.
/// Has to be started whenever the client connects to the broker, the subscription
/// is dropped on disconnect and the task ends.
pub(crate) async fn remote_db_recchng_monitoring_task(app_state: SharedAppState, rpc_client: ClientCommandSender) {
    let mount_point = global_config().remote_events_mount_point.clone();
    let ri = match ShvRI::from_path_method_signal(&format!("{mount_point}/**"), "*", Some("recchng")) {
        Ok(ri) => ri,
        Err(err) => {
            error!("Failed to create remote DB recchng subscription request: {err}");
            return;
        }
    };
    info!("Subscribing SQL recchng: {ri}", ri = ri.as_str());
    let mut subscriber = match rpc_client.subscribe(ri).await {
        Ok(subscriber) => subscriber,
        Err(err) => {
            warn!("Failed to subscribe to remote events recchng, using local DB only: {err}");
            return;
        }
    };

    while let Some(frame) = subscriber.next().await {
        let message = match frame.to_rpcmesage() {
            Ok(message) => message,
            Err(err) => {
                error!("Failed to decode remote DB subscription message: {err}");
                continue;
            }
        };
        if !message.is_signal() || message.method() != Some("recchng") {
            continue;
        }
        let Some(event_id) = message.shv_path().and_then(|path| event_id_from_remote_sql_path(&mount_point, path)) else {
            warn!("Received recchng signal on unexpected path: {:?}", message.shv_path());
            continue;
        };
        if !app_state.read().await.open_events.contains_key(&event_id) {
            continue;
        }
        info!(target: "ApplyRecChng", "Received event {event_id} subscription message: {:?}", message.shv_path());
        match State::event_db_mode(&app_state, event_id).await {
            Ok(EventDbMode::Replica) => {}
            Ok(_) => continue,
            Err(err) => {
                error!("Failed to load event {event_id} record: {err}");
                continue;
            }
        }
        match rechng_from_rpcvalue(message.param()) {
            Ok(recchng) => {
                if let Err(err) = apply_remote_db_recchng(app_state.clone(), event_id, &recchng, rpc_client.clone()).await {
                    error!("Failed to apply remote db recchng for event {event_id}: {err}");
                }
            }
            Err(err) => error!("Failed to decode event {event_id} recchng signal: {err}"),
        }
    }
    info!("Remote DB recchng subscription ended");
}

/// Extracts event id from `<mount_point>/<event_id>/sql` path.
fn event_id_from_remote_sql_path(mount_point: &str, path: &str) -> Option<EventId> {
    let rest = path.strip_prefix(mount_point)?.strip_prefix('/')?;
    let event_id = rest.strip_suffix("/sql")?;
    event_id.parse().ok()
}

async fn apply_remote_db_recchng(app_state: SharedAppState, event_id: EventId, recchng: &RecChng, rpc_client: ClientCommandSender) -> anyhow::Result<()> {
    let sql_api = LocalEventSqlApi::new(event_id, app_state, rpc_client);
    info!(target: "ApplyRecChng", "Applying recchng {recchng:?}");

    match &recchng.op {
        RecOp::Insert => match recchng.record.as_ref() {
            Some(record) => {
                if !is_valid_rec_id(&recchng.id) {
                    return Err(anyhow!("Insert recchng to table '{table}' has no id, replica mode requires id even for inserts", table = recchng.table));
                }
                let mut record = remove_default_and_generated_columns(&recchng.table, record);
                record.insert("id".to_owned(), recchng.id.clone().into());
                info!(target: "ApplyRecChng", "Insert recchng: table='{}', id={}", recchng.table, recchng.id);
                sql_api.create_record_with_recchng(&recchng.table, &record, recchng.issuer.clone()).await?;
                Ok(())
            }
            None => Err(anyhow!("Insert recchng to table '{table}' has no record", table = recchng.table)),
        },
        RecOp::Update => match recchng.record.as_ref() {
            Some(record) => {
                info!(target: "ApplyRecChng", "Update recchng: table='{}', id={}", recchng.table, recchng.id);
                let mut record = record.clone();
                remove_generated_columns(&recchng.table, &mut record);
                if record.is_empty() || !is_valid_rec_id(&recchng.id) {
                    return Ok(());
                }
                sql_api
                    .update_record_with_recchng(&recchng.table, recchng.id.clone(), &record, recchng.issuer.clone())
                    .await?;
                Ok(())
            }
            None => Err(anyhow!("update recchng has no record")),
        },
        RecOp::Delete => {
            info!(target: "ApplyRecChng", "Delete recchng: table='{}', id={}", recchng.table, recchng.id);
            sql_api
                .delete_record_with_recchng(&recchng.table, recchng.id.clone(), recchng.issuer.clone())
                .await?;
            Ok(())
        }
    }
}

/// Positive integer or non-empty string record id.
fn is_valid_rec_id(id: &RecId) -> bool {
    match id {
        RecId::Int(id) => *id > 0,
        RecId::String(id) => !id.is_empty(),
    }
}

/// Remote recchngs carry whole rows, including generated (computed) columns,
/// which SQLite refuses to INSERT/UPDATE explicitly.
fn remove_generated_columns(table: &str, record: &mut Record) {
    let generated_columns = crate::eventdb::generated_columns(table);
    if !generated_columns.is_empty() {
        record.retain(|key, _| !generated_columns.iter().any(|name| name.eq_ignore_ascii_case(key)));
    }
}

/// Removes generated columns, see [`remove_generated_columns`], and also columns having their
/// default value, these can be omitted on INSERT, the DB fills them in itself.
/// Not usable for UPDATE, where omitting a column would keep its old value.
fn remove_default_and_generated_columns(table: &str, record: &Record) -> Record {
    let generated_columns = crate::eventdb::generated_columns(table);
    record
        .iter()
        .filter(|(key, _)| !generated_columns.iter().any(|name| name.eq_ignore_ascii_case(key)))
        .filter(|(key, value)| {
            crate::eventdb::column_default(table, key)
                .is_none_or(|default| !crate::eventdb::is_default_value(value, default))
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn rechng_from_rpcvalue(value: Option<&RpcValue>) -> anyhow::Result<RecChng> {
    let value = value.ok_or_else(|| anyhow!("recchng signal has no parameter"))?;
    shvproto::from_rpcvalue(value)
        .map_err(|err| anyhow!("invalid recchng value: {err}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, RpcTypeStr)]
pub(crate) enum EventDbMode {
    Archived,
    ReadOnly,
    Master,
    Replica,
}

impl EventDbMode {
    fn from_record_value(value: &DbValue) -> Self {
        let mode = value.as_str();
        match mode {
            Some("Archived") => Self::Archived,
            Some("ReadOnly") => Self::ReadOnly,
            Some("Master") => Self::Master,
            Some("Replica") => Self::Replica,
            _ => {
                // Rows created before EventDbMode was introduced stored this as a bool.
                if value.to_bool() {
                    Self::Master
                } else {
                    Self::Replica
                }
            }
        }
    }

    fn as_record_value(self) -> String {
        match self {
            Self::Archived => "Archived",
            Self::ReadOnly => "ReadOnly",
            Self::Master => "Master",
            Self::Replica => "Replica",
        }.to_string()
    }
}

impl From<EventDbMode> for DbValue {
    fn from(value: EventDbMode) -> Self {
        value.as_record_value().into()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EventStatus {
    pub master_db_mode: EventDbMode,
    pub open_at: DateTime<chrono::FixedOffset>,
    pub expires_at: DateTime<chrono::FixedOffset>,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr, ToRecord, RecordChange)]
#[record_change(rpc_type_str)]
pub(crate) struct EventRecord {
    #[to_record(skip)]
    #[record_change(skip)]
    pub id: EventId,
    pub name: String,
    /// Local date of the event start `YYYY-MM-DD`, `event.date` in the event DB config
    pub date: String,
    /// Local time of the event start `HH:MM:SS`, `event.time` in the event DB config
    pub time: String,
    #[serde(default = "default_stage_count")]
    pub stage_count: i64,
    pub owner: String,
    pub config: QxEventConfig,
    pub db_mode: EventDbMode,
}

/// The event record with its API token, which is not a part of [`EventRecord`]. The token is created
/// with the event and cannot be changed, only the owner or a user with Service access can read it
/// by `eventctl:apiToken`.
#[derive(Debug, Clone)]
pub(crate) struct EventRecordWithToken {
    pub record: EventRecord,
    pub api_token: String,
}

fn default_stage_count() -> i64 { 1 }
fn default_event_date() -> String { Local::now().format("%Y-%m-%d").to_string() }
fn default_event_time() -> String { "00:00:00".to_string() }
/// Non-empty string value of a record field
fn string_field(value: &DbValue) -> Option<String> {
    value.as_str().filter(|s| !s.is_empty()).map(str::to_string)
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct EventListItem {
    pub id: EventId,
    pub name: String,
    pub stage_count: i64,
    pub date: String,
    pub time: String,
    pub owner: String,
    pub db_mode: EventDbMode,
}

impl EventListItem {
    fn from_record(record: &Record) -> anyhow::Result<Self> {
        let get_field = |name| record.get(name).ok_or_else(||anyhow!("Cannot get field '{}'.", name));
        Ok(Self {
            id: get_field("id")?.to_int().ok_or_else(|| anyhow!("Event id is not an integer"))?,
            name: get_field("name")?.as_str().unwrap_or_default().to_string(),
            stage_count: get_field("stage_count")?.to_int().unwrap_or(default_stage_count()),
            date: string_field(get_field("date")?).unwrap_or_else(default_event_date),
            time: string_field(get_field("time")?).unwrap_or_else(default_event_time),
            owner: get_field("owner")?.as_str().unwrap_or_default().to_string(),
            db_mode: EventDbMode::from_record_value(get_field("db_mode")?),
        })
    }
}

impl EventRecordWithToken {
    fn from_record(record: &Record) -> anyhow::Result<Self> {
        let get_field = |name| record.get(name).ok_or_else(||anyhow!("Cannot get field '{}'.", name));
        let record = EventRecord {
            id: get_field("id")?.to_int().ok_or_else(|| anyhow!("Event id is not an integer"))?,
            name: get_field("name")?.as_str().unwrap_or_default().to_string(),
            date: string_field(get_field("date")?).unwrap_or_else(default_event_date),
            time: string_field(get_field("time")?).unwrap_or_else(default_event_time),
            stage_count: get_field("stage_count")?.to_int().unwrap_or(default_stage_count()),
            owner: get_field("owner")?.as_str().unwrap_or_default().to_string(),
            db_mode: EventDbMode::from_record_value(get_field("db_mode")?),
            config: get_field("config")?.as_str()
                .and_then(|config| serde_json::from_str(config).ok())
                .unwrap_or_default(),
        };
        let api_token = get_field("api_token")?.as_str().unwrap_or_default().to_string();
        Ok(Self { record, api_token })
    }
}

pub(crate) struct OpenEventCtl {
    /// Use it via [`OpenEventCtl::use_db`] only, so the pool cannot be closed under a running statement.
    db: async_sqlite::Pool,
    /// QuickEvent feed DB, see [`crate::qefeed`]. Use it via [`OpenEventCtl::use_qefeed_db`] only, like `db`.
    qefeed_db: async_sqlite::Pool,
    pub open_at: DateTime<chrono::Utc>,
    /// Time of last DB use in Unix msec, the event expires after a period of inactivity.
    touched_at_ms: AtomicI64,
    /// Held shared for each DB use and exclusive while closing; the value is `true` once closed.
    /// Do not take the app state lock while holding it: `install_event_db()` closes the event
    /// under the app state write lock, so it would deadlock.
    usage: RwLock<bool>,
    /// Serializes replays of queued late entries, see [`crate::eventctlnode::replay_queued_late_entries`].
    late_entries_replay: smol::lock::Mutex<()>,
    // event_config: RwLock<EventConfig>,
}

/// Shared usage of an open event DB, it keeps the DB pool open, see [`OpenEventCtl::use_db`].
pub(crate) struct EventDbUsage<'a> {
    _usage: smol::lock::RwLockReadGuard<'a, bool>,
    db: &'a async_sqlite::Pool,
}

impl std::ops::Deref for EventDbUsage<'_> {
    type Target = async_sqlite::Pool;
    fn deref(&self) -> &Self::Target {
        self.db
    }
}

impl OpenEventCtl {
    fn new(db: async_sqlite::Pool, qefeed_db: async_sqlite::Pool) -> Self {
        let now = chrono::Utc::now();
        Self {
            db,
            qefeed_db,
            open_at: now,
            touched_at_ms: AtomicI64::new(now.timestamp_millis()),
            usage: RwLock::new(false),
            late_entries_replay: smol::lock::Mutex::new(()),
            // event_config: RwLock::new(EventConfig::default()),
        }
    }
    pub fn touch(&self) {
        self.touched_at_ms.store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);
    }
    pub fn touched_at(&self) -> DateTime<chrono::Utc> {
        DateTime::from_timestamp_millis(self.touched_at_ms.load(Ordering::Relaxed)).unwrap_or(self.open_at)
    }
    pub fn expires_at(&self) -> DateTime<chrono::Utc> {
        self.touched_at() + global_config().event_expire_duration
    }
    /// Marks the event as used and returns the DB pool, which is kept open until the usage
    /// is dropped. Fails if the event has been closed meanwhile.
    pub async fn use_db(&self) -> anyhow::Result<EventDbUsage<'_>> {
        let usage = self.usage.read().await;
        if *usage {
            bail!("Event is closed");
        }
        self.touch();
        Ok(EventDbUsage { _usage: usage, db: &self.db })
    }
    /// Like [`OpenEventCtl::use_db`], for the QuickEvent feed DB.
    pub async fn use_qefeed_db(&self) -> anyhow::Result<EventDbUsage<'_>> {
        let usage = self.usage.read().await;
        if *usage {
            bail!("Event is closed");
        }
        self.touch();
        Ok(EventDbUsage { _usage: usage, db: &self.qefeed_db })
    }
    pub async fn lock_late_entries_replay(&self) -> smol::lock::MutexGuard<'_, ()> {
        self.late_entries_replay.lock().await
    }
    /// Waits for running DB usages, then checkpoints WAL and closes the DB pools.
    async fn close(&self) -> anyhow::Result<()> {
        let mut closed = self.usage.write().await;
        if *closed {
            return Ok(());
        }
        *closed = true;
        let qefeed_result = close_event_db(&self.qefeed_db).await
            .map_err(|e| e.context("Failed to close qefeed DB"));
        close_event_db(&self.db).await?;
        qefeed_result
    }
}

fn inflate_file(zlib_file: &str, out_file: &str) -> std::io::Result<()> {
    let mut decoder = ZlibDecoder::new(std::io::BufReader::new(std::fs::File::open(zlib_file)?));
    let mut out = std::fs::File::create(out_file)?;
    std::io::copy(&mut decoder, &mut out)?;
    Ok(())
}

fn deflate_file(in_file: &str, zlib_file: &str) -> std::io::Result<()> {
    let mut encoder = ZlibEncoder::new(std::fs::File::create(zlib_file)?, Compression::default());
    std::io::copy(&mut std::fs::File::open(in_file)?, &mut encoder)?;
    encoder.finish()?;
    Ok(())
}

fn event_db_file(event_id: EventId) -> String {
    format!("{}/{event_id}/event.qbe", global_config().data_dir)
}

/// QuickEvent feed DB, see [`crate::qefeed`].
fn qefeed_db_file(event_id: EventId) -> String {
    format!("{}/{event_id}/qefeed.sqlite", global_config().data_dir)
}

/// File backing the pushDb file node, it is located next to the event database,
/// so it can be installed atomically.
pub fn pushed_event_db_file(event_id: EventId) -> String {
    format!("{}.pushdb", event_db_file(event_id))
}

/// Zlib compressed snapshot served by the pullDb file node
pub fn pulled_event_db_file(event_id: EventId) -> String {
    format!("{}.pulldb", event_db_file(event_id))
}

pub(crate) const SIG_EVENT_DB_MODE_CHNG: &str = "eventDbModeChng";

fn emit_event_db_mode_chng(rpc_client: &ClientCommandSender, event_id: EventId, db_mode: EventDbMode) {
    let message = RpcMessage::new_signal_with_source(format!("eventctl/{event_id}"), SIG_EVENT_DB_MODE_CHNG, METH_EVENT_DB_MODE)
        .with_param(db_mode.to_rpcvalue());
    if let Err(err) = rpc_client.send_message(message) {
        error!("Failed to send {SIG_EVENT_DB_MODE_CHNG} signal for event {event_id}: {err}");
    }
}

/// The `eventctl:eventRecord` result of an event has been changed, by `eventctl:updateEventRecord`
/// or `eventctl/<event_id>:setEventDbMode`. The signal param is the new event record, its `id` tells
/// which event it is.
pub(crate) const SIG_EVENT_RECORD_CHNG: &str = "eventRecordChng";

async fn emit_event_record_chng(db_pool: &async_sqlite::Pool, rpc_client: &ClientCommandSender, event_id: EventId) {
    let record = match load_event_record_from_pool(db_pool, event_id).await {
        Ok(record) => record,
        Err(err) => {
            error!("Failed to load event {event_id} record for {SIG_EVENT_RECORD_CHNG} signal: {err}");
            return;
        }
    };
    let message = RpcMessage::new_signal_with_source("eventctl", SIG_EVENT_RECORD_CHNG, METH_EVENT_RECORD)
        .with_param(record.to_rpcvalue());
    if let Err(err) = rpc_client.send_message(message) {
        error!("Failed to send {SIG_EVENT_RECORD_CHNG} signal for event {event_id}: {err}");
    }
}

pub(crate) const SIG_EVENT_IS_OPEN_CHNG: &str = "isOpenChng";

fn emit_event_open_chng(rpc_client: &ClientCommandSender, event_id: EventId, is_open: bool) {
    let message = RpcMessage::new_signal_with_source(format!("eventctl/{event_id}"), SIG_EVENT_IS_OPEN_CHNG, METH_EVENT_IS_OPEN)
        .with_param(is_open);
    if let Err(err) = rpc_client.send_message(message) {
        error!("Failed to send {SIG_EVENT_IS_OPEN_CHNG} signal for event {event_id}: {err}");
    }
}

pub fn event_api_shv_path(event_id: EventId) -> String {
    format!("{}/eventctl/{event_id}", global_config().client.mount.as_deref().unwrap_or_default())
}

pub fn remote_event_mount_point(event_id: EventId) -> String {
    format!("{}/{event_id}", global_config().remote_events_mount_point)
}

pub fn remote_event_sql_path(event_id: EventId) -> String {
    format!("{}/sql", remote_event_mount_point(event_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn memory_event() -> OpenEventCtl {
        let pool = async_sqlite::PoolBuilder::new().path(":memory:").open().await.unwrap();
        let qefeed_pool = async_sqlite::PoolBuilder::new().path(":memory:").open().await.unwrap();
        OpenEventCtl::new(pool, qefeed_pool)
    }

    #[test]
    fn close_waits_for_running_db_usage() {
        smol::block_on(async {
            let event = Arc::new(memory_event().await);
            let usage = event.use_db().await.unwrap();
            let closing = smol::spawn({
                let event = event.clone();
                async move { event.close().await }
            });
            // give the close task a chance to run, it must wait for the usage
            for _ in 0..10 {
                smol::future::yield_now().await;
            }
            assert!(!closing.is_finished());
            let n: i64 = usage.conn(|conn| conn.query_row("SELECT 1", [], |row| row.get(0))).await.unwrap();
            assert_eq!(n, 1);
            drop(usage);
            closing.await.unwrap();
            assert!(event.use_db().await.is_err());
            // closing twice is harmless
            event.close().await.unwrap();
        });
    }

    #[test]
    fn db_usage_touches_event() {
        smol::block_on(async {
            let event = memory_event().await;
            event.touched_at_ms.store(0, Ordering::Relaxed);
            assert_eq!(event.touched_at().timestamp_millis(), 0);
            let before = chrono::Utc::now();
            drop(event.use_db().await.unwrap());
            assert!(event.touched_at() >= before - chrono::Duration::milliseconds(1));
        });
    }
}
