//! QuickEvent feed database of an event, `<data_dir>/<event_id>/qefeed.sqlite`.
//!
//! In Replica DB mode the master event DB is in QuickEvent, which can be unreachable at the moment
//! a late entry is made. Late entry updates are stored in the `lateentries` table instead, and
//! QuickEvent picks them up through the `eventctl/<id>/lateEntries` node, see [`FeedOp`].
//! Updates left in the feed when the event is switched to Master DB mode are applied to the
//! local master DB by qxeventd itself, see [`crate::eventctlnode::replay_queued_late_entries`].
//!
//! The table is a record log, like a file it can only be appended. Record IDs are increasing and
//! never reused. The last ID is the ID of the last record ever appended, it is not the number
//! of records available, because trimmed records are gone.
//! A consumer reads records with IDs above the last ID it has seen and trims the consumed ones.

use std::path::Path;

use anyhow::{anyhow, bail};
use async_sqlite::rusqlite::{OptionalExtension, params};
use async_sqlite::{JournalMode, Pool, PoolBuilder};
use chrono::{DateTime, FixedOffset};
use log::info;
use rusqlite_migration::{M, Migrations};
use serde::{Deserialize, Serialize};
use shvproto::RpcValue;
use shvrpc::metamethod::{AccessLevel, Flags, MetaMethod};

use crate::qxchange::LateEntry;
use crate::rpctype::RpcTypeStr;

pub const LATE_ENTRIES_TABLE: &str = "lateentries";

const MIGRATION_ARRAY: &[M] = &[
    M::up(
        "CREATE TABLE lateentries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created TEXT NOT NULL,
            user_id TEXT NOT NULL,
            stage_id INTEGER NOT NULL,
            change_id INTEGER,
            late_entry TEXT
        )",
    ),
];
const MIGRATIONS: Migrations = Migrations::from_slice(MIGRATION_ARRAY);

/// Maximal number of records returned by one read.
pub const MAX_READ_RECORDS: i64 = 1000;

/// Late entry update waiting for QuickEvent, the `updateLateEntry` params with its author.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct LateEntryUpdate {
    /// Record ID, it is ignored on append.
    pub id: i64,
    #[serde(with = "crate::rpctype::chrono_datetime")]
    pub created: DateTime<FixedOffset>,
    pub user_id: String,
    pub stage_id: i64,
    /// `qxchanges` ID of the late entry being changed, `None` for a new one.
    pub change_id: Option<i64>,
    /// `None` drops the late entry `change_id`.
    pub late_entry: Option<LateEntry>,
}

/// Opens the feed DB, it is created if it does not exist.
pub async fn open_qefeed_db(db_file: &str) -> anyhow::Result<Pool> {
    if let Some(dir) = Path::new(db_file).parent() {
        std::fs::create_dir_all(dir)?;
    }
    info!("Opening qefeed db {db_file}");
    let pool = PoolBuilder::new()
        .path(db_file)
        .journal_mode(JournalMode::Wal)
        .open()
        .await?;
    pool.conn_mut(|conn| Ok(MIGRATIONS.to_latest(conn))).await?
        .map_err(|err| anyhow!("Failed to migrate qefeed db {db_file}: {err}"))?;
    Ok(pool)
}

/// Appends the update, its `id` is ignored, returns the ID of the appended record.
pub async fn append_late_entry_update(db: &Pool, update: &LateEntryUpdate) -> anyhow::Result<i64> {
    let late_entry = update.late_entry.as_ref().map(serde_json::to_string).transpose()?;
    let created = update.created.to_rfc3339();
    let user_id = update.user_id.clone();
    let (stage_id, change_id) = (update.stage_id, update.change_id);
    let id = db.conn(move |conn| {
        conn.query_row(
            "INSERT INTO lateentries (created, user_id, stage_id, change_id, late_entry) VALUES (?1, ?2, ?3, ?4, ?5) RETURNING id",
            params![created, user_id, stage_id, change_id, late_entry],
            |row| row.get(0),
        )
    }).await?;
    Ok(id)
}

/// ID of the last record ever appended, 0 if there is none.
pub async fn late_entries_last_id(db: &Pool) -> anyhow::Result<i64> {
    let size = db.conn(|conn| {
        conn.query_row("SELECT seq FROM sqlite_sequence WHERE name = ?1", [LATE_ENTRIES_TABLE], |row| row.get::<_, i64>(0)).optional()
    }).await?;
    Ok(size.unwrap_or(0))
}

/// Number of records available for reading, trimmed records are not counted.
pub async fn late_entries_count(db: &Pool) -> anyhow::Result<i64> {
    let count = db.conn(|conn| conn.query_row("SELECT COUNT(*) FROM lateentries", [], |row| row.get(0))).await?;
    Ok(count)
}

/// Up to `count` records with ID greater than `ids_above`, at most [`MAX_READ_RECORDS`].
/// Trimmed records are skipped.
pub async fn read_late_entry_updates(db: &Pool, ids_above: i64, count: i64) -> anyhow::Result<Vec<LateEntryUpdate>> {
    let count = count.min(MAX_READ_RECORDS);
    let rows = db.conn(move |conn| {
        let mut stmt = conn.prepare(
            "SELECT id, created, user_id, stage_id, change_id, late_entry FROM lateentries WHERE id > ?1 ORDER BY id LIMIT ?2")?;
        stmt.query_map([ids_above, count], |row| Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<i64>>(4)?,
            row.get::<_, Option<String>>(5)?,
        )))?.collect::<Result<Vec<_>, _>>()
    }).await?;
    rows.into_iter()
        .map(|(id, created, user_id, stage_id, change_id, late_entry)| Ok(LateEntryUpdate {
            id,
            created: DateTime::parse_from_rfc3339(&created)
                .map_err(|err| anyhow!("Late entry update {id} has invalid created time {created:?}: {err}"))?,
            user_id,
            stage_id,
            change_id,
            late_entry: late_entry.as_deref().map(serde_json::from_str).transpose()
                .map_err(|err| anyhow!("Late entry update {id} has invalid late entry: {err}"))?,
        }))
        .collect()
}

/// Removes records with ID not greater than `up_to_id`, returns the number of removed records.
/// The last ID is not changed, IDs of removed records are not reused.
pub async fn trim_late_entry_updates(db: &Pool, up_to_id: i64) -> anyhow::Result<i64> {
    let removed = db.conn(move |conn| conn.execute("DELETE FROM lateentries WHERE id <= ?1", [up_to_id])).await?;
    Ok(removed as i64)
}

pub const METH_LAST_ID: &str = "lastId";
pub const METH_COUNT: &str = "count";
pub const METH_READ: &str = "read";
pub const METH_TRIM: &str = "trim";
pub const SIG_LAST_ID_CHNG: &str = "lastIdChng";

pub const LAST_ID_RESULT: &str = "i(0,)";
pub const READ_PARAM: &str = "[i(0,):idsAbove,i(0,):count]";
pub const TRIM_PARAM: &str = "i(0,)";

pub const META_FEED_LAST_ID: MetaMethod = MetaMethod::new_static(
    METH_LAST_ID, Flags::IsGetter.union(Flags::UserIDRequired), AccessLevel::Service, "n", LAST_ID_RESULT,
    &[(SIG_LAST_ID_CHNG, Some(LAST_ID_RESULT))], "",
);
pub const META_FEED_COUNT: MetaMethod = MetaMethod::new_static(
    METH_COUNT, Flags::IsGetter.union(Flags::UserIDRequired), AccessLevel::Service, "n", "i(0,)", &[], "",
);
pub const META_FEED_READ: MetaMethod = MetaMethod::new_static(
    METH_READ, Flags::LargeResultHint.union(Flags::UserIDRequired), AccessLevel::Service, READ_PARAM,
    const_format::concatcp!("[", LateEntryUpdate::RPC_TYPE_STR, "]"), &[], "",
);
pub const META_FEED_TRIM: MetaMethod = MetaMethod::new_static(
    METH_TRIM, Flags::UserIDRequired, AccessLevel::Service, TRIM_PARAM, "i", &[], "",
);

/// Operation of a record log node, the record oriented counterpart of [`crate::filenode::FileOp`].
#[derive(Debug, PartialEq, Eq)]
pub enum FeedOp {
    LastId,
    Count,
    Read { ids_above: i64, count: i64 },
    Trim { up_to_id: i64 },
}

impl FeedOp {
    /// Returns `None` if `method` is not a record log node method.
    pub fn from_request(method: &str, param: &RpcValue) -> Option<anyhow::Result<Self>> {
        Some(match method {
            METH_LAST_ID => Ok(Self::LastId),
            METH_COUNT => Ok(Self::Count),
            METH_READ => Self::parse_read(param),
            METH_TRIM => non_negative("trim up_to_id", param).map(|up_to_id| Self::Trim { up_to_id }),
            _ => return None,
        })
    }

    fn parse_read(param: &RpcValue) -> anyhow::Result<Self> {
        let [ids_above, count] = param.as_list().as_slice() else {
            bail!("Invalid {METH_READ} param, list of 2 items expected, got: {}", param.to_cpon());
        };
        Ok(Self::Read { ids_above: non_negative("read ids_above", ids_above)?, count: non_negative("read count", count)? })
    }
}

fn non_negative(name: &str, value: &RpcValue) -> anyhow::Result<i64> {
    let value = i64::try_from(value).map_err(|e| anyhow!("Invalid {name}: {e}"))?;
    if value < 0 {
        bail!("{name} must not be negative, got: {value}");
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::qxchange::LateEntryKind;

    fn update(change_id: Option<i64>, late_entry: Option<LateEntry>) -> LateEntryUpdate {
        LateEntryUpdate {
            id: 0,
            created: DateTime::parse_from_rfc3339("2026-11-30T10:00:00+01:00").unwrap(),
            user_id: "eve@example.com".into(),
            stage_id: 2,
            change_id,
            late_entry,
        }
    }

    fn new_entry(class_id: i64) -> LateEntry {
        LateEntry {
            kind: LateEntryKind::NewEntry { class_id },
            firstname: None,
            lastname: Some("Novak".into()),
            registration: None,
            siid: Some(123),
            starttimems: None,
            note: None,
        }
    }

    #[test]
    fn append_read_and_trim() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let db = open_qefeed_db(&dir.path().join("1/qefeed.sqlite").to_string_lossy()).await.unwrap();
            assert_eq!(late_entries_last_id(&db).await.unwrap(), 0);
            assert_eq!(late_entries_count(&db).await.unwrap(), 0);
            assert!(read_late_entry_updates(&db, 0, 10).await.unwrap().is_empty());

            let updates = [update(None, Some(new_entry(5))), update(Some(7), Some(new_entry(5))), update(Some(7), None)];
            for (ix, update) in updates.iter().enumerate() {
                assert_eq!(append_late_entry_update(&db, update).await.unwrap(), ix as i64 + 1);
            }
            assert_eq!(late_entries_last_id(&db).await.unwrap(), 3);
            assert_eq!(late_entries_count(&db).await.unwrap(), 3);

            let read = read_late_entry_updates(&db, 0, 10).await.unwrap();
            let expected: Vec<_> = updates.iter().enumerate().map(|(ix, u)| LateEntryUpdate { id: ix as i64 + 1, ..u.clone() }).collect();
            assert_eq!(read, expected);
            assert_eq!(read_late_entry_updates(&db, 1, 1).await.unwrap(), expected[1..2]);
            assert!(read_late_entry_updates(&db, 3, 10).await.unwrap().is_empty());

            // trimmed records are gone, but the last ID and IDs stay
            assert_eq!(trim_late_entry_updates(&db, 2).await.unwrap(), 2);
            assert_eq!(late_entries_count(&db).await.unwrap(), 1);
            assert_eq!(read_late_entry_updates(&db, 0, 10).await.unwrap(), expected[2..]);
            assert_eq!(trim_late_entry_updates(&db, 3).await.unwrap(), 1);
            assert_eq!(late_entries_last_id(&db).await.unwrap(), 3);
            assert_eq!(late_entries_count(&db).await.unwrap(), 0);
            assert_eq!(append_late_entry_update(&db, &updates[0]).await.unwrap(), 4);
            db.close().await.unwrap();

            // migration of an existing DB keeps the records
            let db = open_qefeed_db(&dir.path().join("1/qefeed.sqlite").to_string_lossy()).await.unwrap();
            assert_eq!(late_entries_last_id(&db).await.unwrap(), 4);
            assert_eq!(read_late_entry_updates(&db, 0, 10).await.unwrap().len(), 1);
        });
    }

    #[test]
    fn feed_op_params() {
        let op = |method: &str, param: &str| {
            let param = if param.is_empty() { RpcValue::null() } else { RpcValue::from_cpon(param).unwrap() };
            FeedOp::from_request(method, &param).expect("feed method")
        };
        assert_eq!(op(METH_LAST_ID, "").unwrap(), FeedOp::LastId);
        assert_eq!(op(METH_COUNT, "").unwrap(), FeedOp::Count);
        assert_eq!(op(METH_READ, "[1,2]").unwrap(), FeedOp::Read { ids_above: 1, count: 2 });
        assert_eq!(op(METH_TRIM, "3").unwrap(), FeedOp::Trim { up_to_id: 3 });
        for (method, param) in [(METH_READ, ""), (METH_READ, "[1]"), (METH_READ, "[-1,2]"), (METH_READ, "[1,-2]"), (METH_TRIM, ""), (METH_TRIM, "-1")] {
            assert!(op(method, param).is_err(), "{method} {param}");
        }
        assert!(FeedOp::from_request("write", &RpcValue::null()).is_none());
    }

    #[test]
    fn rpc_type() {
        assert!(LateEntryUpdate::RPC_TYPE_STR.starts_with("{i:id,t:created,s:user_id,i:stage_id,i|n:change_id,{"), "{}", LateEntryUpdate::RPC_TYPE_STR);
    }
}
