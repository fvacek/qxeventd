//! QuickEvent feed database of an event, `<data_dir>/<event_id>/qefeed.sqlite`.
//!
//! Changes waiting for QuickEvent are stored in the `qxchanges` table, similar to the event DB
//! `qxchanges`, the `data_type` column tells the kind of the change and `data` holds its JSON data,
//! see [`QxChangeData`]. QuickEvent picks them up through the `eventctl/<id>/qxChangesFeed` node,
//! see [`FeedOp`].
//!
//! - `LateEntry`: In Replica DB mode the master event DB is in QuickEvent, which can be unreachable
//!   at the moment a late entry is made, the late entry update is queued instead.
//! - `ReadCard`: card readouts pushed by `eventctl:pushReadCard` (e.g. by a mobile SI reader)
//!   in Replica DB mode.
//!
//! Changes left in the feed when the event is switched to Master DB mode are applied to the local
//! master DB by qxeventd itself, see [`crate::eventctlnode::replay_queued_changes`].
//!
//! The table is a record log, like a file it can only be appended. Record IDs are increasing and
//! never reused. The last ID is the ID of the last record ever appended, it is not the number
//! of records available, because trimmed records are not available.
//! A consumer reads records with IDs above the last ID it has seen and trims the consumed ones.
//! Trimmed records are not deleted, they are marked by the `trimmed` time and kept as a backup.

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

pub const QXCHANGES_TABLE: &str = "qxchanges";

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
    // late entries are moved to the generic qxchanges table, record IDs and the last ID are kept
    M::up(
        "CREATE TABLE qxchanges (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created TEXT NOT NULL,
            user_id TEXT,
            stage_id INTEGER,
            change_id INTEGER,
            data_type TEXT NOT NULL,
            data TEXT
        );
        INSERT INTO qxchanges (id, created, user_id, stage_id, change_id, data_type, data)
            SELECT id, created, user_id, stage_id, change_id, 'LateEntry', late_entry FROM lateentries ORDER BY id;
        DELETE FROM sqlite_sequence WHERE name = 'qxchanges';
        INSERT INTO sqlite_sequence (name, seq) SELECT 'qxchanges', seq FROM sqlite_sequence WHERE name = 'lateentries';
        DROP TABLE lateentries;",
    ),
    // trimmed records are kept as a backup, the time of trimming is set instead of deleting them
    M::up("ALTER TABLE qxchanges ADD COLUMN trimmed TEXT;"),
    M::up("ALTER TABLE qxchanges ADD COLUMN sender TEXT;"),
];
const MIGRATIONS: Migrations = Migrations::from_slice(MIGRATION_ARRAY);

/// Maximal number of records returned by one read.
pub const MAX_READ_RECORDS: i64 = 1000;

/// Milliseconds since midnight, see [`MAX_DAY_TIME_MS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SiMillis(pub i64);
impl SiMillis {
    pub fn max_day_time() -> Self {
        Self(MAX_DAY_TIME_MS)
    }

}

/// SI card punch, mirrors the Kotlin `SiPunch` of the card readers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub struct SiPunch {
    pub code: i64,
    /// Milliseconds since midnight, see [`MAX_DAY_TIME_MS`].
    pub time: SiMillis,
}

/// Times of day are in milliseconds since midnight, up to 24 hours (exclusive).
pub const MAX_DAY_TIME_MS: i64 = 24 * 60 * 60 * 1000;

/// SI card readout, mirrors the Kotlin `ReadCard` of the card readers.
/// Times are milliseconds since midnight like [`SiPunch::time`], `None` if the card has no such time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub struct ReadCard {
    #[serde(rename = "cardNumber")]
    pub card_number: i64,
    #[serde(rename = "checkTime", default)]
    pub check_time: Option<SiMillis>,
    #[serde(rename = "startTime", default)]
    pub start_time: Option<SiMillis>,
    #[serde(rename = "finishTime", default)]
    pub finish_time: Option<SiMillis>,
    pub punches: Vec<SiPunch>,
}

impl ReadCard {
    /// Checks that no time is past the end of the day.
    pub fn validate(&self) -> anyhow::Result<()> {
        let times = [("checkTime", self.check_time), ("startTime", self.start_time), ("finishTime", self.finish_time)].into_iter()
            .chain(self.punches.iter().map(|punch| ("punch time", Some(punch.time))));
        for (name, time) in times {
            if let Some(time) = time && time >= SiMillis::max_day_time() {
                bail!("Card {} {name} {} is not less than {} msec", self.card_number, time.0, MAX_DAY_TIME_MS);
            }
        }
        Ok(())
    }
}

pub const DATA_TYPE_LATE_ENTRY: &str = "LateEntry";
pub const DATA_TYPE_READ_CARD: &str = "ReadCard";

/// Typed `data_type` and `data` of a feed record, it is serialized as the bare `data`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum QxChangeData {
    /// Late entry update, `None` drops the late entry `change_id`.
    LateEntry(Option<LateEntry>),
    ReadCard(ReadCard),
}

impl RpcTypeStr for QxChangeData {
    const RPC_TYPE_STR: &'static str = const_format::concatcp!(LateEntry::RPC_TYPE_STR, "|", ReadCard::RPC_TYPE_STR, "|n");
}

impl QxChangeData {
    fn data_type(&self) -> &'static str {
        match self {
            Self::LateEntry(_) => DATA_TYPE_LATE_ENTRY,
            Self::ReadCard(_) => DATA_TYPE_READ_CARD,
        }
    }

    /// `data` column JSON, `None` for NULL.
    fn to_json(&self) -> anyhow::Result<Option<String>> {
        Ok(match self {
            Self::LateEntry(late_entry) => late_entry.as_ref().map(serde_json::to_string).transpose()?,
            Self::ReadCard(card) => Some(serde_json::to_string(card)?),
        })
    }

    fn from_columns(data_type: &str, data: Option<&str>) -> anyhow::Result<Self> {
        Ok(match (data_type, data) {
            (DATA_TYPE_LATE_ENTRY, data) => Self::LateEntry(data.map(serde_json::from_str).transpose()?),
            (DATA_TYPE_READ_CARD, Some(data)) => Self::ReadCard(serde_json::from_str(data)?),
            (data_type, data) => bail!("Unsupported data type {data_type:?} with data {data:?}"),
        })
    }
}

/// Change waiting for QuickEvent.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct QxChangeUpdate {
    /// Record ID, it is ignored on append.
    pub id: i64,
    pub created: DateTime<FixedOffset>,
    /// Author of a late entry update, pusher of a read card if known.
    pub user_id: Option<String>,
    pub stage_id: Option<i64>,
    /// `qxchanges` ID of the late entry being changed, `None` for a new one.
    pub change_id: Option<i64>,
    /// Who sent a read card, e.g. name of the reader, `None` if not known.
    pub sender: Option<String>,
    pub data: QxChangeData,
}

/// Feed record as it is returned by the `read` method, the `data_type` and `data` columns like in the event DB `qxchanges`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct QxChangeFeedRecord {
    pub id: i64,
    #[serde(with = "crate::rpctype::chrono_datetime")]
    pub created: DateTime<FixedOffset>,
    pub user_id: Option<String>,
    pub stage_id: Option<i64>,
    pub change_id: Option<i64>,
    pub sender: Option<String>,
    pub data_type: String,
    pub data: QxChangeData,
}

impl From<QxChangeUpdate> for QxChangeFeedRecord {
    fn from(update: QxChangeUpdate) -> Self {
        Self {
            id: update.id,
            created: update.created,
            user_id: update.user_id,
            stage_id: update.stage_id,
            change_id: update.change_id,
            sender: update.sender,
            data_type: update.data.data_type().to_string(),
            data: update.data,
        }
    }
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
pub(crate) async fn append(db: &Pool, update: &QxChangeUpdate) -> anyhow::Result<i64> {
    let (data_type, data) = (update.data.data_type(), update.data.to_json()?);
    let created = update.created.to_rfc3339();
    let (user_id, sender) = (update.user_id.clone(), update.sender.clone());
    let (stage_id, change_id) = (update.stage_id, update.change_id);
    let id = db.conn(move |conn| {
        conn.query_row(
            "INSERT INTO qxchanges (created, user_id, stage_id, change_id, sender, data_type, data) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) RETURNING id",
            params![created, user_id, stage_id, change_id, sender, data_type, data],
            |row| row.get(0),
        )
    }).await?;
    Ok(id)
}

/// ID of the last record ever appended, 0 if there is none.
pub async fn last_id(db: &Pool) -> anyhow::Result<i64> {
    let size = db.conn(|conn| {
        conn.query_row("SELECT seq FROM sqlite_sequence WHERE name = ?1", [QXCHANGES_TABLE], |row| row.get::<_, i64>(0)).optional()
    }).await?;
    Ok(size.unwrap_or(0))
}

/// Number of records available for reading, trimmed records are not counted.
pub async fn count(db: &Pool) -> anyhow::Result<i64> {
    let count = db.conn(|conn| conn.query_row("SELECT COUNT(*) FROM qxchanges WHERE trimmed IS NULL", [], |row| row.get(0))).await?;
    Ok(count)
}

/// Trims records with ID not greater than `up_to_id`, returns the number of newly trimmed records.
/// Trimmed records are kept, marked by the time of trimming, they are not available for reading anymore.
pub async fn trim(db: &Pool, up_to_id: i64) -> anyhow::Result<i64> {
    let trimmed = chrono::Utc::now().to_rfc3339();
    let count = db.conn(move |conn| {
        conn.execute("UPDATE qxchanges SET trimmed = ?2 WHERE id <= ?1 AND trimmed IS NULL", params![up_to_id, trimmed])
    }).await?;
    Ok(count as i64)
}

/// Trims the record `id` only, returns whether it was available.
pub async fn trim_record(db: &Pool, id: i64) -> anyhow::Result<bool> {
    let trimmed = chrono::Utc::now().to_rfc3339();
    let count = db.conn(move |conn| {
        conn.execute("UPDATE qxchanges SET trimmed = ?2 WHERE id = ?1 AND trimmed IS NULL", params![id, trimmed])
    }).await?;
    Ok(count > 0)
}

/// Up to `count` records with ID greater than `ids_above`, at most [`MAX_READ_RECORDS`].
/// Trimmed records are skipped.
pub(crate) async fn read(db: &Pool, ids_above: i64, count: i64) -> anyhow::Result<Vec<QxChangeUpdate>> {
    let count = count.min(MAX_READ_RECORDS);
    let rows = db.conn(move |conn| {
        let mut stmt = conn.prepare(
            "SELECT id, created, user_id, stage_id, change_id, sender, data_type, data FROM qxchanges
                WHERE id > ?1 AND trimmed IS NULL ORDER BY id LIMIT ?2")?;
        stmt.query_map(params![ids_above, count], |row| Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<i64>>(3)?,
            row.get::<_, Option<i64>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, Option<String>>(7)?,
        )))?.collect::<Result<Vec<_>, _>>()
    }).await?;
    rows.into_iter()
        .map(|(id, created, user_id, stage_id, change_id, sender, data_type, data)| {
            Ok(QxChangeUpdate {
                id,
                created: DateTime::parse_from_rfc3339(&created)
                    .map_err(|err| anyhow!("Feed record {id} has invalid created time {created:?}: {err}"))?,
                user_id,
                stage_id,
                change_id,
                sender,
                data: QxChangeData::from_columns(&data_type, data.as_deref())
                    .map_err(|err| anyhow!("Feed record {id} has invalid {data_type} data: {err}"))?,
            })
        })
        .collect()
}

pub const METH_LAST_ID: &str = "lastId";
pub const METH_COUNT: &str = "count";
pub const METH_READ: &str = "read";
pub const METH_TRIM: &str = "trim";
pub const SIG_LAST_ID_CHNG: &str = "lastIdChng";

pub const LAST_ID_RESULT: &str = "i(0,)";
pub const READ_PARAM: &str = "[i(0,):idsAbove,i(0,):count]|[i(0,):idsAbove]|n";
pub const READ_DEFAULT_COUNT: i64 = 1000;
pub const TRIM_PARAM: &str = "i(0,)";

pub const META_FEED_LAST_ID: MetaMethod = MetaMethod::new_static(
    METH_LAST_ID, Flags::IsGetter.union(Flags::UserIDRequired), AccessLevel::Write, "n", LAST_ID_RESULT,
    &[(SIG_LAST_ID_CHNG, Some(LAST_ID_RESULT))], "",
);
pub const META_FEED_COUNT: MetaMethod = MetaMethod::new_static(
    METH_COUNT, Flags::IsGetter.union(Flags::UserIDRequired), AccessLevel::Write, "n", "i(0,)", &[], "",
);
pub const META_FEED_READ: MetaMethod = MetaMethod::new_static(
    METH_READ, Flags::LargeResultHint.union(Flags::UserIDRequired), AccessLevel::Write, READ_PARAM,
    const_format::concatcp!("[", QxChangeFeedRecord::RPC_TYPE_STR, "]"), &[], "",
);
pub const META_FEED_TRIM: MetaMethod = MetaMethod::new_static(
    METH_TRIM, Flags::UserIDRequired, AccessLevel::Write, TRIM_PARAM, "i", &[], "",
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
        if !param.is_list() {
            return Ok(Self::Read { ids_above: 0, count: READ_DEFAULT_COUNT });
        }
        let (ids_above, count) = match param.as_list().as_slice() {
            [ids_above] => (non_negative("read ids_above", ids_above)?, READ_DEFAULT_COUNT),
            [ids_above, count] => (non_negative("read ids_above", ids_above)?, non_negative("read count", count)?),
            _ => bail!("Invalid {METH_READ} param, list of 1 or 2 items expected, got: {}", param.to_cpon()),
        };
        Ok(Self::Read { ids_above, count })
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
    use crate::rpcvalueext::RpcValueExt;

    fn created() -> DateTime<FixedOffset> {
        DateTime::parse_from_rfc3339("2026-11-30T10:00:00+01:00").unwrap()
    }

    fn late_entry_update(change_id: Option<i64>, late_entry: Option<LateEntry>) -> QxChangeUpdate {
        QxChangeUpdate {
            id: 0,
            created: created(),
            user_id: Some("eve@example.com".into()),
            stage_id: Some(2),
            change_id,
            sender: None,
            data: QxChangeData::LateEntry(late_entry),
        }
    }

    fn read_card_update(card_number: i64) -> QxChangeUpdate {
        QxChangeUpdate { id: 0, created: created(), user_id: None, stage_id: None, change_id: None, sender: None, data: QxChangeData::ReadCard(read_card(card_number)) }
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

    fn read_card(card_number: i64) -> ReadCard {
        ReadCard {
            card_number,
            check_time: None,
            start_time: Some(SiMillis(36_000_000)),
            finish_time: Some(SiMillis(37_000_500)),
            punches: vec![SiPunch { code: 31, time: SiMillis(36_100_250) }, SiPunch { code: 32, time: SiMillis(36_200_000) }],
        }
    }

    #[test]
    fn append_read_and_trim() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let db = open_qefeed_db(&dir.path().join("1/qefeed.sqlite").to_string_lossy()).await.unwrap();
            assert_eq!(last_id(&db).await.unwrap(), 0);
            assert_eq!(count(&db).await.unwrap(), 0);
            assert!(read(&db, 0, 10).await.unwrap().is_empty());

            let updates = [
                late_entry_update(None, Some(new_entry(5))),
                QxChangeUpdate { sender: Some("finish".into()), ..read_card_update(8001234) },
                late_entry_update(Some(7), Some(new_entry(5))),
                late_entry_update(Some(7), None),
            ];
            for (ix, update) in updates.iter().enumerate() {
                assert_eq!(append(&db, update).await.unwrap(), ix as i64 + 1);
            }
            assert_eq!(last_id(&db).await.unwrap(), 4);
            assert_eq!(count(&db).await.unwrap(), 4);

            let read_all = read(&db, 0, 10).await.unwrap();
            let expected: Vec<_> = updates.iter().enumerate().map(|(ix, u)| QxChangeUpdate { id: ix as i64 + 1, ..u.clone() }).collect();
            assert_eq!(read_all, expected);
            assert_eq!(read(&db, 1, 1).await.unwrap(), expected[1..2]);
            assert!(read(&db, 4, 10).await.unwrap().is_empty());

            // a single record can be trimmed, other records stay
            assert!(trim_record(&db, 3).await.unwrap());
            assert!(!trim_record(&db, 3).await.unwrap());
            assert_eq!(read(&db, 0, 10).await.unwrap().iter().map(|u| u.id).collect::<Vec<_>>(), [1, 2, 4]);

            // trimmed records are not available, but the last ID and IDs stay
            assert_eq!(trim(&db, 2).await.unwrap(), 2);
            assert_eq!(trim(&db, 2).await.unwrap(), 0);
            assert_eq!(count(&db).await.unwrap(), 1);
            assert_eq!(read(&db, 0, 10).await.unwrap(), expected[3..]);
            assert_eq!(trim(&db, 4).await.unwrap(), 1);
            assert_eq!(last_id(&db).await.unwrap(), 4);
            assert_eq!(count(&db).await.unwrap(), 0);
            // trimmed records are kept as a backup
            let trimmed = db.conn(|conn| conn.query_row("SELECT COUNT(*) FROM qxchanges WHERE trimmed IS NOT NULL", [], |row| row.get::<_, i64>(0))).await.unwrap();
            assert_eq!(trimmed, 4);
            assert_eq!(append(&db, &updates[0]).await.unwrap(), 5);
            db.close().await.unwrap();

            // reopened DB keeps the records
            let db = open_qefeed_db(&dir.path().join("1/qefeed.sqlite").to_string_lossy()).await.unwrap();
            assert_eq!(last_id(&db).await.unwrap(), 5);
            assert_eq!(read(&db, 0, 10).await.unwrap().len(), 1);
        });
    }

    #[test]
    fn late_entries_are_migrated_to_qxchanges() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("qefeed.sqlite");
            {
                let mut conn = async_sqlite::rusqlite::Connection::open(&file).unwrap();
                Migrations::from_slice(&MIGRATION_ARRAY[..1]).to_latest(&mut conn).unwrap();
                let late_entry = serde_json::to_string(&new_entry(5)).unwrap();
                for (change_id, late_entry) in [(None, Some(&late_entry)), (Some(7), Some(&late_entry)), (Some(7), None), (None, Some(&late_entry))] {
                    conn.execute(
                        "INSERT INTO lateentries (created, user_id, stage_id, change_id, late_entry) VALUES (?1, 'eve@example.com', 2, ?2, ?3)",
                        params![created().to_rfc3339(), change_id, late_entry],
                    ).unwrap();
                }
                // the last records were consumed, their IDs must not be reused
                conn.execute("DELETE FROM lateentries WHERE id IN (1, 4)", []).unwrap();
            }
            let db = open_qefeed_db(&file.to_string_lossy()).await.unwrap();
            assert_eq!(last_id(&db).await.unwrap(), 4);
            let expected = [
                QxChangeUpdate { id: 2, ..late_entry_update(Some(7), Some(new_entry(5))) },
                QxChangeUpdate { id: 3, ..late_entry_update(Some(7), None) },
            ];
            assert_eq!(read(&db, 0, 10).await.unwrap(), expected);
            assert_eq!(append(&db, &read_card_update(1)).await.unwrap(), 5);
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
        assert_eq!(op(METH_READ, "[1]").unwrap(), FeedOp::Read { ids_above: 1, count: READ_DEFAULT_COUNT });
        assert_eq!(op(METH_READ, "").unwrap(), FeedOp::Read { ids_above: 0, count: READ_DEFAULT_COUNT });
        assert_eq!(op(METH_TRIM, "3").unwrap(), FeedOp::Trim { up_to_id: 3 });
        for (method, param) in [(METH_READ, "[]"), (METH_READ, "[1,2,3]"), (METH_READ, "[-1]"), (METH_READ, "[-1,2]"), (METH_READ, "[1,-2]"), (METH_TRIM, ""), (METH_TRIM, "-1")] {
            assert!(op(method, param).is_err(), "{method} {param}");
        }
        assert!(FeedOp::from_request("write", &RpcValue::null()).is_none());
    }

    #[test]
    fn rpc_type() {
        assert_eq!(ReadCard::RPC_TYPE_STR, "{i:cardNumber,i|n:checkTime,i|n:startTime,i|n:finishTime,[{i:code,i:time}]:punches}");
        assert_eq!(read_card(1).to_rpcvalue().to_cpon(), r#"{"cardNumber":1,"checkTime":null,"finishTime":37000500,"punches":[{"code":31,"time":36100250},{"code":32,"time":36200000}],"startTime":36000000}"#);
        // missing time is None
        let card = ReadCard::try_from_rpcvalue(&RpcValue::from_cpon(r#"{"cardNumber":1,"startTime":5,"punches":[]}"#).unwrap()).unwrap();
        assert_eq!((card.check_time, card.start_time, card.finish_time), (None, Some(SiMillis(5)), None));
        assert_eq!(
            QxChangeFeedRecord::RPC_TYPE_STR,
            const_format::concatcp!("{i:id,t:created,s|n:user_id,i|n:stage_id,i|n:change_id,s|n:sender,s:data_type,", LateEntry::RPC_TYPE_STR, "|", ReadCard::RPC_TYPE_STR, "|n:data}"),
        );
        let record = QxChangeFeedRecord::from(QxChangeUpdate { id: 1, ..read_card_update(1) }).to_rpcvalue();
        assert_eq!(record.as_map()["data_type"].as_str(), DATA_TYPE_READ_CARD);
        assert_eq!(record.as_map()["data"], read_card(1).to_rpcvalue());
        let record = QxChangeFeedRecord::from(late_entry_update(Some(7), None)).to_rpcvalue();
        assert_eq!(record.as_map()["data_type"].as_str(), DATA_TYPE_LATE_ENTRY);
        assert!(record.as_map()["data"].is_null());
    }

    #[test]
    fn read_card_times_are_times_of_day() {
        read_card(1).validate().unwrap();
        ReadCard { start_time: Some(SiMillis(MAX_DAY_TIME_MS - 1)), ..read_card(1) }.validate().unwrap();
        assert!(ReadCard { start_time: Some(SiMillis(MAX_DAY_TIME_MS)), ..read_card(1) }.validate().is_err());
        assert!(ReadCard { punches: vec![SiPunch { code: 31, time: SiMillis(MAX_DAY_TIME_MS) }], ..read_card(1) }.validate().is_err());
    }

    #[test]
    fn unknown_data_type_is_an_error() {
        assert!(QxChangeData::from_columns("Foo", None).is_err());
        assert!(QxChangeData::from_columns(DATA_TYPE_READ_CARD, None).is_err());
    }
}
