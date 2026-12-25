//! Lifetime of the event DB snapshots served by the `eventctl/<event_id>/pullDb` file nodes.
//!
//! An event has a single snapshot file. It lives until nobody uses it for [`SNAPSHOT_IDLE_TIMEOUT`],
//! so clients downloading at the same time share it. Every new snapshot has a higher generation number,
//! a client can tell by it that the file it was downloading has been replaced.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail};
use log::warn;
use smol::lock::{MutexGuard, RwLock, RwLockReadGuard};

use crate::state::{EventId, lock};

/// A snapshot not used for this long is expired.
pub(crate) const SNAPSHOT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct Snapshot {
    /// Could be generated from the event ID, stored to keep this module independent of the file naming
    pub file: String,
    pub generation: i64,
    /// When the copying of the DB has started, all the earlier changes are included
    created: Instant,
    last_used: Mutex<Instant>,
}

impl Snapshot {
    pub fn age(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.created)
    }

    fn is_expired(&self, now: Instant) -> bool {
        now.saturating_duration_since(*lock(&self.last_used)) >= SNAPSHOT_IDLE_TIMEOUT
    }

    /// Postpones the expiration, false when the snapshot is expired already.
    fn touch(&self, now: Instant) -> bool {
        if self.is_expired(now) {
            return false;
        }
        *lock(&self.last_used) = now;
        true
    }

    fn delete_file(self) {
        if let Err(err) = std::fs::remove_file(&self.file)
            // it is deleted with the event directory
            && err.kind() != std::io::ErrorKind::NotFound {
            warn!("Failed to delete event DB snapshot {}: {err}", self.file);
        }
    }
}

/// Place for the snapshot of an event, it outlives the snapshots replaced in it.
#[derive(Default)]
pub(crate) struct SnapshotSlot {
    /// Generation of the last created snapshot. Held while a snapshot is being created,
    /// take it before the lifecycle lock.
    last_generation: smol::lock::Mutex<i64>,
    /// Locked for writing just to replace or delete the file, so it does not change under a running read.
    snapshot: RwLock<Option<Snapshot>>,
}

impl SnapshotSlot {
    /// Only one snapshot is created at a time, others wait and can use it then.
    /// The result is to be passed to [`Self::install`].
    pub async fn lock_create(&self) -> MutexGuard<'_, i64> {
        self.last_generation.lock().await
    }

    /// Generation of the snapshot, unless there is none or it is expired. Its expiration is postponed.
    pub async fn generation(&self, now: Instant) -> Option<i64> {
        self.snapshot.read().await.as_ref().filter(|s| s.touch(now)).map(|s| s.generation)
    }

    /// Moves `new_file` to `file` and makes it the next generation of the snapshot, @returns the generation.
    /// `last_generation` comes from [`Self::lock_create`].
    pub async fn install(&self, last_generation: &mut i64, new_file: &str, file: String, created: Instant) -> anyhow::Result<i64> {
        let mut snapshot = self.snapshot.write().await;
        std::fs::rename(new_file, &file)?;
        // Based on time, so the numbers are not repeated after restart
        let generation = (*last_generation + 1).max(chrono::Utc::now().timestamp());
        *last_generation = generation;
        *snapshot = Some(Snapshot { file, generation, created, last_used: Mutex::new(Instant::now()) });
        Ok(generation)
    }

    /// The snapshot to be read, it cannot be replaced nor deleted while the result is held.
    /// Its expiration is postponed. Fails when it is not of the expected `generation`.
    pub async fn read(&self, now: Instant, generation: Option<i64>) -> anyhow::Result<SnapshotGuard<'_>> {
        let guard = self.snapshot.read().await;
        let snapshot = guard.as_ref()
            .ok_or_else(|| anyhow!("Event DB snapshot does not exist or has expired, create a new one first"))?;
        if let Some(generation) = generation && generation != snapshot.generation {
            bail!("Event DB snapshot generation {generation} was replaced by {}, download it again", snapshot.generation);
        }
        if !snapshot.touch(now) {
            bail!("Event DB snapshot has expired, create a new one first");
        }
        Ok(SnapshotGuard(guard))
    }

    /// Deletes the snapshot when the event DB was replaced, including one being created from the old DB.
    /// Do not call it while holding the lifecycle lock.
    pub async fn invalidate(&self) {
        let _create = self.lock_create().await;
        if let Some(snapshot) = self.snapshot.write().await.take() {
            snapshot.delete_file();
        }
    }

    async fn remove_expired(&self, now: Instant) {
        let mut snapshot = self.snapshot.write().await;
        if let Some(expired) = snapshot.take_if(|s| s.is_expired(now)) {
            expired.delete_file();
        }
    }
}

pub(crate) struct SnapshotGuard<'a>(RwLockReadGuard<'a, Option<Snapshot>>);

impl std::ops::Deref for SnapshotGuard<'_> {
    type Target = Snapshot;

    fn deref(&self) -> &Snapshot {
        self.0.as_ref().expect("checked when the guard was created")
    }
}

#[derive(Default)]
pub(crate) struct DbSnapshots(Mutex<BTreeMap<EventId, Arc<SnapshotSlot>>>);

impl DbSnapshots {
    pub fn event(&self, event_id: EventId) -> Arc<SnapshotSlot> {
        lock(&self.0).entry(event_id).or_default().clone()
    }

    /// Frees the disk space only, an expired snapshot is never served.
    pub async fn remove_expired(&self, now: Instant) {
        let events: Vec<_> = lock(&self.0).values().cloned().collect();
        for event in events {
            event.remove_expired(now).await;
        }
    }
}

/// Deletes the snapshot files left in the event directories by the previous run,
/// `prefix` is the common beginning of their names.
pub(crate) fn remove_stale_snapshot_files(data_dir: &Path, prefix: &str) {
    let Ok(event_dirs) = std::fs::read_dir(data_dir) else { return };
    let files = event_dirs.flatten()
        .filter_map(|dir| std::fs::read_dir(dir.path()).ok())
        .flat_map(|files| files.flatten());
    for file in files {
        if file.file_name().to_string_lossy().starts_with(prefix)
            && let Err(err) = std::fs::remove_file(file.path()) {
                warn!("Failed to delete stale event DB snapshot {:?}: {err}", file.path());
            }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn install(event: &SnapshotSlot, dir: &tempfile::TempDir) -> i64 {
        let new_file = dir.path().join("new").to_string_lossy().into_owned();
        std::fs::write(&new_file, b"data").unwrap();
        let mut last_generation = event.lock_create().await;
        event.install(&mut last_generation, &new_file, dir.path().join("snapshot").to_string_lossy().into_owned(), Instant::now()).await.unwrap()
    }

    #[test]
    fn usage_postpones_expiration() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let snapshots = DbSnapshots::default();
            let event = snapshots.event(1);
            let file = dir.path().join("snapshot");
            assert_eq!(event.generation(Instant::now()).await, None);

            let generation = install(&event, &dir).await;
            let start = Instant::now();
            let secs = Duration::from_secs;
            assert_eq!(event.generation(start + secs(29)).await, Some(generation));
            assert!(event.read(start + secs(58), None).await.is_ok());
            snapshots.remove_expired(start + secs(87)).await;
            assert!(file.exists());

            // expired, even though the file was not deleted yet
            assert_eq!(event.generation(start + secs(88)).await, None);
            assert!(event.read(start + secs(88), Some(generation)).await.is_err());
            assert!(file.exists());
            snapshots.remove_expired(start + secs(88)).await;
            assert!(!file.exists());
        });
    }

    #[test]
    fn read_of_replaced_generation_fails() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let event = SnapshotSlot::default();
            let old = install(&event, &dir).await;
            event.invalidate().await;
            assert!(event.read(Instant::now(), Some(old)).await.is_err());

            let new = install(&event, &dir).await;
            assert!(new > old);
            assert!(event.read(Instant::now(), Some(old)).await.is_err());
            assert_eq!(event.read(Instant::now(), Some(new)).await.unwrap().generation, new);
            assert_eq!(event.read(Instant::now(), None).await.unwrap().generation, new);
        });
    }

    #[test]
    fn stale_snapshot_files_are_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let event_dir = dir.path().join("1");
        std::fs::create_dir(&event_dir).unwrap();
        for name in ["event.qbe", "event.qbe.pushdb", "event.qbe.pulldb", "event.qbe.pulldb.tmp-1a"] {
            std::fs::write(event_dir.join(name), b"data").unwrap();
        }
        remove_stale_snapshot_files(dir.path(), "event.qbe.pulldb");
        let mut names: Vec<_> = std::fs::read_dir(&event_dir).unwrap().map(|f| f.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        assert_eq!(names, ["event.qbe", "event.qbe.pushdb"]);
    }
}
