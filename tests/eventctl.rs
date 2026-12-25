//! eventctl node endpoint tests

mod common;

use std::io::{Read, Write};
use async_sqlite::rusqlite::Connection;
use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use sha1::{Digest, Sha1};
use shvproto::RpcValue;
use shvrpc::{RpcMessage, RpcMessageMetaTags};
use shvrpc::metamethod::AccessLevel;

use common::{TestClient, assert_permission_denied, create_event, create_event_with_own_db, data_dir, request, reserve_event_with_own_db};
use qxeventd::{FileStat, QX_API_TOKEN};

const SHA1_123456789: [u8; 20] = [
    0xf7, 0xc3, 0xbc, 0x1d, 0x80, 0x8e, 0x04, 0x73, 0x2a, 0xdf,
    0x67, 0x99, 0x65, 0xcc, 0xc3, 0x4c, 0xa7, 0xae, 0x34, 0x41,
];

/// Latest event DB `db.version`, a pushed DB with this version is not migrated.
const LATEST_EVENT_DB_VERSION: i64 = 31300;

/// Minimal event DB `config` table with the latest `db.version`.
fn minimal_config_sql() -> String {
    format!("CREATE TABLE config (id TEXT PRIMARY KEY, cvalue TEXT); INSERT INTO config (id, cvalue) VALUES ('db.version', '{LATEST_EVENT_DB_VERSION}');")
}

fn compress(data: &[u8]) -> Vec<u8> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn decompress(data: &[u8]) -> Vec<u8> {
    let mut decompressed = Vec::new();
    ZlibDecoder::new(data).read_to_end(&mut decompressed).unwrap();
    decompressed
}

fn with_api_token(rq: RpcMessage, api_token: &str) -> RpcMessage {
    let mut meta = rq.meta().clone();
    meta.insert(QX_API_TOKEN, api_token.into());
    RpcMessage::from_meta(meta).with_param(rq.param().cloned())
}

/// Store event DB file directly, pushDb commit accepts valid databases only
fn write_event_db(event_id: i64, data: &[u8]) {
    let dir = format!("{}/{event_id}", data_dir());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/event.qbe"), data).unwrap();
}

/// Open event DB image in a temporary file, to check its content or to modify it
fn with_event_db_image<T>(data: &[u8], f: impl FnOnce(&Connection) -> T) -> (T, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("event.qbe");
    std::fs::write(&path, data).unwrap();
    let conn = Connection::open(&path).unwrap();
    let result = f(&conn);
    conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
    drop(conn);
    (result, std::fs::read(&path).unwrap())
}

/// Commit must not leave the decompressed upload or its SQLite journal files behind
fn assert_no_commit_tmp_files(event_id: i64) {
    let leftovers: Vec<_> = std::fs::read_dir(format!("{}/{event_id}", data_dir())).unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".inflate-tmp-"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

fn read_config(conn: &Connection, key: &str) -> String {
    conn.query_row("SELECT cvalue FROM config WHERE id = ?1", [key], |row| row.get(0)).unwrap()
}

#[test]
fn eventctl_ls_and_dir() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), "[]");
        let res = client.call(request("eventctl", "dir", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""createEvent""#), "{}", res.to_cpon());
    });
}

#[test]
fn create_event_and_read_api_token_by_owner_only() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        assert_eq!(event_id, 1);
        assert_eq!(api_token.len(), 10);

        // Read access is enough
        assert_eq!(read_api_token(&mut client, event_id, "fanda").await.as_ref(), Some(&api_token));

        // super user can read it too
        let event_record_rq = |user, access| request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), user, access);
        let res = client.call(event_record_rq("admin", AccessLevel::Service)).await.unwrap();
        assert_eq!(res.as_map()["api_token"].as_str(), api_token);

        // stranger with valid api token is, with an invalid one is not
        let res = client.call(with_api_token(event_record_rq("eve", AccessLevel::Read), &api_token)).await.unwrap();
        assert_eq!(res.as_map()["api_token"].as_str(), api_token);
        let res = client.call(with_api_token(event_record_rq("eve", AccessLevel::Read), "invalid")).await.unwrap();
        assert!(!res.as_map().contains_key("api_token"), "{res}");

        // a stranger with Read access can read the event record, it does not contain the API token
        let res = event_record(&mut client, event_id, "eve").await.expect("stranger can read event record");
        assert_eq!(res.as_map()["id"].as_int(), event_id);
        assert_eq!(res.as_map()["owner"].as_str(), "fanda");
        assert!(!res.as_map().contains_key("api_token"), "{res}");
    });
}

async fn update_event_record(client: &mut TestClient, event_id: i64, change: &str, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request("eventctl", "updateEventRecord", &format!(r#"{{"event_id":{event_id},"change":{change}}}"#), user, AccessLevel::Write)).await
}

async fn event_record(client: &mut TestClient, event_id: i64, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), user, AccessLevel::Read)).await
}

/// API token in the event record, `None` when the user is not allowed to read it
async fn read_api_token(client: &mut TestClient, event_id: i64, user: &str) -> Option<String> {
    let record = event_record(client, event_id, user).await.expect("everybody can read event record");
    record.as_map().get("api_token").map(|token| token.as_str().to_string())
}

const MEMBERS: &str = r#"{"members":{"olga":"Organizer"}}"#;

#[test]
fn organizer_member_cannot_read_api_token() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{MEMBERS}}}"#), "fanda").await.expect("owner sets members");

        assert_eq!(read_api_token(&mut client, event_id, "olga").await, None);
        // a banned user cannot read it even with the valid token
        update_event_record(&mut client, event_id, r#"{"config":{"members":{"eve":"Banned"}}}"#, "fanda").await.expect("owner sets members");
        let rq = request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), "eve", AccessLevel::Read);
        let res = client.call(with_api_token(rq, &api_token)).await.unwrap();
        assert!(!res.as_map().contains_key("api_token"), "{res}");
    });
}

#[test]
fn only_owner_can_edit_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        update_event_record(&mut client, event_id, &format!(r#"{{"name":"Cup","config":{MEMBERS}}}"#), "fanda").await.expect("owner edits event");

        // neither an organizer member, nor the API token holder, nor a stranger can edit any field
        for change in [r#"{"name":"Spring Cup"}"#, r#"{"owner":"olga"}"#, r#"{"config":{"members":{}}}"#] {
            assert_permission_denied(update_event_record(&mut client, event_id, change, "olga").await);
            assert_permission_denied(update_event_record(&mut client, event_id, change, "eve").await);
        }
        let rq = request("eventctl", "updateEventRecord", &format!(r#"{{"event_id":{event_id},"change":{{"name":"Spring Cup"}}}}"#), "eve", AccessLevel::Write);
        assert_permission_denied(client.call(with_api_token(rq, &api_token)).await);
        let set_db_mode = |user: &str| request(&format!("eventctl/{event_id}"), "setEventDbMode", r#""ReadOnly""#, user, AccessLevel::Write);
        assert_permission_denied(client.call(set_db_mode("olga")).await);
        // neither is one with invalid api token, the method is not even resolved then
        client.call(with_api_token(set_db_mode("eve"), "invalid")).await.expect_err("invalid api token cannot set DB mode");

        let res = event_record(&mut client, event_id, "fanda").await.unwrap();
        assert_eq!(res.as_map()["name"].as_str(), "Cup");
        assert_eq!(res.as_map()["db_mode"].as_str(), "Master");

        // the API token holder (QuickEvent) can change the DB mode
        client.call(with_api_token(set_db_mode("qe"), &api_token)).await.expect("API token holder sets DB mode");
        let res = event_record(&mut client, event_id, "fanda").await.unwrap();
        assert_eq!(res.as_map()["db_mode"].as_str(), "ReadOnly");

        // admin can edit
        let rq = request("eventctl", "updateEventRecord", &format!(r#"{{"event_id":{event_id},"change":{{"name":"Admin Cup"}}}}"#), "admin", AccessLevel::Service);
        client.call(rq).await.expect("admin edits event");

        // owner can hand the event over, then they are an ordinary user
        update_event_record(&mut client, event_id, r#"{"owner":"olga"}"#, "fanda").await.expect("owner changes owner");
        assert_permission_denied(update_event_record(&mut client, event_id, r#"{"owner":"fanda"}"#, "fanda").await);
        update_event_record(&mut client, event_id, r#"{"name":"Olga Cup"}"#, "olga").await.expect("new owner edits event");
    });
}

#[test]
fn only_owner_can_delete_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{MEMBERS}}}"#), "fanda").await.expect("owner sets members");
        let delete = |user: &str, access: AccessLevel| request("eventctl", "deleteEvent", &format!(r#"{{"event_id":{event_id}}}"#), user, access);

        // the API token is not enough, neither is the Config access level
        assert_permission_denied(client.call(with_api_token(delete("eve", AccessLevel::Write), &api_token)).await);
        assert_permission_denied(client.call(delete("eve", AccessLevel::Config)).await);
        assert_permission_denied(client.call(delete("olga", AccessLevel::Write)).await);
        assert_permission_denied(client.call(delete("eve", AccessLevel::Write)).await);
        for param in ["", "1", r#""foo""#, "[1]", "{}", r#"{"event_id":"foo"}"#] {
            assert_error_contains(client.call(request("eventctl", "deleteEvent", param, "fanda", AccessLevel::Write)).await, "event_id");
        }
        // admin can
        let res = client.call(delete("admin", AccessLevel::Service)).await.expect("admin deletes event");
        assert_eq!(res, RpcValue::from(true));
    });
}

#[test]
fn open_event_returns_event_id_and_mount_point() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        let expected = format!(r#"{{"event_id":{event_id},"mount_point":"test/qx/qxeventd/eventctl/{event_id}"}}"#);

        let res = client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(res.to_cpon(), expected);

        let res = client.call(with_api_token(request("eventctl", "openEventApiToken", "", "eve", AccessLevel::Read), &api_token)).await.unwrap();
        assert_eq!(res.to_cpon(), expected);

        // the token is accepted in the meta-data only
        let param = format!(r#"{{"api_token":"{api_token}"}}"#);
        assert_error_contains(client.call(request("eventctl", "openEventApiToken", &param, "eve", AccessLevel::Read)).await, "qx_api_token");
        client.call(with_api_token(request("eventctl", "openEventApiToken", "", "eve", AccessLevel::Read), "invalid")).await.expect_err("invalid token");
    });
}

/// `isOpenChng` signal params collected by the client, the collected signals are cleared
fn take_is_open_chng_signals(client: &mut TestClient, event_id: i64) -> Vec<String> {
    std::mem::take(&mut client.signals).into_iter()
        .filter(|sig| sig.method() == Some("isOpenChng"))
        .inspect(|sig| assert!(sig.shv_path().unwrap_or_default().ends_with(&format!("eventctl/{event_id}")), "{sig}"))
        .map(|sig| sig.param().map(RpcValue::to_cpon).unwrap_or_default())
        .collect()
}

async fn is_open(client: &mut TestClient, event_id: i64) -> bool {
    client.call(request(&format!("eventctl/{event_id}"), "isOpen", "", "fanda", AccessLevel::Read)).await
        .unwrap().as_bool()
}

#[test]
fn open_and_close_event_emit_is_open_chng() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        assert!(!is_open(&mut client, event_id).await);
        client.signals.clear();

        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(take_is_open_chng_signals(&mut client, event_id), vec!["true".to_string()]);
        assert!(is_open(&mut client, event_id).await);

        // already open event does not emit the signal again
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert!(take_is_open_chng_signals(&mut client, event_id).is_empty());

        client.call(request(&format!("eventctl/{event_id}"), "close", "", "fanda", AccessLevel::Write)).await.unwrap();
        assert_eq!(take_is_open_chng_signals(&mut client, event_id), vec!["false".to_string()]);
        assert!(!is_open(&mut client, event_id).await);

        // closing a closed event does not emit the signal
        client.call(request(&format!("eventctl/{event_id}"), "close", "", "fanda", AccessLevel::Write)).await.unwrap();
        assert!(take_is_open_chng_signals(&mut client, event_id).is_empty());
    });
}

#[test]
fn created_event_is_owned_by_caller() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let create = |owner: &str, user: &str, access: AccessLevel| request("eventctl", "createEvent", &format!(r#"{{"owner":"{owner}"}}"#), user, access);
        let owner_of = async |client: &mut TestClient, event_id: i64| client.call(request("eventctl", "listEvents", "", "eve", AccessLevel::Read)).await.unwrap()
            .as_list().iter().find(|e| e.as_map()["id"].as_int() == event_id).unwrap().as_map()["owner"].as_str().to_string();

        // somebody else as owner is ignored
        let event_id = client.call(create("fanda", "eve", AccessLevel::Write)).await.unwrap().as_map()["event_id"].as_int();
        assert_eq!(owner_of(&mut client, event_id).await, "eve");

        // admin can create an event for somebody else
        let event_id = client.call(create("fanda", "admin", AccessLevel::Service)).await.unwrap().as_map()["event_id"].as_int();
        assert_eq!(owner_of(&mut client, event_id).await, "fanda");
    });
}

#[test]
fn only_owner_or_api_token_holder_can_close_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event_with_own_db(&mut client, "fanda").await;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{MEMBERS}}}"#), "fanda").await.unwrap();
        let open = request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "eve", AccessLevel::Read);
        let close = |user: &str| request(&format!("eventctl/{event_id}"), "close", "", user, AccessLevel::Write);

        client.call(open.clone()).await.unwrap();
        assert_permission_denied(client.call(close("eve")).await);
        assert_permission_denied(client.call(close("olga")).await);
        assert!(is_open(&mut client, event_id).await);

        client.call(close("fanda")).await.expect("owner closes");
        assert!(!is_open(&mut client, event_id).await);
        client.call(open.clone()).await.unwrap();
        client.call(with_api_token(close("eve"), &api_token)).await.expect("API token holder closes");
        assert!(!is_open(&mut client, event_id).await);
    });
}

#[test]
fn delete_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event(&mut client, "fanda").await;
        let res = client.call(request("eventctl", "deleteEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Write)).await.unwrap();
        assert_eq!(res, RpcValue::from(true));
        let res = client.call(request("eventctl", "listEvents", "", "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(res.to_cpon(), "[]");
    });
}

/// A client deletes the event it created for an import which failed
#[test]
fn delete_event_after_failed_push_removes_its_directory() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        let dir = format!("{}/{event_id}", data_dir());
        let data = b"not a database";
        push_db_call(&mut client, event_id, "write", chunk(0, &compress(data))).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(data)).await.expect_err("not a database");
        assert!(std::fs::exists(&dir).unwrap());

        client.call(request("eventctl", "deleteEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Write)).await.unwrap();
        assert!(!std::fs::exists(&dir).unwrap());
    });
}

#[test]
fn delete_open_event_removes_its_directory() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        // creates the snapshot file too
        pull_event_db(&mut client, event_id).await;
        let dir = format!("{}/{event_id}", data_dir());
        assert!(std::fs::exists(format!("{dir}/event.qbe")).unwrap());

        client.call(request("eventctl", "deleteEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Write)).await.unwrap();
        assert!(!std::fs::exists(&dir).unwrap());
        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), "[]");
    });
}

#[test]
fn list_events_returns_typed_items() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event(&mut client, "fanda").await;
        let res = client.call(request("eventctl", "listEvents", "", "fanda", AccessLevel::Read)).await.unwrap();
        let events = res.as_list();
        assert_eq!(events.len(), 1, "{}", res.to_cpon());
        let event = events[0].as_map();
        assert_eq!(event["id"].as_int(), event_id);
        assert_eq!(event["owner"].as_str(), "fanda");
        assert_eq!(event["stage_count"].as_int(), 1);
        assert_eq!(event["db_mode"].as_str(), "Master");
        assert!(chrono::NaiveDate::parse_from_str(event["date"].as_str(), "%Y-%m-%d").is_ok(), "{}", res.to_cpon());
        assert_eq!(event["time"].as_str(), "00:00:00", "{}", res.to_cpon());
        assert!(!event.contains_key("api_token"));
    });
}

fn push_db_request(event_id: i64, method: &str, param: RpcValue, user: &str, access: AccessLevel) -> RpcMessage {
    let param = if param.is_null() { None } else { Some(param) };
    request(&format!("eventctl/{event_id}/pushDb"), method, "", user, access).with_param(param)
}

async fn push_db_call(client: &mut TestClient, event_id: i64, method: &str, param: RpcValue) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(push_db_request(event_id, method, param, "fanda", AccessLevel::Write)).await
}

async fn push_db_stat(client: &mut TestClient, event_id: i64) -> FileStat {
    FileStat::try_from(&push_db_call(client, event_id, "stat", RpcValue::null()).await.unwrap()).unwrap()
}

/// Maximal size of the data accepted by a single pushDb write or append, as reported by stat
async fn push_db_max_write(client: &mut TestClient, event_id: i64) -> usize {
    push_db_stat(client, event_id).await.max_write as usize
}

fn chunk(offset: i64, data: &[u8]) -> RpcValue {
    vec![RpcValue::from(offset), RpcValue::from(data)].into()
}

fn cpon(cpon: &str) -> RpcValue {
    RpcValue::from_cpon(cpon).unwrap()
}

/// Param of the pushDb commit method for an upload of `data`
fn sha1_of(data: &[u8]) -> RpcValue {
    RpcValue::from(&Sha1::digest(data).to_vec()[..])
}

#[test]
fn push_db_node_ls_and_dir() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;

        let res = client.call(request(&format!("eventctl/{event_id}"), "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""pushDb""#), "{}", res.to_cpon());

        let path = format!("eventctl/{event_id}/pushDb");
        let res = client.call(request(&path, "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), "[]");
        let res = client.call(request(&path, "dir", "", "fanda", AccessLevel::Browse)).await.unwrap().to_cpon();
        for method in ["stat", "size", "crc", "sha1", "read", "write", "truncate", "append", "commit"] {
            assert!(res.contains(&format!(r#""{method}""#)), "{method}: {res}");
        }
    });
}

#[test]
fn push_db_upload_in_chunks_and_commit() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");

        // nothing uploaded yet
        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), 0);

        push_db_call(&mut client, event_id, "write", chunk(0, b"1234")).await.unwrap();
        push_db_call(&mut client, event_id, "append", RpcValue::from(&b"56789"[..])).await.unwrap();
        // overwrite does not change the rest of the file
        push_db_call(&mut client, event_id, "write", chunk(1, b"2")).await.unwrap();

        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), 9);
        let stat = push_db_stat(&mut client, event_id).await;
        assert_eq!(stat.file_type, 0);
        assert_eq!(stat.size, 9);
        assert!(stat.mod_time.is_some());
        assert_eq!(push_db_call(&mut client, event_id, "crc", RpcValue::null()).await.unwrap().to_cpon(), "3421780262u");
        assert_eq!(push_db_call(&mut client, event_id, "sha1", RpcValue::null()).await.unwrap().as_blob(), SHA1_123456789);
        assert_eq!(push_db_call(&mut client, event_id, "read", cpon("[7,100]")).await.unwrap().as_blob(), b"89");
        assert_eq!(push_db_call(&mut client, event_id, "read", cpon("[100,1]")).await.unwrap().as_blob(), b"");

        // upload does not affect the database until commit
        assert_eq!(pull_event_db(&mut client, event_id).await, b"old");

        push_db_call(&mut client, event_id, "truncate", cpon("0")).await.unwrap();
        let ((), db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("CREATE TABLE t (id INTEGER); {}", minimal_config_sql())).unwrap();
        });
        for data in compress(&db_image).chunks(4) {
            push_db_call(&mut client, event_id, "append", RpcValue::from(data)).await.unwrap();
        }
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();
        assert_eq!(pull_event_db(&mut client, event_id).await, db_image);
        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), 0);
        assert_no_commit_tmp_files(event_id);
    });
}

#[test]
fn push_db_commit_rejects_invalid_compressed_data() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        let snapshot = pull_event_db(&mut client, event_id).await;

        let compressed = compress(&snapshot);
        let truncated = &compressed[..compressed.len() / 2];
        for data in [&b"not compressed"[..], truncated] {
            push_db_call(&mut client, event_id, "truncate", cpon("0")).await.unwrap();
            push_db_call(&mut client, event_id, "append", RpcValue::from(data)).await.unwrap();
            push_db_call(&mut client, event_id, "commit", sha1_of(&snapshot)).await.expect_err("invalid data");
            assert_no_commit_tmp_files(event_id);

            // upload is kept, running event is not interrupted
            assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), data.len() as i64);
            let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
            assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
            let (event_name, _) = with_event_db_image(&pull_event_db(&mut client, event_id).await, |conn| read_config(conn, "event.name"));
            let (expected_name, _) = with_event_db_image(&snapshot, |conn| read_config(conn, "event.name"));
            assert_eq!(event_name, expected_name);
        }
    });
}

#[test]
fn push_db_commit_wal_mode_database() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");

        let ((), mut db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("CREATE TABLE t (id INTEGER); {}", minimal_config_sql())).unwrap();
        });
        // file format read and write versions of a WAL mode database
        db_image[18] = 2;
        db_image[19] = 2;
        push_db_call(&mut client, event_id, "write", chunk(0, &compress(&db_image))).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();
        assert_no_commit_tmp_files(event_id);

        // installed in rollback journal mode, so no changes can be left in a WAL file
        let installed = pull_event_db(&mut client, event_id).await;
        assert_eq!(&installed[18..20], &[1, 1]);
        let (rows, _) = with_event_db_image(&installed, |conn| {
            conn.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0)).unwrap()
        });
        assert_eq!(rows, 0);
    });
}

#[test]
fn push_db_commit_rejects_sha1_mismatch() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        let snapshot = pull_event_db(&mut client, event_id).await;
        let ((), modified) = with_event_db_image(&snapshot, |conn| {
            conn.execute("UPDATE config SET cvalue = 'pushed' WHERE id = 'event.name'", []).unwrap();
        });
        let compressed = compress(&modified);
        for data in compressed.chunks(push_db_max_write(&mut client, event_id).await) {
            push_db_call(&mut client, event_id, "append", RpcValue::from(data)).await.unwrap();
        }

        // SHA-1 of the compressed data is not accepted, it has to be the one of the original data
        for sha1 in [sha1_of(&snapshot), sha1_of(&compressed)] {
            let err = push_db_call(&mut client, event_id, "commit", sha1).await.expect_err("SHA-1 mismatch");
            assert!(err.to_string().contains("SHA-1"), "{err}");
            assert_no_commit_tmp_files(event_id);

            // upload is kept, running event is not interrupted
            assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), compressed.len() as i64);
            let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
            assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
            assert_eq!(pull_event_db(&mut client, event_id).await, snapshot);
        }

        // upload can be committed with the correct SHA-1 then
        push_db_call(&mut client, event_id, "commit", sha1_of(&modified)).await.unwrap();
        let (event_name, _) = with_event_db_image(&pull_event_db(&mut client, event_id).await, |conn| read_config(conn, "event.name"));
        assert_eq!(event_name, "pushed");
    });
}

#[test]
fn push_db_commit_requires_sha1_param() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");
        push_db_call(&mut client, event_id, "append", RpcValue::from(&compress(b"new")[..])).await.unwrap();

        for param in [RpcValue::null(), cpon("1"), RpcValue::from(&b"short"[..])] {
            push_db_call(&mut client, event_id, "commit", param).await.expect_err("invalid SHA-1 param");
        }
        assert_eq!(pull_event_db(&mut client, event_id).await, b"old");
    });
}

#[test]
fn push_db_truncate_restarts_upload() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;

        push_db_call(&mut client, event_id, "append", RpcValue::from(&b"abandoned upload"[..])).await.unwrap();
        push_db_call(&mut client, event_id, "truncate", cpon("0")).await.unwrap();
        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), 0);
        push_db_call(&mut client, event_id, "truncate", cpon("3")).await.unwrap();
        assert_eq!(push_db_call(&mut client, event_id, "read", cpon("[0,10]")).await.unwrap().as_blob(), b"\0\0\0");
    });
}

#[test]
fn push_db_invalid_param_is_rejected() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        push_db_call(&mut client, event_id, "write", cpon("[-1,b\"a\"]")).await.expect_err("negative offset");
        push_db_call(&mut client, event_id, "unknown", RpcValue::null()).await.expect_err("unknown method");
    });
}

#[test]
fn push_db_commit_without_upload_keeps_event_opened() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();

        push_db_call(&mut client, event_id, "commit", sha1_of(b"")).await.expect_err("nothing uploaded");

        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
    });
}

#[test]
fn push_db_commit_removes_stale_wal_files() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"database");

        // left over e.g. after crash, event is not opened
        let stale_files = ["wal", "shm"].map(|suffix| format!("{}/{event_id}/event.qbe-{suffix}", data_dir()));
        for file in &stale_files {
            std::fs::write(file, b"stale").unwrap();
        }

        let ((), db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("CREATE TABLE t (id INTEGER); {}", minimal_config_sql())).unwrap();
        });
        push_db_call(&mut client, event_id, "append", RpcValue::from(&compress(&db_image)[..])).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();
        for file in &stale_files {
            assert!(!std::path::Path::new(file).exists(), "{file}");
        }
    });
}

#[test]
fn push_db_commit_replaces_opened_event_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();

        let snapshot = pull_event_db(&mut client, event_id).await;
        let ((), modified) = with_event_db_image(&snapshot, |conn| {
            conn.execute("UPDATE config SET cvalue = 'pushed' WHERE id = 'event.name'", []).unwrap();
        });

        let max_write = push_db_max_write(&mut client, event_id).await;
        for (ix, data) in compress(&modified).chunks(max_write).enumerate() {
            push_db_call(&mut client, event_id, "write", chunk((ix * max_write) as i64, data)).await.unwrap();
        }
        push_db_call(&mut client, event_id, "commit", sha1_of(&modified)).await.unwrap();

        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
        let snapshot = pull_event_db(&mut client, event_id).await;
        let (event_name, _) = with_event_db_image(&snapshot, |conn| read_config(conn, "event.name"));
        assert_eq!(event_name, "pushed");
    });
}

#[test]
fn push_db_commit_migrates_older_database() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();

        let snapshot = pull_event_db(&mut client, event_id).await;
        let ((), modified) = with_event_db_image(&snapshot, |conn| {
            conn.execute("UPDATE config SET cvalue = 'pushed' WHERE id = 'event.name'", []).unwrap();
            conn.execute("UPDATE config SET cvalue = '30900' WHERE id = 'db.version'", []).unwrap();
            conn.execute_batch("ALTER TABLE config RENAME COLUMN id TO ckey").unwrap();
        });

        let max_write = push_db_max_write(&mut client, event_id).await;
        for data in compress(&modified).chunks(max_write) {
            push_db_call(&mut client, event_id, "append", RpcValue::from(data)).await.unwrap();
        }
        push_db_call(&mut client, event_id, "commit", sha1_of(&modified)).await.unwrap();

        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
        let snapshot = pull_event_db(&mut client, event_id).await;
        let ((event_name, db_version), _) = with_event_db_image(&snapshot, |conn| {
            (read_config(conn, "event.name"), read_config(conn, "db.version"))
        });
        assert_eq!(event_name, "pushed");
        assert_eq!(db_version, LATEST_EVENT_DB_VERSION.to_string());
    });
}

#[test]
fn push_db_commit_rejects_invalid_database() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        let snapshot = pull_event_db(&mut client, event_id).await;

        // valid compressed data with matching SHA-1, but not a database
        let data = vec![b'x'; 1024];
        let compressed = compress(&data);
        push_db_call(&mut client, event_id, "append", RpcValue::from(&compressed[..])).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&data)).await.expect_err("not a database");
        assert_no_commit_tmp_files(event_id);

        // upload is kept, running event is not interrupted
        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), compressed.len() as i64);
        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
        assert_eq!(pull_event_db(&mut client, event_id).await, snapshot);
    });
}

#[test]
fn push_db_access_rights() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event_with_own_db(&mut client, "fanda").await;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{MEMBERS}}}"#), "fanda").await.unwrap();
        let data = || RpcValue::from(&b"data"[..]);

        // neither stranger nor organizer member is allowed
        for (method, param) in [
            ("stat", RpcValue::null()),
            ("size", RpcValue::null()),
            ("crc", RpcValue::null()),
            ("sha1", RpcValue::null()),
            ("read", cpon("[0,1]")),
            ("write", chunk(0, b"eve")),
            ("truncate", cpon("0")),
            ("append", data()),
            ("commit", sha1_of(b"eve")),
        ] {
            assert_permission_denied(client.call(push_db_request(event_id, method, param.clone(), "eve", AccessLevel::Write)).await);
            assert_permission_denied(client.call(push_db_request(event_id, method, param, "olga", AccessLevel::Write)).await);
        }

        // neither is one with invalid api token, the method is not even resolved then
        client.call(with_api_token(push_db_request(event_id, "append", data(), "eve", AccessLevel::Write), "invalid")).await
            .expect_err("invalid api token cannot upload");
        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), 0);

        // stranger with valid api token is
        client.call(with_api_token(push_db_request(event_id, "append", data(), "eve", AccessLevel::Write), &api_token)).await
            .expect("api token holder can upload");
        // super user is
        client.call(push_db_request(event_id, "append", data(), "admin", AccessLevel::Service)).await
            .expect("super user can upload");
        assert_eq!(push_db_call(&mut client, event_id, "size", RpcValue::null()).await.unwrap().as_int(), 8);
    });
}

fn pull_db_request(event_id: i64, method: &str, param: &str, user: &str, access: AccessLevel) -> RpcMessage {
    request(&format!("eventctl/{event_id}/pullDb"), method, param, user, access)
}

async fn pull_db_call(client: &mut TestClient, event_id: i64, method: &str, param: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(pull_db_request(event_id, method, param, "fanda", AccessLevel::Write)).await
}

/// Create a new snapshot and download it
async fn pull_event_db(client: &mut TestClient, event_id: i64) -> Vec<u8> {
    pull_db_call(client, event_id, "snapshot", "").await.expect("snapshot");
    pull_db_read_all(client, event_id).await
}

/// Download the snapshot in chunks and decompress it
async fn pull_db_read_all(client: &mut TestClient, event_id: i64) -> Vec<u8> {
    decompress(&pull_db_read_compressed(client, event_id).await)
}

/// Download the snapshot in chunks, as it is served by the file node
async fn pull_db_read_compressed(client: &mut TestClient, event_id: i64) -> Vec<u8> {
    let generation = pull_db_call(client, event_id, "stat", "").await.unwrap().as_imap()[&8].as_int();
    let mut data = Vec::new();
    loop {
        let param = format!("[{},1000,{generation}]", data.len());
        let chunk = pull_db_call(client, event_id, "read", &param).await.unwrap();
        if chunk.as_blob().is_empty() {
            return data;
        }
        data.extend_from_slice(chunk.as_blob());
    }
}

#[test]
fn pull_db_node_ls_and_dir() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;

        let res = client.call(request(&format!("eventctl/{event_id}"), "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""pullDb""#), "{}", res.to_cpon());

        let res = pull_db_call(&mut client, event_id, "ls", "").await.unwrap();
        assert_eq!(res.to_cpon(), "[]");
        let res = pull_db_call(&mut client, event_id, "dir", "").await.unwrap().to_cpon();
        for method in ["stat", "size", "crc", "sha1", "read", "snapshot"] {
            assert!(res.contains(&format!(r#""{method}""#)), "{method}: {res}");
        }
        for method in ["write", "truncate", "append"] {
            assert!(!res.contains(&format!(r#""{method}""#)), "{method}: {res}");
        }
    });
}

#[test]
fn pull_db_is_read_only() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"database");
        pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap();

        for (method, param) in [("write", r#"[0,b"x"]"#), ("truncate", "0"), ("append", r#"b"x""#), ("commit", "")] {
            pull_db_call(&mut client, event_id, method, param).await.expect_err(method);
        }
        assert_eq!(pull_db_read_all(&mut client, event_id).await, b"database");
    });
}

#[test]
fn pull_db_requires_snapshot() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"database");

        for (method, param) in [("stat", ""), ("size", ""), ("crc", ""), ("sha1", ""), ("read", "[0,10,1]")] {
            pull_db_call(&mut client, event_id, method, param).await.expect_err(method);
        }
    });
}

#[test]
fn pull_db_snapshot_fails_if_there_is_no_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        pull_db_call(&mut client, event_id, "snapshot", "").await.expect_err("event DB does not exist");
    });
}

#[test]
fn pull_db_snapshot_is_stable_until_refreshed() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"123456789");

        pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap();
        let compressed = pull_db_read_compressed(&mut client, event_id).await;
        assert_eq!(decompress(&compressed), b"123456789");

        // file node methods describe the compressed data
        assert_eq!(pull_db_call(&mut client, event_id, "size", "").await.unwrap().as_int(), compressed.len() as i64);
        assert_eq!(FileStat::try_from(&pull_db_call(&mut client, event_id, "stat", "").await.unwrap()).unwrap().size, compressed.len() as u64);
        let mut crc = flate2::Crc::new();
        crc.update(&compressed);
        assert_eq!(pull_db_call(&mut client, event_id, "crc", "").await.unwrap().to_cpon(), format!("{}u", crc.sum()));
        assert_eq!(pull_db_call(&mut client, event_id, "sha1", "").await.unwrap().as_blob(), Sha1::digest(&compressed).to_vec());

        // change of the database does not affect the running download
        write_event_db(event_id, b"new");
        assert_eq!(pull_db_read_all(&mut client, event_id).await, b"123456789");

        pull_db_snapshot_now(&mut client, event_id).await;
        assert_eq!(pull_db_read_all(&mut client, event_id).await, b"new");
    });
}

async fn pull_db_snapshot_now(client: &mut TestClient, event_id: i64) -> i64 {
    pull_db_call(client, event_id, "snapshotNow", "").await.unwrap().as_int()
}

#[test]
fn pull_db_snapshot_generations() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");
        let old = pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap().as_int();

        let stat = pull_db_call(&mut client, event_id, "stat", "").await.unwrap();
        assert!((0..30_000).contains(&stat.as_imap()[&7].as_int()), "{}", stat.to_cpon());
        assert_eq!(stat.as_imap()[&8].as_int(), old);

        write_event_db(event_id, b"new");
        assert_eq!(pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap().as_int(), old);
        let read = |generation: i64| format!("[0,1000,{generation}]");
        let data = pull_db_call(&mut client, event_id, "read", &read(old)).await.unwrap();
        assert_eq!(decompress(data.as_blob()), b"old");

        // organizer members and other users cannot replace a snapshot being downloaded
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{MEMBERS}}}"#), "fanda").await.unwrap();
        for user in ["olga", "eve@example.com", "eve"] {
            assert_permission_denied(client.call(pull_db_request(event_id, "snapshotNow", "", user, AccessLevel::Write)).await);
        }
        client.call(with_api_token(pull_db_request(event_id, "snapshotNow", "", "eve", AccessLevel::Write), &api_token)).await
            .expect("api token holder can create snapshot");
        client.call(pull_db_request(event_id, "snapshotNow", "", "admin", AccessLevel::Service)).await
            .expect("super user can create snapshot");
        let new = pull_db_snapshot_now(&mut client, event_id).await;
        assert!(new > old);
        assert_error_contains(pull_db_call(&mut client, event_id, "read", &read(old)).await, "was replaced");
        let data = pull_db_call(&mut client, event_id, "read", &read(new)).await.unwrap();
        assert_eq!(decompress(data.as_blob()), b"new");
        // the generation is required
        assert_error_contains(pull_db_call(&mut client, event_id, "read", "[0,1000]").await, "generation] expected");
        pull_db_call(&mut client, event_id, "read", r#"[0,1000,"x"]"#).await.expect_err("invalid generation");
    });
}

#[test]
fn push_db_commit_invalidates_pull_db_snapshot() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");
        pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap();

        let ((), db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("
                CREATE TABLE config (id TEXT PRIMARY KEY, cvalue TEXT);
                INSERT INTO config (id, cvalue) VALUES ('db.version', '{LATEST_EVENT_DB_VERSION}'), ('event.name', 'Pushed');
            ")).unwrap();
        });
        push_db_call(&mut client, event_id, "write", chunk(0, &compress(&db_image))).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();

        assert_error_contains(pull_db_call(&mut client, event_id, "read", "[0,10,1]").await, "does not exist");
        let data = pull_event_db(&mut client, event_id).await;
        let (name, _) = with_event_db_image(&data, |conn| read_config(conn, "event.name"));
        assert_eq!(name, "Pushed");
    });
}

#[test]
fn push_db_commit_updates_event_record() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");

        let ((), db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("
                CREATE TABLE config (id TEXT PRIMARY KEY, cvalue TEXT);
                INSERT INTO config (id, cvalue) VALUES
                    ('db.version', '{LATEST_EVENT_DB_VERSION}'),
                    ('event.name', 'Pushed event'),
                    ('event.stageCount', '3'),
                    ('event.date', '2024-05-01'),
                    ('event.time', '10:30:00');
            ")).unwrap();
        });
        push_db_call(&mut client, event_id, "write", chunk(0, &compress(&db_image))).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();

        let res = client.call(request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        let record = res.as_map();
        assert_eq!(record["name"].as_str(), "Pushed event");
        assert_eq!(record["stage_count"].as_int(), 3);
        assert_eq!(record["date"].as_str(), "2024-05-01", "{}", res.to_cpon());
        assert_eq!(record["time"].as_str(), "10:30:00", "{}", res.to_cpon());

        // fields missing in the pushed DB are kept
        let ((), db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("
                CREATE TABLE config (id TEXT PRIMARY KEY, cvalue TEXT);
                INSERT INTO config (id, cvalue) VALUES
                    ('db.version', '{LATEST_EVENT_DB_VERSION}'),
                    ('event.name', 'Renamed'),
                    ('event.date', '2024-05-02');
            ")).unwrap();
        });
        push_db_call(&mut client, event_id, "truncate", cpon("0")).await.unwrap();
        push_db_call(&mut client, event_id, "write", chunk(0, &compress(&db_image))).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();
        let res = client.call(request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(res.as_map()["name"].as_str(), "Renamed");
        assert_eq!(res.as_map()["stage_count"].as_int(), 3);
        // date and time are synced independently
        assert_eq!(res.as_map()["date"].as_str(), "2024-05-02");
        assert_eq!(res.as_map()["time"].as_str(), "10:30:00");
    });
}

#[test]
fn push_db_commit_updates_event_record_from_quickevent_config() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"old");

        // QuickEvent stores typed values, ints as SQLite integers
        let ((), db_image) = with_event_db_image(b"", |conn| {
            conn.execute_batch(&format!("
                CREATE TABLE config (id TEXT PRIMARY KEY, cvalue TEXT, ctype TEXT);
                INSERT INTO config (id, cvalue, ctype) VALUES
                    ('db.version', {LATEST_EVENT_DB_VERSION}, 'int'),
                    ('event.name', 'QE event', 'QString'),
                    ('event.stageCount', 4, 'int'),
                    ('event.date', '2024-06-02', 'QDate'),
                    ('event.time', '09:15', 'QTime');
            ")).unwrap();
        });
        push_db_call(&mut client, event_id, "write", chunk(0, &compress(&db_image))).await.unwrap();
        push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();

        let res = client.call(request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        let record = res.as_map();
        assert_eq!(record["name"].as_str(), "QE event");
        assert_eq!(record["stage_count"].as_int(), 4);
        assert_eq!(record["date"].as_str(), "2024-06-02", "{}", res.to_cpon());
        assert_eq!(record["time"].as_str(), "09:15:00", "{}", res.to_cpon());
    });
}

#[test]
fn pulled_db_can_be_pushed_back() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();

        pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap();
        let compressed = pull_db_read_compressed(&mut client, event_id).await;
        let max_write = push_db_max_write(&mut client, event_id).await;
        for data in compressed.chunks(max_write) {
            push_db_call(&mut client, event_id, "append", RpcValue::from(data)).await.unwrap();
        }
        let snapshot = decompress(&compressed);
        push_db_call(&mut client, event_id, "commit", sha1_of(&snapshot)).await.unwrap();
        let (stage_count, _) = with_event_db_image(&pull_event_db(&mut client, event_id).await, |conn| read_config(conn, "event.stageCount"));
        assert_eq!(stage_count, "1");
    });
}

#[test]
fn pull_db_snapshot_of_opened_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();

        pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap();
        let data = pull_db_read_all(&mut client, event_id).await;
        let (stage_count, _) = with_event_db_image(&data, |conn| read_config(conn, "event.stageCount"));
        assert_eq!(stage_count, "1");

        // event stays opened
        let res = client.call(request("eventctl", "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), format!(r#"["{event_id}"]"#));
    });
}

#[test]
fn pull_db_access_rights() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event_with_own_db(&mut client, "fanda").await;
        write_event_db(event_id, b"database");
        let generation = pull_db_call(&mut client, event_id, "snapshot", "").await.unwrap().as_int();
        let read_param = format!("[0,1,{generation}]");
        let read_param = read_param.as_str();

        let members = r#"{"members":{"olga":"Organizer","banned@example.com":"Banned"}}"#;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{members}}}"#), "fanda").await.unwrap();

        for (method, param) in [("stat", ""), ("size", ""), ("crc", ""), ("sha1", ""), ("read", read_param), ("snapshot", "")] {
            // anonymous user is not allowed, neither is a banned one
            assert_permission_denied(client.call(pull_db_request(event_id, method, param, "eve", AccessLevel::Write)).await);
            client.call(pull_db_request(event_id, method, param, "banned@example.com", AccessLevel::Write)).await
                .expect_err("banned user cannot download");
            // organizer member and any logged-in user are
            for user in ["olga", "eve@example.com"] {
                client.call(pull_db_request(event_id, method, param, user, AccessLevel::Write)).await
                    .unwrap_or_else(|err| panic!("{user} can call {method}: {err}"));
            }
        }

        // neither is one with invalid api token, the method is not even resolved then
        client.call(with_api_token(pull_db_request(event_id, "read", read_param, "eve", AccessLevel::Write), "invalid")).await
            .expect_err("invalid api token cannot download");

        // stranger with valid api token is
        client.call(with_api_token(pull_db_request(event_id, "read", read_param, "eve", AccessLevel::Write), &api_token)).await
            .expect("api token holder can download");
        // super user is
        client.call(pull_db_request(event_id, "read", read_param, "admin", AccessLevel::Service)).await
            .expect("super user can download");
    });
}

#[test]
fn pull_closed_event_db_contains_data_written_while_opened() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        client.call(request(&format!("eventctl/{event_id}"), "close", "", "fanda", AccessLevel::Write)).await.unwrap();

        let data = pull_event_db(&mut client, event_id).await;
        let (stage_count, _) = with_event_db_image(&data, |conn| read_config(conn, "event.stageCount"));
        assert_eq!(stage_count, "1");
    });
}

async fn open_event_for_sql(client: &mut TestClient, owner: &str) -> (String, String) {
    let (event_id, api_token) = create_event_with_own_db(client, owner).await;
    client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), owner, AccessLevel::Read)).await.unwrap();
    (format!("eventctl/{event_id}/sql"), api_token)
}

#[test]
fn sql_api_node_ls_and_dir() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;

        let res = client.call(request(&format!("eventctl/{event_id}"), "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""sql""#), "{}", res.to_cpon());

        let path = format!("eventctl/{event_id}/sql");
        let res = client.call(request(&path, "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert_eq!(res.to_cpon(), "[]");
        let res = client.call(request(&path, "dir", "", "fanda", AccessLevel::Browse)).await.unwrap().to_cpon();
        for method in ["query", "exec", "create", "read", "update", "delete", "transactionBatch"] {
            assert!(res.contains(&format!(r#""{method}""#)), "{method}: {res}");
        }
    });
}

#[test]
fn sql_api_record_lifecycle() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (path, _api_token) = open_event_for_sql(&mut client, "fanda").await;
        let mut call = async |method: &str, param: String| client.call(request(&path, method, &param, "fanda", AccessLevel::Write)).await;

        let id = call("create", r#"{"table":"qxchanges","record":{"status":"Pending"}}"#.into()).await.unwrap().as_int();
        let res = call("read", format!(r#"{{"table":"qxchanges","id":{id}}}"#)).await.unwrap();
        assert_eq!(res.get("status").unwrap().as_str(), "Pending");

        let res = call("update", format!(r#"{{"table":"qxchanges","id":{id},"record":{{"status":"Done"}}}}"#)).await.unwrap();
        assert!(res.as_bool());
        let res = call("query", format!(r#"["SELECT status FROM qxchanges WHERE id = :id",{{"id":{id}}}]"#)).await.unwrap();
        assert!(res.to_cpon().contains(r#""Done""#), "{}", res.to_cpon());

        let res = call("exec", format!(r#"["UPDATE qxchanges SET status = 'Exec' WHERE id = :id",{{"id":{id}}}]"#)).await.unwrap();
        assert_eq!(res.get("rows_affected").unwrap().as_int(), 1);

        let res = call("delete", format!(r#"{{"table":"qxchanges","id":{id}}}"#)).await.unwrap();
        assert!(res.as_bool());
        let res = call("read", format!(r#"{{"table":"qxchanges","id":{id}}}"#)).await.unwrap();
        assert!(res.is_null(), "{}", res.to_cpon());
    });
}

#[test]
fn sql_api_transaction_batch() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        let path = format!("eventctl/{event_id}/sql");
        let create = |status: &str| format!(r#"{{"Create":{{"table":"qxchanges","record":{{"status":"{status}"}}}}}}"#);
        let update = |id: i64, status: &str| format!(r#"{{"Update":{{"table":"qxchanges","id":{id},"record":{{"status":"{status}"}}}}}}"#);
        let batch = |commands: &[String]| request(&path, "transactionBatch", &format!(r#"{{"commands":[{}],"issuer":"me"}}"#, commands.join(",")), "fanda", AccessLevel::Write);
        let statuses = async |client: &mut TestClient| client.call(request(&path, "query", r#"["SELECT status FROM qxchanges ORDER BY id",{}]"#, "fanda", AccessLevel::Read)).await
            .unwrap().get("rows").unwrap().to_cpon();

        let ids = client.call(batch(&[create("A"), create("B")])).await.unwrap();
        let ids = ids.as_list().iter().map(RpcValue::as_int).collect::<Vec<_>>();
        client.signals.clear();

        client.call(batch(&[update(ids[0], "B"), update(ids[1], "A")])).await.unwrap();
        assert_eq!(statuses(&mut client).await, r#"[["B"],["A"]]"#);
        let signals = take_recchng_signals(&mut client, event_id);
        assert_eq!(signals.iter().map(|sig| sig.get("id").unwrap().as_int()).collect::<Vec<_>>(), ids);
        assert!(signals.iter().all(|sig| sig.get("op").unwrap().as_str() == "Update" && sig.get("issuer").unwrap().as_str() == "me"));

        // nothing is changed nor signalled when one of the commands fails
        let err = client.call(batch(&[update(ids[0], "C"), update(9999, "C")])).await.unwrap_err();
        assert!(err.to_string().contains("Batch command 1: Record 9999 does not exist in qxchanges"), "{err}");
        assert_eq!(statuses(&mut client).await, r#"[["B"],["A"]]"#);
        assert!(take_recchng_signals(&mut client, event_id).is_empty());

        let stranger = request(&path, "transactionBatch", r#"{"commands":[]}"#, "eve", AccessLevel::Write);
        assert_permission_denied(client.call(stranger).await);
    });
}

#[test]
fn sql_api_requires_opened_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        let path = format!("eventctl/{event_id}/sql");
        let err = client.call(request(&path, "query", r#"["SELECT 1",{}]"#, "fanda", AccessLevel::Read)).await.unwrap_err();
        assert!(err.to_string().contains("is not open"), "{err}");
    });
}

#[test]
fn sql_query_is_read_only() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (path, _api_token) = open_event_for_sql(&mut client, "fanda").await;
        let sql = |query: &str| RpcValue::from(vec![RpcValue::from(query), RpcValue::from(shvproto::Map::new())]).to_cpon();
        let config_count = async |client: &mut TestClient| client.call(request(&path, "query", &sql("SELECT COUNT(*) AS n FROM config"), "eve", AccessLevel::Read)).await
            .expect("anybody can read").get("rows").unwrap().as_list()[0].as_list()[0].as_int();
        let count = config_count(&mut client).await;
        assert!(count > 0);

        let attached = format!("{}/attached.sqlite", data_dir());
        let vacuumed = format!("{}/vacuumed.sqlite", data_dir());
        for statement in [
            "DELETE FROM config".to_string(),
            "UPDATE config SET cvalue = 'x'".to_string(),
            "INSERT INTO config (id, cvalue) VALUES ('x', 'y') RETURNING id".to_string(),
            "CREATE TABLE x (id INTEGER)".to_string(),
            "PRAGMA user_version = 7".to_string(),
            "SELECT 1; DELETE FROM config".to_string(),
            format!("ATTACH DATABASE '{attached}' AS x"),
            format!("VACUUM INTO '{vacuumed}'"),
        ] {
            for user in ["eve", "fanda"] {
                let res = client.call(request(&path, "query", &sql(&statement), user, AccessLevel::Read)).await;
                assert!(res.is_err(), "{user}: {statement}: {res:?}");
            }
        }
        // the owner's exec can modify the event data, but not reach other files
        for statement in [format!("ATTACH DATABASE '{attached}' AS x"), format!("VACUUM INTO '{vacuumed}'")] {
            let res = client.call(request(&path, "exec", &sql(&statement), "fanda", AccessLevel::Write)).await;
            assert!(res.is_err(), "{statement}: {res:?}");
        }

        assert_eq!(config_count(&mut client).await, count);
        assert!(!std::path::Path::new(&attached).exists());
        assert!(!std::path::Path::new(&vacuumed).exists());
    });
}

#[test]
fn event_stays_open_without_remote_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        client.remote_db_available = false;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        let event_id_param = format!(r#"{{"event_id":{event_id}}}"#);
        client.call(request("eventctl", "openEvent", &event_id_param, "fanda", AccessLevel::Read)).await.unwrap();
        // let the failed remote DB ping be answered and processed
        client.call(request("eventctl", "eventRecord", &event_id_param, "fanda", AccessLevel::Read)).await.unwrap();
        smol::Timer::after(std::time::Duration::from_millis(100)).await;

        let path = format!("eventctl/{event_id}/sql");
        let res = client.call(request(&path, "query", r#"["SELECT 1",{}]"#, "fanda", AccessLevel::Read)).await;
        assert!(res.is_ok(), "{res:?}");
    });
}

#[test]
fn sql_api_access_rights() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (path, api_token) = open_event_for_sql(&mut client, "fanda").await;
        let create = r#"{"table":"qxchanges","record":{"status":"Pending"}}"#;
        let exec = r#"["DELETE FROM qxchanges",{}]"#;

        // stranger can read, but not write, regardless of the access level
        client.call(request(&path, "query", r#"["SELECT 1",{}]"#, "eve", AccessLevel::Read)).await.expect("reader can query");
        assert_permission_denied(client.call(request(&path, "exec", exec, "eve", AccessLevel::Write)).await);
        assert_permission_denied(client.call(request(&path, "create", create, "eve", AccessLevel::Write)).await);

        // invalid api token is rejected even if the user has Write access
        client.call(with_api_token(request(&path, "create", create, "writer", AccessLevel::Write), "invalid")).await
            .expect_err("invalid api token cannot create");

        // valid api token can write
        client.call(with_api_token(request(&path, "create", create, "eve", AccessLevel::Write), &api_token)).await
            .expect("api token holder can create");
        // the access level gives no right to the event, except the super user
        for access in [AccessLevel::Write, AccessLevel::Command, AccessLevel::Config] {
            assert_permission_denied(client.call(request(&path, "create", create, "writer", access)).await);
        }
        client.call(request(&path, "create", create, "admin", AccessLevel::Service)).await.expect("super user can create");
    });
}

/// Params of `.broker/access/mounts:setValue` requests sent by qxeventd, the collected requests are cleared
fn take_mount_requests(client: &mut TestClient) -> Vec<String> {
    std::mem::take(&mut client.broker_requests).into_iter()
        .filter(|rq| rq.shv_path() == Some(".broker/access/mounts") && rq.method() == Some("setValue"))
        .map(|rq| rq.param().map(RpcValue::to_cpon).unwrap_or_default())
        .collect()
}

/// `eventRecordChng` signals of the event collected by the client, the collected signals are cleared
fn take_event_record_chng_signals(client: &mut TestClient, event_id: i64) -> Vec<RpcValue> {
    std::mem::take(&mut client.signals).into_iter()
        .filter(|sig| sig.method() == Some("eventRecordChng"))
        .inspect(|sig| assert!(sig.shv_path().unwrap_or_default().ends_with("eventctl"), "{sig}"))
        .inspect(|sig| assert_eq!(sig.source(), Some("eventRecord"), "{sig}"))
        .map(|sig| sig.param().cloned().unwrap_or_else(RpcValue::null))
        .inspect(|param| assert_eq!(param.as_map()["id"].as_int(), event_id, "{param}"))
        .collect()
}

#[test]
fn event_record_change_emits_event_record_chng() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _) = create_event(&mut client, "fanda").await;
        client.signals.clear();

        update_event_record(&mut client, event_id, &format!(r#"{{"name":"Cup","config":{MEMBERS}}}"#), "fanda").await.expect("owner sets members");
        let signals = take_event_record_chng_signals(&mut client, event_id);
        assert_eq!(signals.len(), 1);
        // the param is the eventRecord result of a stranger, it does not expose the API token, not even for a change made by the owner
        assert!(!signals[0].as_map().contains_key("api_token"), "{}", signals[0]);
        let record = client.call(request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), "eve", AccessLevel::Read)).await.unwrap();
        assert_eq!(signals[0], record);
        assert_eq!(record.as_map()["name"].as_str(), "Cup");
        assert!(!record.as_map().contains_key("api_token"), "{record}");

        // a refused change does not emit it
        assert_permission_denied(update_event_record(&mut client, event_id, r#"{"name":"Spring Cup"}"#, "eve").await);
        assert!(take_event_record_chng_signals(&mut client, event_id).is_empty());

        // DB mode is a part of the event data
        update_event_record(&mut client, event_id, r#"{"db_mode":"Archived"}"#, "fanda").await.expect("owner sets DB mode");
        let signals = take_event_record_chng_signals(&mut client, event_id);
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].as_map()["db_mode"].as_str(), "Archived");
        set_db_mode(&mut client, event_id, "ReadOnly", "fanda").await.expect("owner sets DB mode");
        assert_eq!(take_event_record_chng_signals(&mut client, event_id).len(), 1);

        // a record and DB mode change emits it once
        update_event_record(&mut client, event_id, r#"{"name":"Autumn Cup","db_mode":"Master"}"#, "fanda").await.expect("owner edits event");
        let signals = take_event_record_chng_signals(&mut client, event_id);
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].as_map()["name"].as_str(), "Autumn Cup");
        assert_eq!(signals[0].as_map()["db_mode"].as_str(), "Master");

        // nothing changed, nothing emitted
        update_event_record(&mut client, event_id, r#"{"db_mode":"Master"}"#, "fanda").await.expect("owner sets the same DB mode");
        assert!(take_event_record_chng_signals(&mut client, event_id).is_empty());
    });
}

/// `eventDbModeChng` signal params collected by the client, the collected signals are cleared
fn take_db_mode_chng_signals(client: &mut TestClient, event_id: i64) -> Vec<String> {
    std::mem::take(&mut client.signals).into_iter()
        .filter(|sig| sig.method() == Some("eventDbModeChng"))
        .inspect(|sig| assert!(sig.shv_path().unwrap_or_default().ends_with(&format!("eventctl/{event_id}")), "{sig}"))
        .map(|sig| sig.param().map(RpcValue::to_cpon).unwrap_or_default())
        .collect()
}

async fn set_db_mode(client: &mut TestClient, event_id: i64, db_mode: &str, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request(&format!("eventctl/{event_id}"), "setEventDbMode", &format!(r#""{db_mode}""#), user, AccessLevel::Write)).await
}

async fn db_mode(client: &mut TestClient, event_id: i64) -> String {
    client.call(request(&format!("eventctl/{event_id}"), "eventDbMode", "", "fanda", AccessLevel::Read)).await
        .unwrap().as_str().to_string()
}

#[test]
fn set_event_db_mode_replica_mounts_remote_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        assert_eq!(db_mode(&mut client, event_id).await, "Master");
        take_mount_requests(&mut client);
        client.signals.clear();

        let res = set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        assert_eq!(res, RpcValue::from(true));
        assert_eq!(
            take_mount_requests(&mut client),
            vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)],
        );
        assert_eq!(take_db_mode_chng_signals(&mut client, event_id), vec![r#""Replica""#.to_string()]);
        assert_eq!(db_mode(&mut client, event_id).await, "Replica");
    });
}

/// QuickEvent uses the API token as the device ID, the broker rejects its login without the mount point
#[test]
fn event_is_mounted_from_creation_to_deletion() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        assert_eq!(
            take_mount_requests(&mut client),
            vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)],
        );
        client.call(request("eventctl", "deleteEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Write)).await.unwrap();
        assert_eq!(take_mount_requests(&mut client), vec![format!(r#"["{api_token}",null]"#)]);
    });
}

/// Events created by older versions can miss the mount point, any update registers it
#[test]
fn event_update_registers_mount() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        let mount = vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)];
        take_mount_requests(&mut client);

        assert_eq!(db_mode(&mut client, event_id).await, "Master");
        update_event_record(&mut client, event_id, r#"{"name":"Cup"}"#, "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), mount);

        // registered once, even if DB mode is changed too
        update_event_record(&mut client, event_id, r#"{"name":"Spring Cup","db_mode":"ReadOnly"}"#, "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), mount);

        update_event_record(&mut client, event_id, r#"{"place":"Brno"}"#, "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), mount);

        // broker failure leaves the record untouched
        client.broker_mounts_available = false;
        update_event_record(&mut client, event_id, r#"{"name":"Autumn Cup"}"#, "fanda").await.expect_err("broker failure is reported");
        let record = client.call(request("eventctl", "eventRecord", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(record.as_map()["name"].as_str(), "Spring Cup");
    });
}

#[test]
fn archiving_event_removes_mount() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        let mounted = vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)];
        let removed = vec![format!(r#"["{api_token}",null]"#)];

        take_mount_requests(&mut client);
        set_db_mode(&mut client, event_id, "Archived", "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), removed);

        // editing an archived event does not mount it again
        update_event_record(&mut client, event_id, r#"{"name":"Cup"}"#, "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), removed);

        // leaving Archived mode does
        update_event_record(&mut client, event_id, r#"{"db_mode":"ReadOnly"}"#, "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), mounted);
        update_event_record(&mut client, event_id, r#"{"db_mode":"Archived"}"#, "fanda").await.unwrap();
        assert_eq!(take_mount_requests(&mut client), removed);
    });
}

#[test]
fn create_event_broker_failure_leaves_no_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        client.broker_mounts_available = false;
        let create = || request("eventctl", "createEvent", r#"{"owner":"fanda"}"#, "fanda", AccessLevel::Write);
        client.call(create()).await.expect_err("broker failure is reported");
        let events = client.call(request("eventctl", "listEvents", "", "fanda", AccessLevel::Read)).await.unwrap();
        assert!(events.as_list().is_empty(), "{events}");

        client.broker_mounts_available = true;
        client.call(create()).await.expect("creation can be retried");
    });
}

#[test]
fn set_event_db_mode_leaving_replica_keeps_mount() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        take_mount_requests(&mut client);
        client.signals.clear();

        let res = set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        assert_eq!(res, RpcValue::from(true));
        assert_eq!(take_mount_requests(&mut client), vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)]);
        assert_eq!(take_db_mode_chng_signals(&mut client, event_id), vec![r#""Master""#.to_string()]);
        assert_eq!(db_mode(&mut client, event_id).await, "Master");
    });
}

#[test]
fn set_event_db_mode_same_mode_resyncs_mount_only() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        take_mount_requests(&mut client);
        client.signals.clear();

        // mount point is registered again, DB is not changed
        let res = set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        assert_eq!(res, RpcValue::from(false));
        assert_eq!(
            take_mount_requests(&mut client),
            vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)],
        );
        assert!(take_db_mode_chng_signals(&mut client, event_id).is_empty());
        assert_eq!(db_mode(&mut client, event_id).await, "Replica");

        // non replica mode registers the mount point too
        let res = set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        assert_eq!(res, RpcValue::from(true));
        take_mount_requests(&mut client);
        let res = set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        assert_eq!(res, RpcValue::from(false));
        assert_eq!(take_mount_requests(&mut client), vec![format!(r#"["{api_token}",{{"mountPoint":"test/qx/remotedb/{event_id}"}}]"#)]);
    });
}

#[test]
fn set_event_db_mode_broker_failure_keeps_db_mode() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event(&mut client, "fanda").await;
        client.broker_mounts_available = false;
        client.signals.clear();

        set_db_mode(&mut client, event_id, "Replica", "fanda").await.expect_err("broker failure is reported");
        assert!(take_db_mode_chng_signals(&mut client, event_id).is_empty());
        assert_eq!(db_mode(&mut client, event_id).await, "Master");

        // the change can be retried once the broker accepts mounts
        client.broker_mounts_available = true;
        let res = set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        assert_eq!(res, RpcValue::from(true));
        assert_eq!(db_mode(&mut client, event_id).await, "Replica");
    });
}

#[test]
fn set_event_db_mode_access_rights_and_params() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event(&mut client, "fanda").await;
        take_mount_requests(&mut client);

        // stranger is denied, the broker is not touched
        assert_permission_denied(set_db_mode(&mut client, event_id, "Replica", "eve").await);
        assert!(take_mount_requests(&mut client).is_empty());

        // super user can change the mode
        let rq = request(&format!("eventctl/{event_id}"), "setEventDbMode", r#""ReadOnly""#, "admin", AccessLevel::Service);
        assert_eq!(client.call(rq).await.unwrap(), RpcValue::from(true));
        assert_eq!(db_mode(&mut client, event_id).await, "ReadOnly");

        // invalid mode is rejected
        take_mount_requests(&mut client);
        set_db_mode(&mut client, event_id, "Foo", "fanda").await.expect_err("invalid db mode");
        assert!(take_mount_requests(&mut client).is_empty());
        assert_eq!(db_mode(&mut client, event_id).await, "ReadOnly");
    });
}

#[test]
fn set_event_db_mode_of_missing_event_fails() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let rq = request("eventctl/999999", "setEventDbMode", r#""Replica""#, "admin", AccessLevel::Service);
        client.call(rq).await.expect_err("missing event");
        assert!(take_mount_requests(&mut client).is_empty());
    });
}

#[test]
fn event_config_node_get_set() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event_with_own_db(&mut client, "fanda").await;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{MEMBERS}}}"#), "fanda").await.unwrap();
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();

        let res = client.call(request(&format!("eventctl/{event_id}"), "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""config""#), "{}", res.to_cpon());

        let config = format!("eventctl/{event_id}/config");
        let dir = client
            .call(request(&config, "dir", "", "fanda", AccessLevel::Browse))
            .await
            .unwrap()
            .to_cpon();
        assert!(dir.contains(r#""get""#), "{dir}");
        let root_config = client
            .call(request(&config, "get", "", "eve", AccessLevel::Read))
            .await
            .unwrap();
        assert!(root_config.as_map().contains_key("stage_count"));
        assert_eq!(root_config.as_map()["stages"].as_list().len(), 1);

        let ls = async |client: &mut TestClient, path: &str| client.call(request(path, "ls", "", "fanda", AccessLevel::Browse)).await.map(|v| v.to_cpon());
        assert_eq!(ls(&mut client, &config).await.unwrap(),
            r#"["name","place","country","stageCount","currentStage","date","time","director","mainReferee","stages"]"#);
        assert_eq!(ls(&mut client, &format!("{config}/stages")).await.unwrap(), r#"["1"]"#);
        assert_eq!(ls(&mut client, &format!("{config}/stages/1")).await.unwrap(), r#"["startDateTime"]"#);
        assert!(ls(&mut client, &format!("{config}/stages/2")).await.is_err());
        assert!(ls(&mut client, &format!("{config}/foo")).await.is_err());

        let get = async |client: &mut TestClient, path: &str| client.call(request(&format!("{config}/{path}"), "get", "", "eve", AccessLevel::Read)).await.unwrap();
        let set = async |client: &mut TestClient, path: &str, value: &str| client.call(request(&format!("{config}/{path}"), "set", value, "fanda", AccessLevel::Write)).await;

        let name = format!("{config}/name");
        let res = client.call(request(&name, "dir", "", "fanda", AccessLevel::Browse)).await.unwrap().to_cpon();
        assert!(res.contains(r#""get""#) && res.contains(r#""set""#), "{res}");
        assert_eq!(get(&mut client, "stageCount").await, RpcValue::from(1));

        // value can be set only in Master DB mode
        set_db_mode(&mut client, event_id, "ReadOnly", "fanda").await.unwrap();
        let err = set(&mut client, "name", r#""Renamed""#).await.unwrap_err();
        assert!(err.message.contains("Master DB mode"), "{err}");
        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();

        // neither stranger nor organizer member can set, owner and API token holder can
        assert_permission_denied(client.call(request(&name, "set", r#""hacked""#, "eve", AccessLevel::Write)).await);
        assert_permission_denied(client.call(request(&name, "set", r#""hacked""#, "olga", AccessLevel::Write)).await);
        client.call(with_api_token(request(&name, "set", r#""By QE""#, "eve", AccessLevel::Write), &api_token)).await
            .expect("API token holder sets config");
        assert_eq!(get(&mut client, "name").await, RpcValue::from("By QE"));
        client.signals.clear();
        set(&mut client, "name", r#""Renamed""#).await.unwrap();
        assert_eq!(get(&mut client, "name").await, RpcValue::from("Renamed"));
        let chng = client.signals.iter().find(|s| s.method() == Some("chng")).expect("chng signal");
        assert_eq!(chng.shv_path(), Some(name.as_str()));
        assert_eq!(chng.param(), Some(&RpcValue::from("Renamed")));
        let root_chng = client.signals.iter()
            .find(|s| s.method() == Some("chng") && s.shv_path() == Some(config.as_str()))
            .expect("config chng signal");
        assert_eq!(root_chng.param().unwrap().as_map()["name"], RpcValue::from("Renamed"));

        // setting the same value again is a no-op, no chng nor recchng
        client.signals.clear();
        set(&mut client, "name", r#""Renamed""#).await.unwrap();
        assert!(client.signals.is_empty(), "{:?}", client.signals);

        // wrong value type is rejected
        assert!(set(&mut client, "name", "1").await.is_err());
        assert!(set(&mut client, "stageCount", "0").await.is_err());

        // a new stage appears with the stage count
        set(&mut client, "stageCount", "2").await.unwrap();
        assert_eq!(ls(&mut client, &format!("{config}/stages")).await.unwrap(), r#"["1","2"]"#);
        set(&mut client, "stages/2/startDateTime", r#"d"2026-11-21T10:30:00+01""#).await.unwrap();
        assert_eq!(get(&mut client, "stages/2/startDateTime").await.to_cpon(), r#"d"2026-11-21T10:30:00+01""#);
        let root_config = client
            .call(request(&config, "get", "", "eve", AccessLevel::Read))
            .await
            .unwrap();
        assert_eq!(root_config.as_map()["stages"].as_list().len(), 2);
        assert_eq!(
            root_config.as_map()["stages"].as_list()[1].as_map()["start_date_time"].to_cpon(),
            r#"d"2026-11-21T10:30:00+01""#
        );

        set(&mut client, "date", r#""2026-11-21""#).await.unwrap();
        assert_eq!(get(&mut client, "date").await, RpcValue::from("2026-11-21"));
        assert!(set(&mut client, "date", r#""21.11.2026""#).await.is_err());
        // time is normalized to HH:MM:SS
        set(&mut client, "time", r#""09:30""#).await.unwrap();
        assert_eq!(get(&mut client, "time").await, RpcValue::from("09:30:00"));
        assert!(set(&mut client, "time", r#""25:00""#).await.is_err());
        assert!(set(&mut client, "time", r#"d"2026-11-21T09:00:00Z""#).await.is_err());
    });
}

/// `recchng` signal params of the event `sql` node collected by the client, the collected signals are cleared
fn take_recchng_signals(client: &mut TestClient, event_id: i64) -> Vec<RpcValue> {
    std::mem::take(&mut client.signals).into_iter()
        .filter(|sig| sig.method() == Some("recchng"))
        .inspect(|sig| assert!(sig.shv_path().unwrap_or_default().ends_with(&format!("eventctl/{event_id}/sql")), "{sig}"))
        .map(|sig| sig.param().cloned().unwrap_or_else(RpcValue::null))
        .collect()
}

#[test]
fn event_config_set_emits_recchng() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        let config_path = |node: &str| format!("eventctl/{event_id}/config/{node}");
        client.signals.clear();

        // existing key is updated
        client.call(request(&config_path("name"), "set", r#""Renamed""#, "fanda", AccessLevel::Write)).await.unwrap();
        let recchngs = take_recchng_signals(&mut client, event_id);
        assert_eq!(recchngs.len(), 1, "{recchngs:?}");
        let recchng = recchngs[0].as_map();
        assert_eq!(recchng["table"].as_str(), "config");
        assert_eq!(recchng["id"].as_str(), "event.name", "{}", recchngs[0].to_cpon());
        assert_eq!(recchng["op"].as_str(), "Update");
        assert_eq!(recchng["issuer"].as_str(), "fanda");
        assert_eq!(recchng["record"].as_map()["cvalue"].as_str(), "Renamed");

        // the same row is updated again
        client.call(request(&config_path("name"), "set", r#""Renamed again""#, "fanda", AccessLevel::Write)).await.unwrap();
        let recchngs = take_recchng_signals(&mut client, event_id);
        assert_eq!(recchngs.len(), 1, "{recchngs:?}");
        assert_eq!(recchngs[0].as_map()["id"].as_str(), "event.name");
        let res = client.call(request(&config_path("name"), "get", "", "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(res.as_str(), "Renamed again");

        // missing key is inserted
        client.call(request(&config_path("country"), "set", r#""CZ""#, "fanda", AccessLevel::Write)).await.unwrap();
        let recchngs = take_recchng_signals(&mut client, event_id);
        assert_eq!(recchngs.len(), 1, "{recchngs:?}");
        let recchng = recchngs[0].as_map();
        assert_eq!(recchng["op"].as_str(), "Insert");
        assert_eq!(recchng["id"].as_str(), "event.country", "{}", recchngs[0].to_cpon());
        assert_eq!(recchng["record"].as_map()["id"].as_str(), "event.country");
        let res = client.call(request(&config_path("country"), "get", "", "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(res.as_str(), "CZ");
    });
}

#[test]
fn push_db_commit_reopens_open_event_only() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        for was_open in [true, false] {
            let (event_id, _api_token) = create_event_with_own_db(&mut client, "fanda").await;
            if was_open {
                client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
            }
            let ((), db_image) = with_event_db_image(b"", |conn| {
                conn.execute_batch(&format!("CREATE TABLE t (id INTEGER); {}", minimal_config_sql())).unwrap();
            });
            push_db_call(&mut client, event_id, "append", RpcValue::from(&compress(&db_image)[..])).await.unwrap();
            client.signals.clear();

            push_db_call(&mut client, event_id, "commit", sha1_of(&db_image)).await.unwrap();
            let expected: Vec<String> = if was_open { vec!["false".into(), "true".into()] } else { vec![] };
            assert_eq!(take_is_open_chng_signals(&mut client, event_id), expected, "was_open: {was_open}");
            assert_eq!(is_open(&mut client, event_id).await, was_open);
        }
    });
}

/// Opened event with stages 1-3, stage 2 running, in Master DB mode accepting late entries.
/// `olga` is an organizer, `bob` is banned.
async fn open_event_for_late_entries(client: &mut TestClient) -> i64 {
    let (path, _api_token) = open_event_for_sql(client, "fanda").await;
    let event_id: i64 = path.split('/').nth(1).unwrap().parse().unwrap();
    update_event_record(client, event_id, r#"{"config":{"members":{"olga":"Organizer","bob":"Banned"}}}"#, "fanda").await.unwrap();
    set_db_mode(client, event_id, "Master", "fanda").await.unwrap();
    for (key, value) in [("event.stageCount", "3"), ("event.currentStageId", "2")] {
        let sql = format!(r#"["INSERT OR REPLACE INTO config (id, cvalue) VALUES ('{key}', '{value}')",{{}}]"#);
        client.call(request(&path, "exec", &sql, "fanda", AccessLevel::Write)).await.unwrap();
    }
    event_id
}

async fn update_late_entry(client: &mut TestClient, event_id: i64, param: &str, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request(&format!("eventctl/{event_id}"), "updateLateEntry", param, user, AccessLevel::Write)).await
}

fn new_entry(stage: i64, class_id: i64) -> String {
    format!(r#"{{"stage_id":{stage},"late_entry":{{"kind":{{"NewEntry":{{"classId":{class_id}}}}},"lastname":"Novak"}}}}"#)
}

fn change_entry(stage: i64, change_id: i64, class_id: i64) -> String {
    format!(r#"{{"stage_id":{stage},"change_id":{change_id},"late_entry":{{"kind":{{"NewEntry":{{"classId":{class_id}}}}},"lastname":"Dvorak"}}}}"#)
}

fn drop_entry(stage: i64, change_id: i64) -> String {
    format!(r#"{{"stage_id":{stage},"change_id":{change_id}}}"#)
}

fn assert_error_contains(res: Result<RpcValue, shvrpc::rpcmessage::RpcError>, text: &str) {
    let err = res.expect_err("call should fail");
    assert!(err.to_string().contains(text), "{err}");
}

#[test]
fn late_entry_only_for_stages_not_run_yet() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;

        update_late_entry(&mut client, event_id, &new_entry(2, 5), "eve@example.com").await.expect("current stage");
        update_late_entry(&mut client, event_id, &new_entry(3, 5), "eve@example.com").await.expect("next stage");
        assert_error_contains(update_late_entry(&mut client, event_id, &new_entry(1, 5), "eve@example.com").await, "cannot be changed");
        assert_error_contains(update_late_entry(&mut client, event_id, &new_entry(1, 5), "olga").await, "cannot be changed");
        assert_error_contains(update_late_entry(&mut client, event_id, &new_entry(4, 5), "eve@example.com").await, "does not exist");
        assert_error_contains(update_late_entry(&mut client, event_id, &new_entry(0, 5), "eve@example.com").await, "does not exist");
    });
}

#[test]
fn late_entry_changed_only_by_author_or_organizer_while_pending() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        let id = update_late_entry(&mut client, event_id, &new_entry(2, 5), "eve@example.com").await.unwrap().as_int();

        // other users cannot change or drop it, a banned or anonymous one cannot even make one
        assert_permission_denied(update_late_entry(&mut client, event_id, &new_entry(2, 5), "qxanonymous").await);
        assert_permission_denied(update_late_entry(&mut client, event_id, &new_entry(2, 5), "qxanonymous:qxbroker").await);
        assert_permission_denied(update_late_entry(&mut client, event_id, &change_entry(2, id, 5), "mallory@example.com").await);
        assert_permission_denied(update_late_entry(&mut client, event_id, &drop_entry(2, id), "mallory@example.com").await);
        assert_permission_denied(update_late_entry(&mut client, event_id, &new_entry(2, 5), "bob").await);

        // the author and organizers can, but not to another run or class
        update_late_entry(&mut client, event_id, &change_entry(2, id, 5), "eve@example.com").await.expect("author changes");
        update_late_entry(&mut client, event_id, &change_entry(2, id, 5), "olga").await.expect("organizer changes");
        assert_error_contains(update_late_entry(&mut client, event_id, &change_entry(2, id, 6), "eve@example.com").await, "another run or class");
        assert_error_contains(update_late_entry(&mut client, event_id, &drop_entry(2, 999), "eve@example.com").await, "does not exist");

        // a resolved one cannot be changed by anybody
        let path = format!("eventctl/{event_id}/sql");
        // a logged-in competitor has no organizer rights
        assert_permission_denied(client.call(request(&path, "exec", &format!(r#"["UPDATE qxchanges SET status = 'Accepted' WHERE id = {id}",{{}}]"#), "eve@example.com", AccessLevel::Write)).await);
        client.call(request(&path, "exec", &format!(r#"["UPDATE qxchanges SET status = 'Accepted' WHERE id = {id}",{{}}]"#), "fanda", AccessLevel::Write)).await.unwrap();
        for user in ["eve@example.com", "olga"] {
            assert_error_contains(update_late_entry(&mut client, event_id, &change_entry(2, id, 5), user).await, "pending");
            assert_error_contains(update_late_entry(&mut client, event_id, &drop_entry(2, id), user).await, "pending");
        }

        // the author can drop their pending one
        let id = update_late_entry(&mut client, event_id, &new_entry(2, 5), "eve@example.com").await.unwrap().as_int();
        let res = update_late_entry(&mut client, event_id, &drop_entry(2, id), "eve@example.com").await.expect("author drops");
        assert_eq!(res, RpcValue::from(true));
    });
}

fn qxchanges_feed_request(event_id: i64, method: &str, param: &str, user: &str, access: AccessLevel) -> RpcMessage {
    request(&format!("eventctl/{event_id}/qxChangesFeed"), method, param, user, access)
}

async fn qxchanges_count(client: &mut TestClient, event_id: i64) -> i64 {
    let res = client.call(request(&format!("eventctl/{event_id}/sql"), "query", r#"["SELECT count(*) FROM qxchanges",{}]"#, "fanda", AccessLevel::Read)).await.unwrap();
    res.as_map()["rows"].as_list()[0].as_list()[0].as_int()
}

#[test]
fn late_entries_in_replica_mode_are_stored_in_feed() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        let api_token = read_api_token(&mut client, event_id, "fanda").await.unwrap();
        // a late entry replicated from the master DB
        let existing_id = update_late_entry(&mut client, event_id, &new_entry(2, 5), "eve@example.com").await.unwrap().as_int();
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let qxchanges_before = qxchanges_count(&mut client, event_id).await;
        client.signals.clear();
        client.broker_requests.clear();

        // the master DB is not reachable, the updates are queued
        assert_eq!(update_late_entry(&mut client, event_id, &new_entry(3, 6), "eve@example.com").await.unwrap(), RpcValue::from(1));
        let last_id_chng: Vec<_> = client.signals.iter()
            .filter(|sig| sig.method() == Some("lastIdChng"))
            .map(|sig| (sig.shv_path().unwrap_or_default().to_string(), sig.param().cloned().unwrap_or_else(RpcValue::null)))
            .collect();
        assert_eq!(last_id_chng, [(format!("eventctl/{event_id}/qxChangesFeed"), RpcValue::from(1))]);
        assert_eq!(update_late_entry(&mut client, event_id, &change_entry(2, existing_id, 5), "olga").await.unwrap(), RpcValue::from(true));
        assert_eq!(update_late_entry(&mut client, event_id, &drop_entry(2, existing_id), "eve@example.com").await.unwrap(), RpcValue::from(true));
        assert!(client.broker_requests.is_empty(), "{:?}", client.broker_requests);
        assert_eq!(qxchanges_count(&mut client, event_id).await, qxchanges_before);

        // unauthorized users are refused, the changes themselves are checked by QuickEvent
        assert_permission_denied(update_late_entry(&mut client, event_id, &new_entry(2, 5), "qxanonymous").await);
        assert_permission_denied(update_late_entry(&mut client, event_id, &new_entry(2, 5), "bob").await);
        assert_error_contains(update_late_entry(&mut client, event_id, r#"{"stage_id":2}"#, "eve@example.com").await, "Run or Class ID is required");
        assert_eq!(qxchanges_count(&mut client, event_id).await, qxchanges_before);

        // QuickEvent reads the feed
        let call = async |client: &mut TestClient, method: &str, param: &str| {
            client.call(with_api_token(qxchanges_feed_request(event_id, method, param, "qe", AccessLevel::Write), &api_token)).await.unwrap()
        };
        assert_eq!(call(&mut client, "lastId", "").await, RpcValue::from(3));
        let records = call(&mut client, "read", "[0,10]").await;
        let records = records.as_list();
        assert_eq!(records.len(), 3);
        let record = |ix: usize| records[ix].as_map();
        assert_eq!(record(0)["id"], RpcValue::from(1));
        assert_eq!(record(0)["user_id"].as_str(), "eve@example.com");
        assert_eq!(record(0)["stage_id"], RpcValue::from(3));
        assert!(record(0)["change_id"].is_null());
        assert_eq!(record(0)["data_type"].as_str(), "LateEntry");
        assert_eq!(record(0)["data"].to_cpon(), r#"{"kind":{"NewEntry":{"classId":6}},"lastname":"Novak"}"#);
        assert!(record(0)["created"].to_cpon().starts_with("d\""), "{}", record(0)["created"].to_cpon());
        assert_eq!(record(1)["user_id"].as_str(), "olga");
        assert_eq!(record(1)["change_id"], RpcValue::from(existing_id));
        assert_eq!(record(1)["data"].as_map()["lastname"].as_str(), "Dvorak");
        assert_eq!(record(2)["change_id"], RpcValue::from(existing_id));
        assert!(record(2)["data"].is_null());
        let res = call(&mut client, "read", "[1,1]").await;
        assert_eq!(res.as_list().iter().map(|r| r.as_map()["id"].as_int()).collect::<Vec<_>>(), [2]);

        // consumed records are trimmed, the last ID stays
        assert_eq!(call(&mut client, "trim", "2").await, RpcValue::from(2));
        let res = call(&mut client, "read", "[0,10]").await;
        assert_eq!(res.as_list().iter().map(|r| r.as_map()["id"].as_int()).collect::<Vec<_>>(), [3]);
        assert_eq!(call(&mut client, "lastId", "").await, RpcValue::from(3));
        update_late_entry(&mut client, event_id, &new_entry(3, 6), "eve@example.com").await.unwrap();
        assert_eq!(call(&mut client, "lastId", "").await, RpcValue::from(4));
    });
}

#[test]
fn late_entries_feed_access_rights() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;

        let res = client.call(request(&format!("eventctl/{event_id}"), "ls", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""qxChangesFeed""#), "{}", res.to_cpon());
        let res = client.call(qxchanges_feed_request(event_id, "dir", "", "fanda", AccessLevel::Browse)).await.unwrap().to_cpon();
        for method in ["lastId", "read", "trim", "lastIdChng"] {
            assert!(res.contains(&format!(r#""{method}""#)), "{method}: {res}");
        }

        // QuickEvent consumes the feed in Replica DB mode
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        for (method, param) in [("lastId", ""), ("read", "[0,10]"), ("trim", "0")] {
            // neither a competitor nor an organizer member can access the feed
            for user in ["eve@example.com", "olga", "qxanonymous"] {
                assert_permission_denied(client.call(qxchanges_feed_request(event_id, method, param, user, AccessLevel::Write)).await);
            }
            client.call(qxchanges_feed_request(event_id, method, param, "fanda", AccessLevel::Write)).await.expect("owner");
            client.call(qxchanges_feed_request(event_id, method, param, "admin", AccessLevel::Service)).await.expect("admin");
        }
        assert!(client.call(qxchanges_feed_request(event_id, "read", "[-1,10]", "fanda", AccessLevel::Write)).await.is_err());
        assert!(client.call(qxchanges_feed_request(event_id, "write", "", "fanda", AccessLevel::Write)).await.is_err());

        // changes left in the feed are applied by qxeventd in Master DB mode, QuickEvent must not trim them
        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        assert_error_contains(client.call(qxchanges_feed_request(event_id, "trim", "0", "fanda", AccessLevel::Write)).await, "Master DB mode");
        client.call(qxchanges_feed_request(event_id, "read", "[0,10]", "fanda", AccessLevel::Write)).await.expect("read in Master DB mode");

        // the feed is a part of the opened event API
        client.call(request(&format!("eventctl/{event_id}"), "close", "", "fanda", AccessLevel::Write)).await.unwrap();
        assert_error_contains(client.call(qxchanges_feed_request(event_id, "lastId", "", "fanda", AccessLevel::Write)).await, "not open");
    });
}

async fn query_rows(client: &mut TestClient, event_id: i64, query: &str) -> Vec<RpcValue> {
    let param = RpcValue::from(vec![RpcValue::from(query), RpcValue::from(shvproto::Map::new())]).to_cpon();
    let res = client.call(request(&format!("eventctl/{event_id}/sql"), "query", &param, "fanda", AccessLevel::Read)).await.unwrap();
    res.as_map()["rows"].as_list().to_vec()
}

#[test]
fn changes_queued_in_replica_mode_are_applied_in_master_mode() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        // the current stage 2 has not started yet
        for (stage, start) in [(1, "2020-01-01T10:00:00+01:00"), (2, "2099-01-01T10:00:00+01:00"), (3, "2099-01-02T10:00:00+01:00")] {
            let sql = format!(r#"["INSERT OR REPLACE INTO config (id, cvalue) VALUES ('stage.{stage}.startDateTime', '{start}')",{{}}]"#);
            client.call(request(&format!("eventctl/{event_id}/sql"), "exec", &sql, "fanda", AccessLevel::Write)).await.unwrap();
        }
        let existing_id = update_late_entry(&mut client, event_id, &new_entry(2, 5), "eve@example.com").await.unwrap().as_int();
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let qxchanges_before = qxchanges_count(&mut client, event_id).await;

        update_late_entry(&mut client, event_id, &new_entry(3, 6), "eve@example.com").await.unwrap();
        update_late_entry(&mut client, event_id, &change_entry(2, existing_id, 5), "olga").await.unwrap();
        // a read card is queued among the late entries
        let api_token = read_api_token(&mut client, event_id, "fanda").await.unwrap();
        assert_eq!(client.call(push_read_card_request(&api_token, &read_card_cpon(8001234), "reader")).await.unwrap(), RpcValue::from(3));
        update_late_entry(&mut client, event_id, &new_entry(2, 7), "eve@example.com").await.unwrap();
        // queued updates were authorized, they are applied as they are
        client.call(request(&format!("eventctl/{event_id}"), "updateLateEntry", &drop_entry(2, existing_id), "admin", AccessLevel::Service)).await.unwrap();
        assert_eq!(qxchanges_count(&mut client, event_id).await, qxchanges_before);

        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        let rows = query_rows(&mut client, event_id, "SELECT user_id, stage_id, foreign_table, foreign_id, data FROM qxchanges WHERE data_type = 'LateEntry' ORDER BY id").await;
        let rows: Vec<_> = rows.iter().map(|row| row.to_cpon()).collect();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows[0].starts_with(r#"["eve@example.com",3,"classes",6,"#) && rows[0].contains("Novak"), "{}", rows[0]);
        assert!(rows[1].starts_with(r#"["eve@example.com",2,"classes",7,"#), "{}", rows[1]);

        // the read card is written to the stage being run when it was pushed
        let cards = query_rows(&mut client, event_id, "SELECT siId, stageId FROM cards").await;
        assert_eq!(cards.iter().map(|row| row.to_cpon()).collect::<Vec<_>>(), ["[8001234,1]"]);

        // all the changes are consumed
        let feed = client.call(qxchanges_feed_request(event_id, "read", "[0,10]", "fanda", AccessLevel::Write)).await.unwrap();
        assert!(feed.as_list().is_empty(), "{}", feed.to_cpon());
        assert_eq!(client.call(qxchanges_feed_request(event_id, "lastId", "", "fanda", AccessLevel::Write)).await.unwrap(), RpcValue::from(5));

        // switching the mode again does not apply anything twice
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        assert_eq!(qxchanges_count(&mut client, event_id).await, qxchanges_before + 1);
        assert_eq!(query_rows(&mut client, event_id, "SELECT count(*) FROM cards").await[0].as_list()[0], RpcValue::from(1));
    });
}

#[test]
fn queued_change_failing_to_apply_does_not_block_replay() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let qxchanges_before = qxchanges_count(&mut client, event_id).await;
        // the second pending change of the same run violates the qxchanges unique index when applied
        let run_entry = r#"{"stage_id":2,"late_entry":{"kind":{"Update":{"runId":9}},"lastname":"Novak"}}"#;
        update_late_entry(&mut client, event_id, run_entry, "eve@example.com").await.unwrap();
        update_late_entry(&mut client, event_id, run_entry, "olga").await.unwrap();
        update_late_entry(&mut client, event_id, &new_entry(3, 6), "eve@example.com").await.unwrap();

        // the replay stops on the failing change, it is trimmed and lost, the following one is kept
        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        assert_eq!(qxchanges_count(&mut client, event_id).await, qxchanges_before + 1);
        let feed = client.call(qxchanges_feed_request(event_id, "read", "[0,10]", "fanda", AccessLevel::Write)).await.unwrap();
        assert_eq!(feed.as_list().len(), 1, "{}", feed.to_cpon());

        // the next replay applies the rest
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        let rows = query_rows(&mut client, event_id, "SELECT foreign_table, foreign_id FROM qxchanges WHERE data_type = 'LateEntry' ORDER BY id").await;
        assert_eq!(rows.iter().map(|row| row.to_cpon()).collect::<Vec<_>>(), [r#"["runs",9]"#, r#"["classes",6]"#]);
        let feed = client.call(qxchanges_feed_request(event_id, "read", "[0,10]", "fanda", AccessLevel::Write)).await.unwrap();
        assert!(feed.as_list().is_empty(), "{}", feed.to_cpon());
    });
}

#[test]
fn late_entries_queued_in_replica_mode_are_applied_when_closed_event_is_opened() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let qxchanges_before = qxchanges_count(&mut client, event_id).await;
        update_late_entry(&mut client, event_id, &new_entry(3, 6), "eve@example.com").await.unwrap();
        client.call(request(&format!("eventctl/{event_id}"), "close", "", "fanda", AccessLevel::Write)).await.unwrap();

        set_db_mode(&mut client, event_id, "Master", "fanda").await.unwrap();
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(qxchanges_count(&mut client, event_id).await, qxchanges_before + 1);
        let feed = client.call(qxchanges_feed_request(event_id, "read", "[0,10]", "fanda", AccessLevel::Write)).await.unwrap();
        assert!(feed.as_list().is_empty(), "{}", feed.to_cpon());
    });
}

async fn update_run(client: &mut TestClient, event_id: i64, param: &str, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request(&format!("eventctl/{event_id}"), "updateRun", param, user, AccessLevel::Write)).await
}

async fn update_competitor(client: &mut TestClient, event_id: i64, param: &str, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request(&format!("eventctl/{event_id}"), "updateCompetitor", param, user, AccessLevel::Write)).await
}

/// Like [`open_event_for_late_entries`], with run 10 of competitor 1 and run 11 without a competitor.
async fn open_event_with_runs(client: &mut TestClient) -> i64 {
    let event_id = open_event_for_late_entries(client).await;
    for sql in [
        "INSERT INTO competitors (id, firstName, lastName, registration) VALUES (1, 'Jan', 'Novak', 'ABC1234')",
        "INSERT INTO runs (id, competitorId, stageId, siId, startTimeMs) VALUES (10, 1, 2, 777, 60000), (11, NULL, 2, 888, 0)",
    ] {
        client.call(request(&format!("eventctl/{event_id}/sql"), "exec", &format!(r#"["{sql}",{{}}]"#), "fanda", AccessLevel::Write)).await.unwrap();
    }
    client.signals.clear();
    event_id
}

async fn read_run(client: &mut TestClient, event_id: i64, run_id: i64) -> String {
    let sql = format!(r#"["SELECT lastName, registration, runs.siId, startTimeMs, finishTimeMs, timeMs, misPunch, disqualified FROM runs LEFT JOIN competitors ON competitors.id = competitorId WHERE runs.id = {run_id}",{{}}]"#);
    let res = client.call(request(&format!("eventctl/{event_id}/sql"), "query", &sql, "fanda", AccessLevel::Read)).await.unwrap();
    res.as_map()["rows"].as_list()[0].to_cpon()
}

#[test]
fn update_run_and_competitor_change_only_their_record() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;

        let param = r#"{"run_id":10,"run":{"siid":null,"finishtimems":100000,"timems":40000,"mispunch":true},"op":"Update"}"#;
        assert_eq!(update_run(&mut client, event_id, param, "olga").await.unwrap(), RpcValue::from(true));
        assert_eq!(read_run(&mut client, event_id, 10).await, r#"["Novak","ABC1234",null,60000,100000,40000,1,1]"#);

        let param = r#"{"competitor_id":1,"competitor":{"lastname":"Dvorak","registration":null},"op":"Update"}"#;
        assert_eq!(update_competitor(&mut client, event_id, param, "olga").await.unwrap(), RpcValue::from(true));
        assert_eq!(read_run(&mut client, event_id, 10).await, r#"["Dvorak",null,null,60000,100000,40000,1,1]"#);

        let recchngs = take_recchng_signals(&mut client, event_id);
        let recchngs = recchngs.iter().map(|r| r.as_map()).map(|r| (r["table"].as_str(), r["id"].as_int(), r["op"].as_str(), r["record"].to_cpon())).collect::<Vec<_>>();
        assert_eq!(recchngs, [
            ("runs", 10, "Update", r#"{"finishtimems":100000,"mispunch":true,"siid":null,"timems":40000}"#.to_string()),
            ("competitors", 1, "Update", r#"{"lastname":"Dvorak","registration":null}"#.to_string()),
        ]);
    });
}

#[test]
fn rejected_update_run_and_competitor_change_nothing() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;
        let orig = read_run(&mut client, event_id, 10).await;

        assert_error_contains(update_run(&mut client, event_id, r#"{"run_id":10,"run":{},"op":"Update"}"#, "olga").await, "Nothing to update");
        assert_error_contains(update_run(&mut client, event_id, r#"{"run_id":99,"run":{"siid":1},"op":"Update"}"#, "olga").await, "does not exist");
        assert!(update_run(&mut client, event_id, r#"{"run_id":10,"run":{"relayid":1},"op":"Update"}"#, "olga").await.is_err());
        assert_error_contains(update_competitor(&mut client, event_id, r#"{"competitor_id":1,"competitor":{},"op":"Update"}"#, "olga").await, "Nothing to update");
        assert_error_contains(update_competitor(&mut client, event_id, r#"{"competitor_id":99,"competitor":{"lastname":"X"},"op":"Update"}"#, "olga").await, "does not exist");
        assert!(update_competitor(&mut client, event_id, r#"{"competitor_id":1,"competitor":{"importid":1},"op":"Update"}"#, "olga").await.is_err());

        for op in ["Update", "Delete"] {
            assert_error_contains(update_run(&mut client, event_id, &format!(r#"{{"run":{{"siid":1}},"op":"{op}"}}"#), "olga").await, "requires the record ID");
            assert_error_contains(update_competitor(&mut client, event_id, &format!(r#"{{"competitor":{{"lastname":"X"}},"op":"{op}"}}"#), "olga").await, "requires the record ID");
        }
        assert_error_contains(update_run(&mut client, event_id, r#"{"op":"Insert"}"#, "olga").await, "Nothing to insert");
        assert_error_contains(update_run(&mut client, event_id, r#"{"run_id":99,"op":"Delete"}"#, "olga").await, "does not exist");
        assert_error_contains(update_competitor(&mut client, event_id, r#"{"competitor_id":99,"op":"Delete"}"#, "olga").await, "does not exist");
        // ID is already used
        update_run(&mut client, event_id, r#"{"run_id":10,"run":{"siid":1},"op":"Insert"}"#, "olga").await.expect_err("duplicate ID");
        // the competitor still has a run
        update_competitor(&mut client, event_id, r#"{"competitor_id":1,"op":"Delete"}"#, "olga").await.expect_err("competitor with a run");

        assert_eq!(read_run(&mut client, event_id, 10).await, orig);
        assert!(take_recchng_signals(&mut client, event_id).is_empty());
    });
}

#[test]
fn insert_and_delete_run_and_competitor() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;

        let competitor_id = update_competitor(&mut client, event_id, r#"{"competitor":{"lastname":"Dvorak"},"op":"Insert"}"#, "olga").await.unwrap().as_int();
        assert_eq!(competitor_id, 2);
        let param = format!(r#"{{"run":{{"competitorid":{competitor_id},"stageid":3,"siid":5}},"op":"Insert"}}"#);
        let run_id = update_run(&mut client, event_id, &param, "olga").await.unwrap().as_int();
        assert_eq!(run_id, 12);
        assert_eq!(read_run(&mut client, event_id, run_id).await, r#"["Dvorak",null,5,null,null,null,0,0]"#);
        // with the ID given
        assert_eq!(update_run(&mut client, event_id, r#"{"run_id":50,"run":{"stageid":1},"op":"Insert"}"#, "olga").await.unwrap(), RpcValue::from(50));

        assert_eq!(update_run(&mut client, event_id, &format!(r#"{{"run_id":{run_id},"op":"Delete"}}"#), "olga").await.unwrap(), RpcValue::from(true));
        assert_eq!(update_competitor(&mut client, event_id, &format!(r#"{{"competitor_id":{competitor_id},"op":"Delete"}}"#), "olga").await.unwrap(), RpcValue::from(true));
        assert!(query_rows(&mut client, event_id, "SELECT id FROM runs WHERE id = 12 UNION ALL SELECT id FROM competitors WHERE id = 2").await.is_empty());

        let recchngs = take_recchng_signals(&mut client, event_id);
        let recchngs = recchngs.iter().map(|r| r.as_map()).map(|r| (r["table"].as_str(), r["id"].as_int(), r["op"].as_str(), r["record"].to_cpon())).collect::<Vec<_>>();
        assert_eq!(recchngs, [
            ("competitors", 2, "Insert", r#"{"lastname":"Dvorak"}"#.to_string()),
            ("runs", 12, "Insert", r#"{"competitorid":2,"siid":5,"stageid":3}"#.to_string()),
            ("runs", 50, "Insert", r#"{"id":50,"stageid":1}"#.to_string()),
            ("runs", 12, "Delete", "null".to_string()),
            ("competitors", 2, "Delete", "null".to_string()),
        ]);
    });
}

#[test]
fn insert_and_delete_in_replica_mode_go_to_remote_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        client.remote_sql = Some(|method, _| if method == "create" { 77.into() } else { true.into() });
        client.broker_requests.clear();
        client.signals.clear();

        let res = update_competitor(&mut client, event_id, r#"{"competitor":{"lastname":"Dvorak"},"op":"Insert","issuer":"me"}"#, "olga").await.unwrap();
        assert_eq!(res, RpcValue::from(77));
        let res = update_run(&mut client, event_id, r#"{"run_id":10,"op":"Delete","issuer":"me"}"#, "olga").await.unwrap();
        assert_eq!(res, RpcValue::from(true));

        let path = format!("test/qx/remotedb/{event_id}/sql");
        let requests = client.broker_requests.iter()
            .filter(|rq| rq.shv_path() == Some(path.as_str()))
            .map(|rq| (rq.method().unwrap(), rq.param().unwrap().to_cpon()))
            .collect::<Vec<_>>();
        assert_eq!(requests, [
            ("create", r#"{"issuer":"me","record":{"lastname":"Dvorak"},"table":"competitors"}"#.to_string()),
            ("delete", r#"{"id":10,"issuer":"me","table":"runs"}"#.to_string()),
        ]);
        // the replica is changed by recchng of the remote DB only
        assert_eq!(query_rows(&mut client, event_id, "SELECT id FROM runs WHERE id = 10").await.len(), 1);
        assert!(take_recchng_signals(&mut client, event_id).is_empty());
    });
}

#[test]
fn update_run_and_competitor_in_replica_mode_go_to_remote_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let orig = read_run(&mut client, event_id, 10).await;
        let run_param = r#"{"run_id":10,"run":{"siid":null},"op":"Update","issuer":"me"}"#;
        let competitor_param = r#"{"competitor_id":1,"competitor":{"lastname":"Dvorak"},"op":"Update","issuer":"me"}"#;

        // remote DB not available
        update_run(&mut client, event_id, run_param, "olga").await.expect_err("remote DB error is reported");
        update_competitor(&mut client, event_id, competitor_param, "olga").await.expect_err("remote DB error is reported");

        client.remote_sql = Some(|_, _| true.into());
        client.broker_requests.clear();
        client.signals.clear();
        assert_eq!(update_run(&mut client, event_id, run_param, "olga").await.unwrap(), RpcValue::from(true));
        assert_eq!(update_competitor(&mut client, event_id, competitor_param, "olga").await.unwrap(), RpcValue::from(true));
        let path = format!("test/qx/remotedb/{event_id}/sql");
        let requests = client.broker_requests.iter()
            .filter(|rq| rq.shv_path() == Some(path.as_str()))
            .map(|rq| (rq.method().unwrap(), rq.param().unwrap().to_cpon()))
            .collect::<Vec<_>>();
        assert_eq!(requests, [
            ("update", r#"{"id":10,"issuer":"me","record":{"siid":null},"table":"runs"}"#.to_string()),
            ("update", r#"{"id":1,"issuer":"me","record":{"lastname":"Dvorak"},"table":"competitors"}"#.to_string()),
        ]);

        // the replica is changed by recchng of the remote DB only
        assert_eq!(read_run(&mut client, event_id, 10).await, orig);
        assert!(take_recchng_signals(&mut client, event_id).is_empty());

        // record not found in the remote DB
        client.remote_sql = Some(|_, _| false.into());
        assert_error_contains(update_run(&mut client, event_id, run_param, "olga").await, "does not exist");
        assert_error_contains(update_competitor(&mut client, event_id, competitor_param, "olga").await, "does not exist");
    });
}

/// Params of `transactionBatch` swapping start times of the runs 10 and 11
const SWAP_STARTS: &str = concat!(
    r#"{"commands":[{"Update":{"expected":{"starttimems":60000},"id":10,"record":{"starttimems":0},"table":"runs"}},"#,
    r#"{"Update":{"expected":{"starttimems":0},"id":11,"record":{"starttimems":60000},"table":"runs"}}],"issuer":"me"}"#,
);

async fn transaction_batch(client: &mut TestClient, event_id: i64, param: &str, user: &str) -> Result<RpcValue, shvrpc::rpcmessage::RpcError> {
    client.call(request(&format!("eventctl/{event_id}"), "transactionBatch", param, user, AccessLevel::Write)).await
}

#[test]
fn transaction_batch_swaps_starts_in_master_mode() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;

        assert_permission_denied(transaction_batch(&mut client, event_id, SWAP_STARTS, "eve@example.com").await);
        assert_eq!(transaction_batch(&mut client, event_id, SWAP_STARTS, "olga").await.unwrap().to_cpon(), "[10,11]");
        let swapped = [r#"["Novak","ABC1234",777,0,null,null,0,0]"#, r#"[null,null,888,60000,null,null,0,0]"#];
        let runs = [read_run(&mut client, event_id, 10).await, read_run(&mut client, event_id, 11).await];
        assert_eq!(runs, swapped);
        assert_eq!(take_recchng_signals(&mut client, event_id).len(), 2);

        // the start times are not the expected ones anymore
        assert_error_contains(transaction_batch(&mut client, event_id, SWAP_STARTS, "olga").await, "changed in the meantime");
        let param = r#"{"commands":[{"Delete":{"table":"runs","id":10}},{"Delete":{"table":"classes","id":1}}]}"#;
        assert_error_contains(transaction_batch(&mut client, event_id, param, "olga").await, "Batch command 1: Table classes cannot be changed");
        let runs = [read_run(&mut client, event_id, 10).await, read_run(&mut client, event_id, 11).await];
        assert_eq!(runs, swapped);
        assert!(take_recchng_signals(&mut client, event_id).is_empty());

        set_db_mode(&mut client, event_id, "ReadOnly", "fanda").await.unwrap();
        assert_error_contains(transaction_batch(&mut client, event_id, SWAP_STARTS, "olga").await, "cannot be updated");
    });
}

#[test]
fn transaction_batch_in_replica_mode_goes_to_remote_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let orig = read_run(&mut client, event_id, 10).await;
        transaction_batch(&mut client, event_id, SWAP_STARTS, "olga").await.expect_err("remote DB error is reported");

        client.remote_sql = Some(|_, _| vec![RpcValue::from(10), RpcValue::from(11)].into());
        client.broker_requests.clear();
        client.signals.clear();
        assert_eq!(transaction_batch(&mut client, event_id, SWAP_STARTS, "olga").await.unwrap().to_cpon(), "[10,11]");
        // not allowed change does not get to the remote DB
        let param = r#"{"commands":[{"Delete":{"table":"classes","id":1}}]}"#;
        assert_error_contains(transaction_batch(&mut client, event_id, param, "olga").await, "cannot be changed");
        let path = format!("test/qx/remotedb/{event_id}/sql");
        let requests = client.broker_requests.iter()
            .filter(|rq| rq.shv_path() == Some(path.as_str()))
            .map(|rq| (rq.method().unwrap(), rq.param().unwrap().to_cpon()))
            .collect::<Vec<_>>();
        assert_eq!(requests, [("transactionBatch", SWAP_STARTS.to_string())]);

        // the replica is changed by recchng of the remote DB only
        assert_eq!(read_run(&mut client, event_id, 10).await, orig);
        assert!(take_recchng_signals(&mut client, event_id).is_empty());
    });
}

#[test]
fn update_run_and_competitor_only_by_organizer_in_writable_mode() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;
        let run_param = r#"{"run_id":10,"run":{"siid":1},"op":"Update"}"#;
        let competitor_param = r#"{"competitor_id":1,"competitor":{"lastname":"X"},"op":"Update"}"#;

        for user in ["eve@example.com", "qxanonymous"] {
            assert_permission_denied(update_run(&mut client, event_id, run_param, user).await);
            assert_permission_denied(update_competitor(&mut client, event_id, competitor_param, user).await);
        }
        update_run(&mut client, event_id, run_param, "bob").await.expect_err("banned user");
        update_competitor(&mut client, event_id, competitor_param, "bob").await.expect_err("banned user");
        update_run(&mut client, event_id, run_param, "olga").await.expect("organizer");
        update_competitor(&mut client, event_id, competitor_param, "olga").await.expect("organizer");
        set_db_mode(&mut client, event_id, "ReadOnly", "fanda").await.unwrap();
        assert_error_contains(update_run(&mut client, event_id, run_param, "olga").await, "cannot be updated");
        assert_error_contains(update_competitor(&mut client, event_id, competitor_param, "olga").await, "cannot be updated");
    });
}

fn read_card_cpon(card_number: i64) -> String {
    format!(r#"{{"cardNumber":{card_number},"checkTime":null,"startTime":36060000,"finishTime":37000999,"punches":[{{"code":31,"time":36100250}},{{"code":32,"time":36200000}}]}}"#)
}

fn push_read_card_request(api_token: &str, card: &str, user: &str) -> RpcMessage {
    with_api_token(request("eventctl", "pushReadCard", &format!(r#"{{"card":{card}}}"#), user, AccessLevel::Read), api_token)
}

fn push_read_card_with_sender_request(api_token: &str, card: &str, sender: &str, user: &str) -> RpcMessage {
    with_api_token(request("eventctl", "pushReadCard", &format!(r#"{{"card":{card},"sender":"{sender}"}}"#), user, AccessLevel::Read), api_token)
}

#[test]
fn push_read_card_in_replica_mode_is_queued_in_qxchanges_feed() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        let api_token = read_api_token(&mut client, event_id, "fanda").await.unwrap();
        set_db_mode(&mut client, event_id, "Replica", "fanda").await.unwrap();
        let res = client.call(request("eventctl", "dir", "", "fanda", AccessLevel::Browse)).await.unwrap();
        assert!(res.to_cpon().contains(r#""pushReadCard""#), "{}", res.to_cpon());

        // the event is opened by the push
        client.call(request(&format!("eventctl/{event_id}"), "close", "", "fanda", AccessLevel::Write)).await.unwrap();
        client.signals.clear();
        let res = client.call(push_read_card_request(&api_token, &read_card_cpon(8001234), "reader")).await.expect("push read card");
        assert_eq!(res, RpcValue::from(1));
        let last_id_chng: Vec<_> = client.signals.iter()
            .filter(|sig| sig.method() == Some("lastIdChng"))
            .map(|sig| (sig.shv_path().unwrap_or_default().to_string(), sig.param().cloned().unwrap_or_else(RpcValue::null)))
            .collect();
        assert_eq!(last_id_chng, [(format!("eventctl/{event_id}/qxChangesFeed"), RpcValue::from(1))]);
        assert_eq!(client.call(push_read_card_with_sender_request(&api_token, &read_card_cpon(8005678), "finish", "reader")).await.unwrap(), RpcValue::from(2));

        // invalid or missing token, banned user or invalid param is refused
        let card = read_card_cpon(1);
        let push = |api_token: &str, card: &str, user: &str| push_read_card_request(api_token, card, user);
        assert_error_contains(client.call(push("invalid", &card, "reader")).await, "API token not found");
        assert_error_contains(client.call(request("eventctl", "pushReadCard", &format!(r#"{{"card":{card}}}"#), "reader", AccessLevel::Read)).await, "qx_api_token");
        assert_permission_denied(client.call(push(&api_token, &card, "bob")).await);
        for param in ["", r#"{"sender":"finish"}"#] {
            client.call(with_api_token(request("eventctl", "pushReadCard", param, "reader", AccessLevel::Read), &api_token)).await.expect_err("missing card");
        }
        client.call(push(&api_token, r#"{"cardNumber":1}"#, "reader")).await.expect_err("incomplete card");
        assert_error_contains(client.call(push(&api_token, r#"{"cardNumber":1,"finishTime":86400000,"punches":[]}"#, "reader")).await, "finishTime");

        // QuickEvent reads the feed
        let call = async |client: &mut TestClient, method: &str, param: &str| {
            client.call(with_api_token(qxchanges_feed_request(event_id, method, param, "qe", AccessLevel::Write), &api_token)).await
        };
        assert_eq!(call(&mut client, "lastId", "").await.unwrap(), RpcValue::from(2));
        assert_eq!(call(&mut client, "count", "").await.unwrap(), RpcValue::from(2));
        let records = call(&mut client, "read", "[0,10]").await.unwrap();
        let records = records.as_list();
        assert_eq!(records.len(), 2);
        let record = records[0].as_map();
        assert_eq!(record["id"], RpcValue::from(1));
        assert_eq!(record["user_id"].as_str(), "reader");
        assert!(record["stage_id"].is_null());
        assert_eq!(record["data_type"].as_str(), "ReadCard");
        assert_eq!(record["data"], RpcValue::from_cpon(read_card_cpon(8001234)).unwrap());
        assert!(record["created"].to_cpon().starts_with("d\""), "{}", record["created"].to_cpon());
        assert!(record["sender"].is_null());
        // the sender is next to the card data, not in them
        let record = records[1].as_map();
        assert_eq!(record["sender"].as_str(), "finish");
        assert_eq!(record["data"], RpcValue::from_cpon(read_card_cpon(8005678)).unwrap());
        assert_eq!(call(&mut client, "trim", "1").await.unwrap(), RpcValue::from(1));
        assert_eq!(call(&mut client, "count", "").await.unwrap(), RpcValue::from(1));

        // only the owner or the API token holder can read the feed
        for user in ["eve@example.com", "reader"] {
            assert_permission_denied(client.call(qxchanges_feed_request(event_id, "read", "[0,10]", user, AccessLevel::Write)).await);
        }
        client.call(qxchanges_feed_request(event_id, "read", "[0,10]", "fanda", AccessLevel::Write)).await.expect("owner");
        assert_eq!(query_rows(&mut client, event_id, "SELECT count(*) FROM cards").await[0].as_list()[0], RpcValue::from(0));
    });
}

#[test]
fn push_read_card_in_master_mode_is_written_to_event_db() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_for_late_entries(&mut client).await;
        let api_token = read_api_token(&mut client, event_id, "fanda").await.unwrap();
        client.signals.clear();

        // the sender is accepted, but it is not stored in the card data
        let card_id = client.call(push_read_card_with_sender_request(&api_token, &read_card_cpon(8001234), "finish", "reader")).await.expect("push read card").as_int();
        let rows = query_rows(&mut client, event_id, &format!(
            "SELECT runId, stageId, stationNumber, siId, checkTime, startTime, finishTime, punches, data FROM cards WHERE id = {card_id}")).await;
        assert_eq!(rows.len(), 1);
        // the card is written like QuickEvent does it, to the current stage, times in seconds, no time is 0xEEEE,
        // the punch is [code, seconds, msec], the whole card is JSON in data
        assert_eq!(rows[0].to_cpon(), r#"[null,2,0,8001234,61166,36060,37000,"[[31,36100,250],[32,36200,0]]","{\"cardNumber\":8001234,\"checkTime\":null,\"startTime\":36060000,\"finishTime\":37000999,\"punches\":[{\"code\":31,\"time\":36100250},{\"code\":32,\"time\":36200000}]}"]"#);
        assert!(client.signals.iter().any(|sig| sig.method() == Some("recchng")), "{:?}", client.signals);
        assert!(!client.signals.iter().any(|sig| sig.method() == Some("lastIdChng")), "{:?}", client.signals);

        // nothing is queued
        let feed = client.call(qxchanges_feed_request(event_id, "lastId", "", "fanda", AccessLevel::Write)).await.unwrap();
        assert_eq!(feed, RpcValue::from(0));

        // cards cannot be pushed to a read only event DB
        set_db_mode(&mut client, event_id, "ReadOnly", "fanda").await.unwrap();
        assert_error_contains(client.call(push_read_card_request(&api_token, &read_card_cpon(8001234), "reader")).await, "ReadOnly DB mode");
    });
}

#[test]
fn push_read_card_in_master_mode_sets_run_result() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = open_event_with_runs(&mut client).await;
        for sql in [
            "INSERT INTO config (id, cvalue) VALUES ('stage.2.startDateTime', '2026-12-01T10:00:00+01:00')",
            "INSERT INTO codes (id, code) VALUES (1, 31), (2, 32), (3, 33)",
            "INSERT INTO courses (id, name) VALUES (1, 'A'), (2, 'B')",
            "INSERT INTO coursecodes (courseId, position, codeId) VALUES (1, 1, 1), (1, 2, 2), (2, 1, 1), (2, 2, 3)",
            "UPDATE runs SET courseId = id - 9",
        ] {
            client.call(request(&format!("eventctl/{event_id}/sql"), "exec", &format!(r#"["{sql}",{{}}]"#), "fanda", AccessLevel::Write)).await.unwrap();
        }
        let api_token = read_api_token(&mut client, event_id, "fanda").await.unwrap();
        client.signals.clear();

        // the start is punched 1 min after the stage start
        let card_id = client.call(push_read_card_request(&api_token, &read_card_cpon(777), "reader")).await.unwrap().as_int();
        assert_eq!(read_run(&mut client, event_id, 10).await, r#"["Novak","ABC1234",777,60000,1000999,940999,0,0]"#);
        let recchngs = take_recchng_signals(&mut client, event_id);
        let recchngs = recchngs.iter().map(|r| r.as_map()).map(|r| (r["table"].as_str(), r["id"].as_int(), r["op"].as_str())).collect::<Vec<_>>();
        assert_eq!(recchngs, [("runs", 10, "Update"), ("cards", card_id, "Insert")]);

        // control 33 is missing
        client.call(push_read_card_request(&api_token, &read_card_cpon(888), "reader")).await.unwrap();
        assert_eq!(read_run(&mut client, event_id, 11).await, r#"[null,null,888,60000,1000999,940999,1,1]"#);
        let cards = query_rows(&mut client, event_id, "SELECT runId, runIdAssignTS IS NOT NULL, runIdAssignError FROM cards ORDER BY id").await;
        assert_eq!(cards.iter().map(|row| row.to_cpon()).collect::<Vec<_>>(), ["[10,1,null]", r#"[11,1,"Missing codes: 2-33"]"#]);
    });
}

#[test]
fn list_methods_returns_minimal_roles() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let (event_id, api_token) = create_event(&mut client, "fanda").await;
        let members = r#"{"members":{"olga":"Organizer","bob@example.com":"Banned"}}"#;
        update_event_record(&mut client, event_id, &format!(r#"{{"config":{members}}}"#), "fanda").await.unwrap();
        let path = format!("eventctl/{event_id}");
        let list = |user: &str, access: AccessLevel| request(&path, "listMethods", "", user, access);
        // one method for each role
        let methods = [
            (format!("{path}/sql"), "query", "Anyone"),
            (path.clone(), "updateLateEntry", "LoggedIn"),
            (path.clone(), "updateRun", "Organizer"),
            (format!("{path}/config/**"), "set", "TokenHolder"),
            ("eventctl".to_string(), "deleteEvent", "Owner"),
        ];

        // caller, their role and how many of the methods above they can call
        let token = |rq: RpcMessage| with_api_token(rq, &api_token);
        for (rq, role, callable_count) in [
            (list("eve", AccessLevel::Config), Some("Anyone"), 1),
            (list("eve@example.com", AccessLevel::Write), Some("LoggedIn"), 2),
            (list("olga", AccessLevel::Write), Some("Organizer"), 3),
            (token(list("olga", AccessLevel::Write)), Some("TokenHolder"), 4),
            (token(list("fanda", AccessLevel::Write)), Some("Owner"), 5),
            // no role, only the public methods are callable
            (token(list("bob@example.com", AccessLevel::Write)), None, 1),
            (with_api_token(list("fanda", AccessLevel::Write), "invalid"), None, 1),
            // the super user is one regardless of the members and the token
            (with_api_token(list("bob@example.com", AccessLevel::Service), "invalid"), Some("SuperUser"), 5),
        ] {
            let res = client.call(rq).await.unwrap();
            let res = res.as_map();
            match role {
                Some(role) => assert_eq!(res["role"].as_str(), role),
                None => assert!(res["role"].is_null(), "{}", res["role"]),
            }
            for (ix, (path, method, min_role)) in methods.iter().enumerate() {
                let item = res["methods"].as_list().iter().map(RpcValue::as_map)
                    .find(|item| item["path"].as_str() == path && item["method"].as_str() == *method)
                    .unwrap_or_else(|| panic!("{path}:{method} is not listed"));
                assert_eq!(item["min_role"].as_str(), *min_role, "{path}:{method}");
                assert_eq!(item["callable"].as_bool(), ix < callable_count, "{path}:{method} for {role:?}");
            }
        }

        // createEvent, createEventOrisImport and the methods which are not for Anyone, except pushReadCard, need the Write access level
        for (access, callable) in [(AccessLevel::Read, false), (AccessLevel::Write, true)] {
            let res = client.call(list("eve", access)).await.unwrap();
            let item = res.as_map()["methods"].as_list().iter().map(RpcValue::as_map).find(|item| item["method"].as_str() == "createEvent").unwrap().clone();
            assert_eq!(item["callable"].as_bool(), callable);
        }
        let res = client.call(list("fanda", AccessLevel::Read)).await.unwrap();
        for item in res.as_map()["methods"].as_list().iter().map(RpcValue::as_map) {
            let callable = match item["method"].as_str() {
                "createEvent" | "createEventOrisImport" => false,
                "pushReadCard" => true,
                _ => item["min_role"].as_str() == "Anyone",
            };
            assert_eq!(item["callable"].as_bool(), callable, "{}:{}", item["path"], item["method"]);
        }
        // not even the owner can call them with Read
        let update = |access| request("eventctl", "updateEventRecord", &format!(r#"{{"event_id":{event_id},"change":{{"name":"Cup"}}}}"#), "fanda", access);
        assert_permission_denied(client.call(update(AccessLevel::Read)).await);
        client.call(update(AccessLevel::Write)).await.expect("owner with Write access");

        client.call(request("eventctl/999999", "listMethods", "", "fanda", AccessLevel::Read)).await.expect_err("missing event");
    });
}

fn create_event_oris_import_rq(oris_id: i64, user: &str, access: AccessLevel) -> RpcMessage {
    request("eventctl", "createEventOrisImport", &format!(r#"{{"oris_id":{oris_id}}}"#), user, access)
}

/// All the rows of the event DB query, values are separated by `|`
async fn query_text_rows(client: &mut TestClient, event_id: i64, query: &str) -> Vec<String> {
    let res = client.call(request(&format!("eventctl/{event_id}/sql"), "query", &format!(r#"["{query}"]"#), "eve", AccessLevel::Read)).await.unwrap();
    res.as_map()["rows"].as_list().iter()
        .map(|row| row.as_list().iter()
            .map(|value| if value.is_string() { value.as_str().to_string() } else { value.to_cpon() })
            .collect::<Vec<_>>().join("|"))
        .collect()
}

#[test]
fn import_oris_stage_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = reserve_event_with_own_db(&mut client, "fanda").await;
        let res = client.call(create_event_oris_import_rq(100, "fanda", AccessLevel::Write)).await.unwrap();
        assert_eq!(res.as_map()["event_id"].as_int(), event_id);
        assert_eq!(res.as_map()["api_token"].as_str().len(), 10);

        let record = event_record(&mut client, event_id, "fanda").await.unwrap();
        let field = |name: &str| record.as_map()[name].as_str().to_string();
        assert_eq!(["name", "place", "date", "time", "owner", "db_mode"].map(field),
            ["Dvě & etapy", "Brno 'Lesná'", "2026-07-04", "14:00:00", "fanda", "Master"]);
        assert_eq!(record.as_map()["stage_count"].as_int(), 2);

        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT id, cvalue FROM config WHERE id LIKE 'event.%' OR id LIKE 'stage.%' ORDER BY id").await, [
            "event.currentStageId|1", "event.date|2026-07-04", "event.director|Dita Ředitelová", "event.disciplineId|13", "event.importId|100",
            "event.mainReferee|", "event.name|Dvě & etapy", "event.place|Brno 'Lesná'", "event.sportId|1", "event.stageCount|2", "event.time|14:00:00",
            "stage.1.startDateTime|2026-07-04T14:00:00+02:00", "stage.2.startDateTime|2026-07-05T09:30:00+02:00",
        ]);
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT classId, name, stageId, relayLegCount FROM classdefs JOIN classes ON classes.id=classId ORDER BY classId, stageId").await,
            ["11|H21|1|null", "11|H21|2|null", "12|D21|1|null", "12|D21|2|null"]);
        // the second one is in the entries only
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT abbr, name, importId FROM clubs ORDER BY importId").await, ["ABC|Klub ABC|5", "00F|OK Fern|6"]);
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT firstName, lastName, registration, classId, iofId, siId, country, note, importId FROM competitors ORDER BY importId").await, [
            "Jan|Novák|ABC8001|11|777|8001|Česká republika|null|1001",
            "Eva|O'Fern|00F0001|12|null|null|Česká republika|late, please|1002",
        ]);
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT lastName, stageId, runs.siId, isRunning, cardLent FROM runs JOIN competitors ON competitors.id=competitorId ORDER BY competitors.importId, stageId").await,
            ["Novák|1|8001|1|0", "Novák|2|8001|1|0", "O'Fern|1|null|0|1", "O'Fern|2|null|1|1"]);
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT firstName, lastName, registration, clubAbbr, country, siId, importId FROM registrations ORDER BY importId").await,
            ["Jan|Novák|ABC8001|ABC|CZE|8001|1", "Eva|Malá|ABC8051|ABC|CZE|null|2"]);
    });
}

#[test]
fn import_oris_relay_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let event_id = reserve_event_with_own_db(&mut client, "fanda").await;
        client.call(create_event_oris_import_rq(200, "fanda", AccessLevel::Write)).await.unwrap();
        client.call(request("eventctl", "openEvent", &format!(r#"{{"event_id":{event_id}}}"#), "fanda", AccessLevel::Read)).await.unwrap();
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT classId, stageId, relayLegCount FROM classdefs").await, ["21|1|3"]);
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT club, name, classId, importId FROM relays").await, ["ABC|2|21|2001"]);
        // nobody runs the second leg
        assert_eq!(query_text_rows(&mut client, event_id, "SELECT leg, lastName, runs.siId, stageId, relayId=relays.id FROM runs JOIN competitors ON competitors.id=competitorId JOIN relays ORDER BY leg").await,
            ["1|Novák|8001|1|1", "3|Malá|null|1|1"]);
    });
}

#[test]
fn failed_oris_import_creates_no_event() {
    smol::block_on(async {
        let mut client = TestClient::new().await;
        let err = client.call(create_event_oris_import_rq(999, "fanda", AccessLevel::Write)).await.unwrap_err();
        assert!(err.message.contains("ID not valid"), "{err}");
        // entries of event 300 and registrations of event 400 are not available
        for (oris_id, agenda) in [(300, "agenda=entries"), (400, "agenda=registration")] {
            let err = client.call(create_event_oris_import_rq(oris_id, "fanda", AccessLevel::Write)).await.unwrap_err();
            assert!(err.message.contains(agenda) && err.message.contains("Žádný závod nebyl nalezen"), "{err}");
        }
        client.call(create_event_oris_import_rq(100, "fanda", AccessLevel::Read)).await.expect_err("Write access is required");

        // nothing is left behind, if the event cannot be registered in the broker
        client.broker_mounts_available = false;
        client.call(create_event_oris_import_rq(100, "fanda", AccessLevel::Write)).await.unwrap_err();
        let events = client.call(request("eventctl", "listEvents", "", "fanda", AccessLevel::Read)).await.unwrap();
        assert!(events.as_list().is_empty(), "{events}");
    });
}
