//! Harness for in-process tests of qxeventd SHV endpoints.
//!
//! The real `shvclient::Client` with all qxeventd mounts is run against a mocked
//! broker connection (shvclient `mocking` feature), so requests go through
//! the same dispatch and access checking as in production, no shvbroker needed.
#![allow(dead_code)]

use std::io::{BufRead, Write};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::StreamExt;
use shvclient::{ConnectionCommand, ConnectionEvent};
use shvproto::RpcValue;
use shvrpc::metamethod::AccessLevel;
use shvrpc::rpcmessage::{RpcError, RpcErrorCode};
use shvrpc::{RpcMessage, RpcMessageMetaTags};

use qxeventd::config::Config;

const TIMEOUT: Duration = Duration::from_secs(5);

/// Data directory of event DBs, shared by all tests in a test binary
pub fn data_dir() -> &'static str {
    static DATA_DIR: OnceLock<String> = OnceLock::new();
    DATA_DIR.get_or_init(|| {
        let data_dir = tempfile::tempdir().expect("tempdir").keep().to_string_lossy().into_owned();
        let mut config = Config { data_dir: data_dir.clone(), oris_url: start_mock_oris(), ..Default::default() };
        config.client.mount = Some("test/qx/qxeventd".into());
        qxeventd::set_global_config(config);
        data_dir
    })
}

/// Starts HTTP server responding like ORIS, @returns its URL.
///
/// Event 100 has two stages, 101 and 102, event 200 is a relay, event 300 has a broken entry list,
/// registrations of the sport of event 400 are not available.
fn start_mock_oris() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock ORIS");
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            std::thread::spawn(move || {
                let mut request = String::new();
                let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                while reader.read_line(&mut request).is_ok_and(|n| n > 2) {}
                let path = request.split(' ').nth(1).unwrap_or_default();
                let body = mock_oris_response(path);
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            });
        }
    });
    url
}

fn mock_oris_response(path: &str) -> String {
    let iof = |root: &str, content: &str| format!(
        r#"<?xml version="1.0" encoding="utf-8"?><{root} xmlns="http://www.orienteering.org/datastandard/3.0" iofVersion="3.0" creator="ORIS">{content}</{root}>"#);
    let event = |name: &str, date: &str, time: &str, sport: i32, discipline: i32, stages: &str| format!(
        r#"{{"Status":"OK","Data":{{"Name":"{name}","Place":"Brno &#39;Lesná&#39;","Date":"{date}","StartTime":"{time}",{stages},
            "Sport":{{"ID":"{sport}"}},"Discipline":{{"ID":"{discipline}"}},"Director":{{"FirstName":"Dita","LastName":"Ředitelová"}},"MainReferee":[]}}}}"#);
    const NO_STAGES: &str = r#""Stages":"0","Stage1":"0""#;
    const CLASS_H21: &str = r#"<Class><Id type="ORIS">11</Id><Name>H21</Name></Class>"#;
    const CLASS_D21: &str = r#"<Class><Id type="ORIS">12</Id><Name>D21</Name></Class>"#;
    const CLUB: &str = r#"<Organisation type="Club"><Id type="ORIS">5</Id><Name>Klub ABC</Name><Extensions><Abbreviation xmlns="ex">ABC</Abbreviation></Extensions></Organisation>"#;
    const FOREIGN_CLUB: &str = r#"<Organisation type="Other"><Id type="ORIS">6</Id><Name>OK Fern</Name><Extensions><Abbreviation xmlns="ex">00F</Abbreviation></Extensions></Organisation>"#;
    let person = |given: &str, family: &str, ids: &str| format!(
        r#"<Person>{ids}<Name><Family>{family}</Family><Given>{given}</Given></Name><Nationality code="CZE">Česká republika</Nationality></Person>"#);
    match path {
        "/API/?format=json&method=getEvent&id=100" => event("Dvě &amp; etapy", "2026-07-04", "", 1, 13, r#""Stages":"2","Stage1":"101","Stage2":"102""#),
        "/API/?format=json&method=getEvent&id=101" => event("E1", "2026-07-04", "14:00", 1, 1, NO_STAGES),
        "/API/?format=json&method=getEvent&id=102" => event("E2", "2026-07-05", "9:30", 1, 2, NO_STAGES),
        "/API/?format=json&method=getEvent&id=200" => event("Štafety", "2026-10-10", "11:00", 1, 5, NO_STAGES),
        "/API/?format=json&method=getEvent&id=300" => event("Broken", "2026-10-10", "11:00", 1, 1, NO_STAGES),
        "/API/?format=json&method=getEvent&id=400" => event("No registrations", "2026-10-10", "11:00", 9, 1, NO_STAGES),
        path if path.starts_with("/API/") => r#"{"Status":"ID not valid","Data":[]}"#.to_string(),
        "/ExportIOF30?agenda=clubs" => iof("OrganisationList", CLUB),
        "/ExportIOF30?agenda=classes&comp=200" => iof("ClassList", r#"<Class><Id type="ORIS">21</Id><Name>MIX</Name><Leg/><Leg/><Leg/></Class>"#),
        path if path.starts_with("/ExportIOF30?agenda=classes&") => iof("ClassList", &format!("{CLASS_H21}{CLASS_D21}")),
        "/ExportIOF30?agenda=entries&comp=100" => iof("EntryList", &format!(
            r#"<Event><Name>Dvě etapy</Name></Event>
            <PersonEntry><Id type="ORIS">1001</Id>{}{CLUB}<ControlCard punchingSystem="SI">8001</ControlCard>{CLASS_H21}</PersonEntry>
            <PersonEntry><Id type="ORIS">1002</Id>{}{FOREIGN_CLUB}<ControlCard punchingSystem="SI">Rent</ControlCard>{CLASS_D21}<RaceNumber>2</RaceNumber>
                <Extensions><Note xmlns="ex">late, please</Note></Extensions></PersonEntry>"#,
            person("Jan", "Novák", r#"<Id type="ORIS">1</Id><Id type="IOF">777</Id><Id type="CZE">ABC8001</Id>"#),
            person("Eva", "O'Fern", r#"<Id type="CZE">00F0001</Id>"#),
        )),
        "/ExportIOF30?agenda=entries&comp=400" => iof("EntryList", ""),
        "/ExportIOF30?agenda=registration&sport=1&regonly=true" => iof("CompetitorList", &format!(
            r#"<Competitor>{}{CLUB}<ControlCard punchingSystem="SI">8001</ControlCard></Competitor><Competitor>{}{CLUB}</Competitor>"#,
            person("Jan", "Novák", r#"<Id type="ORIS">1</Id><Id type="IOF">777</Id><Id type="CZE">ABC8001</Id>"#),
            person("Eva", "Malá", r#"<Id type="ORIS">2</Id><Id type="CZE">ABC8051</Id>"#),
        )),
        "/ExportIOF30?agenda=entries&comp=200" => iof("EntryList", &format!(
            r#"<TeamEntry><Id type="ORIS">2001</Id><Name>ABC2</Name>{CLUB}
                <TeamEntryPerson>{}<Leg>1</Leg><ControlCard punchingSystem="SI">8001</ControlCard></TeamEntryPerson>
                <TeamEntryPerson><Leg>2</Leg></TeamEntryPerson>
                <TeamEntryPerson>{}<Leg>3</Leg></TeamEntryPerson>
                <Class><Id type="ORIS">21</Id><Name>MIX</Name><Leg/><Leg/><Leg/></Class></TeamEntry>"#,
            person("Jan", "Novák", r#"<Id type="CZE">ABC8001</Id>"#),
            person("Eva", "Malá", r#"<Id type="CZE">ABC8051</Id>"#),
        )),
        _ => "Žádný závod nebyl nalezen".to_string(),
    }
}

/// qxeventd client connected to a mocked broker.
pub struct TestClient {
    conn_evt_tx: UnboundedSender<ConnectionEvent>,
    conn_cmd_rx: UnboundedReceiver<ConnectionCommand>,
    /// Signals sent by qxeventd, collected while waiting for responses
    pub signals: Vec<RpcMessage>,
    /// Whether the mocked remote event DB service answers ping
    pub remote_db_available: bool,
    /// Whether the mocked broker accepts `.broker/access/mounts:setValue`
    pub broker_mounts_available: bool,
    /// Mocked `sql` node of the remote event DB, gets method and param
    pub remote_sql: Option<fn(&str, &RpcValue) -> RpcValue>,
    /// Requests sent by qxeventd to the broker, collected while waiting for responses
    pub broker_requests: Vec<RpcMessage>,
    _client_task: smol::Task<()>,
}

impl TestClient {
    pub async fn new() -> Self {
        data_dir();
        let (conn_evt_tx, conn_evt_rx) = unbounded();
        let client = qxeventd::create_client("").await.expect("create client");
        let client_task = smol::spawn(async move {
            client.mock_run_with_init(|_, _| {}, conn_evt_rx).await.expect("client loop");
        });
        let (conn_cmd_tx, conn_cmd_rx) = unbounded();
        conn_evt_tx.unbounded_send(ConnectionEvent::Connected(conn_cmd_tx)).unwrap();
        Self { conn_evt_tx, conn_cmd_rx, signals: vec![], remote_db_available: true, broker_mounts_available: true, remote_sql: None, broker_requests: vec![], _client_task: client_task }
    }

    fn send(&self, msg: &RpcMessage) {
        self.conn_evt_tx.unbounded_send(ConnectionEvent::RpcFrameReceived(msg.to_frame().unwrap())).unwrap();
    }

    async fn next_message(&mut self) -> RpcMessage {
        let cmd = futures_lite::future::or(
            self.conn_cmd_rx.next(),
            async { smol::Timer::after(TIMEOUT).await; None },
        ).await;
        match cmd {
            Some(ConnectionCommand::SendMessage(msg)) => msg,
            None => panic!("Timeout waiting for message from qxeventd"),
        }
    }

    /// Mocked responses of broker to requests sent by qxeventd
    fn mock_broker_response(&self, rq: &RpcMessage) -> Result<RpcValue, RpcError> {
        match (rq.shv_path().unwrap_or_default(), rq.method().unwrap_or_default()) {
            (".broker/access/mounts", "setValue") if self.broker_mounts_available => Ok(true.into()),
            (".broker", "ls") => Ok(vec![RpcValue::from("client")].into()),
            (".broker/currentClient", "subscribe") => Ok(true.into()),
            (path, "ping") if path.ends_with("/.app") && self.remote_db_available => Ok(RpcValue::null()),
            (path, method) if path.starts_with("test/qx/remotedb/") && path.ends_with("/sql") && let Some(remote_sql) = self.remote_sql =>
                Ok(remote_sql(method, rq.param().unwrap_or_default())),
            (path, method) => Err(RpcError::new(RpcErrorCode::MethodNotFound, format!("mock broker: {path}:{method}"))),
        }
    }

    /// Send request and wait for its response, broker requests are answered meanwhile.
    pub async fn call(&mut self, rq: RpcMessage) -> Result<RpcValue, RpcError> {
        let rq_id = rq.request_id().expect("request id");
        self.send(&rq);
        loop {
            let msg = self.next_message().await;
            if msg.is_response() && msg.request_id() == Some(rq_id) {
                match msg.response() {
                    Ok(resp) => if let Some(result) = resp.success() { return Ok(result.clone()) },
                    Err(err) => return Err(err),
                }
                // delay response, wait for the next one
            } else if msg.is_request() {
                let mut resp = msg.prepare_response().unwrap();
                match self.mock_broker_response(&msg) {
                    Ok(result) => resp.set_result(result),
                    Err(err) => resp.set_error(err),
                };
                self.send(&resp);
                self.broker_requests.push(msg);
            } else if msg.is_signal() {
                self.signals.push(msg);
            }
        }
    }
}

/// Request builder with explicit caller identity
pub fn request(path: &str, method: &str, param: &str, user: &str, access: AccessLevel) -> RpcMessage {
    let param = if param.is_empty() { None } else { Some(RpcValue::from_cpon(param).expect("valid cpon")) };
    let mut rq = RpcMessage::new_request(path, method).with_param(param);
    rq.set_user_id(user);
    rq.set_access_level(access);
    rq
}

pub fn assert_permission_denied(res: Result<RpcValue, RpcError>) {
    let err = res.expect_err("call should fail");
    assert_eq!(err.code, RpcErrorCode::PermissionDenied.into(), "{err}");
}

pub async fn create_event(client: &mut TestClient, owner: &str) -> (i64, String) {
    let res = client.call(request("eventctl", "createEvent", &format!(r#"{{"owner":"{owner}"}}"#), owner, AccessLevel::Write)).await
        .expect("createEvent");
    let map = res.as_map();
    (map["event_id"].as_int(), map["api_token"].as_str().to_string())
}

/// Create event with ID unique in the test binary.
/// Every `TestClient` numbers events from 1, but event DB files in the shared data dir are
/// identified by event ID only, so tests reading or writing them cannot share IDs.
/// ID 1 is left to tests calling `create_event`.
pub async fn create_event_with_own_db(client: &mut TestClient, owner: &str) -> (i64, String) {
    let event_id = next_own_event_id();
    loop {
        let (id, api_token) = create_event(client, owner).await;
        if id == event_id {
            return (id, api_token);
        }
    }
}

/// Creates events until the next created one has ID unique in the test binary, @returns the ID.
pub async fn reserve_event_with_own_db(client: &mut TestClient, owner: &str) -> i64 {
    let event_id = next_own_event_id();
    while create_event(client, owner).await.0 < event_id - 1 {}
    event_id
}

fn next_own_event_id() -> i64 {
    static NEXT_EVENT_ID: AtomicI64 = AtomicI64::new(2);
    NEXT_EVENT_ID.fetch_add(1, Ordering::Relaxed)
}
