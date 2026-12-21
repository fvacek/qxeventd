
use log::warn;
use qxsql::sql::{CREATE_PARAMS, CREATE_RESULT, DELETE_PARAMS, DELETE_RESULT, EXEC_PARAMS, EXEC_RESULT, QUERY_PARAMS, QUERY_RESULT, READ_PARAMS, READ_RESULT, TRANSACTION_BATCH_PARAMS, TRANSACTION_BATCH_RESULT, UPDATE_PARAMS, UPDATE_RESULT};
use qxsql::DbValue;
use qxsql::sql::record_from_slice;
use qxsql::{QueryAndParams, QxSqlApi, QxSqlApiRecChng, RecDeleteParam, RecInsertParam, RecReadParam, RecUpdateParam, TransactionBatchParam};
use serde::{Serialize, Deserialize};
use crate::eventsqlapi::LocalEventSqlApi;
use crate::filenode::{META_FILE_APPEND, META_FILE_CRC, META_FILE_READ, META_FILE_SHA1, META_FILE_SIZE, META_FILE_STAT, META_FILE_TRUNCATE, META_FILE_WRITE};
use crate::rpcvalueext::RpcValueExt;
use crate::rpctype::RpcTypeStr;
use shvclient::ClientCommandSender;
use shvclient::clientnode::{META_METHOD_DIR, META_METHOD_LS, Method, RequestHandlerResult, err_unresolved_request};
use shvproto::{RpcValue, from_rpcvalue};
use shvrpc::metamethod::{AccessLevel, MetaMethod, Flags};
use shvrpc::{RpcMessage, RpcMessageMetaTags};
use shvrpc::rpcmessage::{RpcError, RpcErrorCode};
use crate::qxchange::{self, Data, LateEntry, QxChangeRecord, QxChangeRecordChange};
use crate::qxeventconfig::Role;
use crate::remotedbsqlapi::RemoteEventSqlApi;
use crate::runchange::{CompetitorChange, EffectiveMasterDbSqlApi, RunChange, update_batch, update_competitor, update_run};
use crate::qe::EventConfig;
use crate::qefeed::{self, FeedOp, QxChangeData, QxChangeFeedRecord, QxChangeUpdate, ReadCard, SiMillis, META_FEED_COUNT, META_FEED_READ, META_FEED_LAST_ID, META_FEED_TRIM, SIG_LAST_ID_CHNG};
use crate::{anyhow_to_rpc_error, filenode, resolve_error, split_first_fragment, str_to_rpc_error};
use crate::state::{SIG_EVENT_DB_MODE_CHNG, SIG_EVENT_IS_OPEN_CHNG, SIG_EVENT_RECORD_CHNG, open_event, pushed_event_db_file, EventDbMode, EventId, EventListItem, EventRecord, EventRecordChange, SharedAppState, State};


#[derive(Debug)]
enum EventCtlNode {
    Root,
    Event(EventId),
    EventConfig(EventId, String),
    EventSqlApi(EventId),
    PushEventDbFileNode(EventId),
    PullEventDbFileNode(EventId),
    QxChangesFeedNode(EventId),
}

impl EventCtlNode {
    fn from_path(path: &str) -> anyhow::Result<Self> {
        if path.is_empty() {
            return Ok(Self::Root);
        }
        let (event_id_str, dir) = split_first_fragment(path, '/');
        let event_id = event_id_str.parse::<i64>()?;
        let (dir, path) = split_first_fragment(dir, '/');
        match dir {
            "" => Ok(Self::Event(event_id)),
            "config" => Ok(Self::EventConfig(event_id, path.to_string())),
            "sql" => Ok(Self::EventSqlApi(event_id)),
            "pushDb" => Ok(Self::PushEventDbFileNode(event_id)),
            "pullDb" => Ok(Self::PullEventDbFileNode(event_id)),
            "qxChangesFeed" => Ok(Self::QxChangesFeedNode(event_id)),
            _ => Err(anyhow::anyhow!("invalid path: {}", path))
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
struct EventIdParam {
    event_id: EventId,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
struct ApiTokenParam {
    api_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
struct PushReadCardParam {
    api_token: String,
    card: ReadCard,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
struct CreateEventParam {
    owner: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
struct CreateEventResult {
    event_id: EventId,
    api_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
struct OpenEventResult {
    event_id: EventId,
    mount_point: String,
}

pub(crate) fn sanitize_user_id(rq: &RpcMessage) -> Option<&str> {
    rq.user_id().map(|user_id| user_id.split(':').next().unwrap_or(user_id))
}

/// The e-mail of a logged-in user, they log in with an e-mail user name (`<email>:<broker>`),
/// an anonymous user with any other (e.g. `qxanonymous:<broker>`).
fn logged_in_email(user_id: &str) -> Option<&str> {
    user_id.contains('@').then_some(user_id)
}

pub const QX_API_TOKEN: &str = "qx_api_token";

pub const METH_EVENT_DB_MODE: &str = "eventDbMode";
pub const METH_EVENT_IS_OPEN: &str = "isOpen";
pub const METH_EVENT_RECORD: &str = "eventRecord";
pub const METH_EVENT_STATUS: &str = "status";

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
pub struct UpdateEventRecordParams {
    event_id: EventId,
    change: EventRecordChange,
}

#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
#[serde(transparent)]
struct ListEventsResult {
    events: Vec<EventListItem>,
}

/// The caller's role in an event, it decides the event specific rights.
///
/// Methods enabled for each role: ✓ means callable with `Read` access, `Write`/`Service` means
/// the caller needs that access level, ✗ means never. A caller without a role (banned member,
/// API token of another event, unknown event) cannot call any `UserIDRequired` method,
/// which is every method below without ✓ in the `Other` column, except `createEvent`.
///
/// | Node                | Method                                                          | Owner, Admin | ApiTokenHolder | Organizer | LoggedInCompetitor   | Other   |
/// |---------------------|-----------------------------------------------------------------|--------------|----------------|-----------|----------------------|---------|
/// | `eventctl`          | `listEvents`, `eventRecord`, `openEvent`, `openEventApiKey`     | ✓            | ✓              | ✓         | ✓                    | ✓       |
/// | `eventctl`          | `createEvent` (the caller becomes the owner)                    | Write        | Write          | Write     | Write                | Write   |
/// | `eventctl`          | `apiToken`                                                      | ✓            | ✓              | Service   | Service              | Service |
/// | `eventctl`          | `updateEventRecord`                                             | ✓            | Service        | Service   | Service              | Service |
/// | `eventctl`          | `deleteEvent`                                                   | ✓            | ✗              | ✗        | ✗                    | ✗      |
/// | `eventctl`          | `pushReadCard` (the API token in the param authorizes it)       | Read         | Read           | Read      | Read                 | Read    |
/// | `eventctl/<id>`     | `status`, `isOpen`, `eventDbMode`                               | ✓            | ✓              | ✓         | ✓                    | ✓       |
/// | `eventctl/<id>`     | `updateLateEntry`                                               | ✓            | ✓              | ✓         | ✓ ¹                  | ✗       |
/// | `eventctl/<id>`     | `updateRun`, `updateCompetitor` (Master, Replica mode)          | ✓            | ✓              | ✓         | Write                | Write   |
/// | `eventctl/<id>`     | `close`                                                         | ✓            | ✓              | Service   | Service              | Service |
/// | `eventctl/<id>`     | `setEventDbMode`                                                | ✓            | ✓              | Service   | Service              | Service |
/// | `eventctl/<id>/sql` | `query`, `read`                                                 | ✓            | ✓              | ✓         | ✓                    | ✓       |
/// | `eventctl/<id>/sql` | `exec`, `create`, `update`, `delete`                            | ✓            | ✓              | ✓         | Write                | Write   |
/// | `eventctl/<id>/config/**` | `get`                                                     | ✓            | ✓              | ✓         | ✓                    | ✓       |
/// | `eventctl/<id>/config/**` | `set` (Master DB mode only)                               | ✓            | ✓              | Write     | Write                | Write   |
/// | `eventctl/<id>/pushDb` | `stat`, `size`, `crc`, `sha1`, `read`, `write`, `truncate`, `append`, `commit` | ✓            | ✓ | Service | Service              | Service |
/// | `eventctl/<id>/pullDb` | `stat`, `size`, `crc`, `sha1`, `read`, `snapshot`            | ✓            | ✓              | ✓         | ✓                    | Service |
/// | `eventctl/<id>/pullDb` | `snapshotNow`                                                | ✓            | ✓              | Service   | Service              | Service |
/// | `eventctl/<id>/qxChangesFeed` | `lastId`, `count`, `read`, `trim`                     | ✓            | ✓              | Service   | Service              | Service |
///
/// ¹ Only the caller's own pending late entries can be changed.
/// `qxChangesFeed:trim` is refused in Master DB mode, the queued changes are applied by qxeventd then.
///
/// A logged-in competitor is a user logged in with an e-mail (`<email>:<broker>`),
/// `Other` is an anonymous one (e.g. `qxanonymous:<broker>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EventRole {
    /// A caller with Service access, who is not the owner, with their user ID if any.
    /// Has the same rights as the owner.
    Admin(Option<String>),
    /// The event record's `owner` with their user ID.
    /// Only the owner and an admin can edit the event record and delete the event.
    Owner(String),
    /// A caller with a valid `qx_api_token` (e.g. QuickEvent), who is not the owner.
    /// Has the organizer rights, plus reading the event record, closing the event, changing the event DB mode
    /// and config, and pushing the event DB.
    ApiTokenHolder,
    /// An `Organizer` member with their user ID, can write to the event DB and manage late entries.
    Organizer(String),
    /// A user logged in with `email`, can make late entries and change own pending ones,
    /// and download the event DB.
    LoggedInCompetitor(String),
    /// Anybody else (anonymous user), cannot make late entries.
    Other,
}

impl EventRole {
    /// The user ID carried by the role, `ApiTokenHolder` (e.g. QuickEvent) does not carry one,
    /// an `Admin` may call without it.
    fn user_id(&self) -> Option<&str> {
        match self {
            EventRole::Owner(user_id) | EventRole::Organizer(user_id) | EventRole::LoggedInCompetitor(user_id) => Some(user_id),
            EventRole::Admin(user_id) => user_id.as_deref(),
            EventRole::ApiTokenHolder | EventRole::Other => None,
        }
    }
}

fn is_admin(rq: &RpcMessage) -> bool {
    rq.access_level().is_some_and(|level| level >= AccessLevel::Service as i32)
}

/// The caller's role in the event, `None` when they are denied any event specific access
/// (unknown event, banned user, API token of another event).
pub(crate) async fn caller_event_role(rq: &RpcMessage, app_state: &SharedAppState, event_id: EventId) -> Option<EventRole> {
    // 1. Resolve the event; reject if unavailable.
    let Ok(event) = app_state.event_record(event_id).await else {
        warn!("Invalid event id: {event_id}");
        return None;
    };
    let event_record = &event.record;

    // 2. Identify the user and reject if banned, regardless of API token.
    let user_id = sanitize_user_id(rq);
    let user_role = user_id.and_then(|u| event_record.config.members.get(u));
    if user_role == Some(&Role::Banned) {
        warn!("User: {user_id:?} is banned");
        return None;
    }

    // 3. Validate the API token if supplied.
    let valid_api_token = match rq.meta().get(QX_API_TOKEN).map(|v| v.as_str()) {
        Some(api_token) if api_token == event.api_token => true,
        Some(_) => {
            warn!("API token does not match event_id: {event_id}");
            return None;
        }
        None => false,
    };

    // 4. The owner and admins have all rights, organizers the event management ones.
    if let Some(user_id) = user_id.filter(|&u| u == event_record.owner) {
        Some(EventRole::Owner(user_id.to_string()))
    } else if is_admin(rq) {
        Some(EventRole::Admin(user_id.map(str::to_string)))
    } else if valid_api_token {
        Some(EventRole::ApiTokenHolder)
    } else if let (Some(user_id), Some(Role::Organizer)) = (user_id, user_role) {
        Some(EventRole::Organizer(user_id.to_string()))
    } else if let Some(email) = user_id.and_then(logged_in_email) {
        Some(EventRole::LoggedInCompetitor(email.to_string()))
    } else {
        Some(EventRole::Other)
    }
}

/// Rights to call `method_name` for a caller with `role`: the owner, API token holder and organizers need Read access only,
/// others the method's own access level, nobody when the role is `None`.
fn method_access_level_for_role(method_name: &str, methods: &'static [MetaMethod], role: Option<EventRole>) -> Vec<MetaMethod> {
    let Some(mm) = methods.iter().find(|&m| m.name == method_name) else {
        warn!("Unknown method: {method_name}");
        return vec![];
    };
    if !mm.flags.contains(Flags::UserIDRequired) {
        return vec![ mm.clone() ];
    }
    let Some(role) = role else {
        return vec![];
    };
    let called_by_event_organizer = matches!(role, EventRole::Owner(_) | EventRole::Admin(_) | EventRole::ApiTokenHolder | EventRole::Organizer(_));
    if !called_by_event_organizer {
        warn!("Method: {method_name} not called by event organizer");
    }
    vec![
        MetaMethod::new_static(
            &mm.name,
            mm.flags,
            if called_by_event_organizer { AccessLevel::Read } else { mm.access },
            mm.param.as_ref(),
            mm.result.as_ref(),
            &[],
            mm.description.as_ref(),
        )
    ]
}

/// The caller's role, looked up only when `method_name` needs it (is `UserIDRequired`).
async fn method_caller_role(rq: &RpcMessage, app_state: &SharedAppState, event_id: Option<EventId>, method_name: &str, methods: &'static [MetaMethod]) -> Option<EventRole> {
    let needs_role = methods.iter().any(|m| m.name == method_name && m.flags.contains(Flags::UserIDRequired));
    match event_id {
        Some(event_id) if needs_role => caller_event_role(rq, app_state, event_id).await,
        None if needs_role => {
            warn!("Event id not provided for method: {method_name}");
            None
        }
        _ => None,
    }
}

pub(crate) async fn escalate_event_owner_rights(rq: &RpcMessage, app_state: SharedAppState, event_id: Option<EventId>, method_name: String, methods: &'static [MetaMethod]) -> Vec<MetaMethod> {
    let role = method_caller_role(rq, &app_state, event_id, &method_name, methods).await;
    method_access_level_for_role(&method_name, methods, role)
}

/// Like [`escalate_event_owner_rights`], but organizer members count as anybody else.
pub(crate) async fn escalate_owner_or_api_token_rights(rq: &RpcMessage, app_state: SharedAppState, event_id: Option<EventId>, method_name: String, methods: &'static [MetaMethod]) -> Vec<MetaMethod> {
    let role = method_caller_role(rq, &app_state, event_id, &method_name, methods).await;
    owner_or_api_token_method_rights(&method_name, methods, role)
}

/// Like [`escalate_event_owner_rights`], but any logged-in user has the same rights as organizers.
async fn escalate_logged_in_user_rights(rq: &RpcMessage, app_state: SharedAppState, event_id: Option<EventId>, method_name: String, methods: &'static [MetaMethod]) -> Vec<MetaMethod> {
    let role = method_caller_role(rq, &app_state, event_id, &method_name, methods).await;
    let role = role.map(|role| if let EventRole::LoggedInCompetitor(user_id) = role { EventRole::Organizer(user_id) } else { role });
    method_access_level_for_role(&method_name, methods, role)
}

/// Rights to call an owner-only method: API token holders and organizers count as anybody else, so only the owner
/// (or a caller with the method's own access level, Service) can call it.
fn owner_only_method_rights(method_name: &str, methods: &'static [MetaMethod], role: Option<EventRole>) -> Vec<MetaMethod> {
    let role = role.map(|role| if matches!(role, EventRole::ApiTokenHolder | EventRole::Organizer(_)) { EventRole::Other } else { role });
    method_access_level_for_role(method_name, methods, role)
}

/// Rights to call a method reserved to the owner and the API token holder (QuickEvent):
/// organizer members count as anybody else.
fn owner_or_api_token_method_rights(method_name: &str, methods: &'static [MetaMethod], role: Option<EventRole>) -> Vec<MetaMethod> {
    let role = role.map(|role| if matches!(role, EventRole::Organizer(_)) { EventRole::Other } else { role });
    method_access_level_for_role(method_name, methods, role)
}

fn permission_denied(msg: &str) -> RpcError {
    warn!("Permission denied: {msg}");
    RpcError::new(RpcErrorCode::PermissionDenied, msg.to_string())
}

/// SQL API of the opened event's master DB, which is in QuickEvent in Replica mode.
/// The replica is updated by the `recchng` signals QuickEvent emits then.
async fn master_db_sql_api(event_id: EventId, app_state: SharedAppState, client_cmd_tx: ClientCommandSender) -> Result<Box<dyn EffectiveMasterDbSqlApi>, RpcError> {
    app_state.opened_event_status(event_id).map_err(anyhow_to_rpc_error)?;
    match app_state.event_db_mode(event_id).await.map_err(anyhow_to_rpc_error)? {
        EventDbMode::Master => Ok(Box::new(LocalEventSqlApi::new(event_id, app_state, client_cmd_tx))),
        EventDbMode::Replica => Ok(Box::new(RemoteEventSqlApi::new(event_id, client_cmd_tx))),
        db_mode => Err(str_to_rpc_error(&format!("Event data cannot be updated in {db_mode:?} DB mode"))),
    }
}

pub(crate) async fn request_handler(
    rq: RpcMessage,
    client_cmd_tx: ClientCommandSender,
    app_state: SharedAppState,
) -> RequestHandlerResult {
    if !rq.is_request() {
        warn!("Not request");
        return err_unresolved_request();
    }
    let shv_path = rq.shv_path().unwrap_or_default().to_string();
    // info!("shv_path2: {shv_path}");
    let node_type = match EventCtlNode::from_path(&shv_path) {
        Ok(node_type) => node_type,
        Err(err) => {
            warn!("Invalid path: {shv_path}, error: {}", err);
            return err_unresolved_request();
        }
    };
    match node_type {
        EventCtlNode::Root => {
            const METH_CREATE_EVENT: &str = "createEvent";
            const METH_OPEN_EVENT: &str = "openEvent";
            const METH_OPEN_EVENT_API_KEY: &str = "openEventApiKey";
            const METH_API_TOKEN: &str = "apiToken";
            const METH_UPDATE_EVENT_RECORD: &str = "updateEventRecord";
            const METH_DELETE_EVENT: &str = "deleteEvent";
            const METH_LIST_EVENTS: &str = "listEvents";
            const METH_PUSH_READ_CARD: &str = "pushReadCard";
            const EVENTCTL_ROOT_METHODS: &[MetaMethod] = &[
                META_METHOD_DIR,
                META_METHOD_LS,
                MetaMethod::new_static(
                    // the caller owns the created event, only a user with Service access can create one for somebody else
                    METH_CREATE_EVENT, Flags::UserIDRequired, AccessLevel::Write, CreateEventParam::RPC_TYPE_STR, CreateEventResult::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    METH_OPEN_EVENT, Flags::None, AccessLevel::Read, EventIdParam::RPC_TYPE_STR, OpenEventResult::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    METH_OPEN_EVENT_API_KEY, Flags::None, AccessLevel::Read, ApiTokenParam::RPC_TYPE_STR, OpenEventResult::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    // eventRecordChng is emitted on this node with the changed record, its id tells which event it is
                    METH_EVENT_RECORD, Flags::None, AccessLevel::Read, EventIdParam::RPC_TYPE_STR, EventRecord::RPC_TYPE_STR,
                    &[(SIG_EVENT_RECORD_CHNG, Some(EventRecord::RPC_TYPE_STR))], "",
                ),
                MetaMethod::new_static(
                    // user with Service access, user_id == event_owner or the API token holder (QuickEvent) can read the API token
                    METH_API_TOKEN, Flags::UserIDRequired, AccessLevel::Service, EventIdParam::RPC_TYPE_STR, String::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    // only user_id == event_owner or a user with Service access can update event records
                    METH_UPDATE_EVENT_RECORD, Flags::UserIDRequired, AccessLevel::Service, UpdateEventRecordParams::RPC_TYPE_STR, bool::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    METH_DELETE_EVENT, Flags::UserIDRequired, AccessLevel::Read, ApiTokenParam::RPC_TYPE_STR, bool::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    METH_LIST_EVENTS, Flags::None, AccessLevel::Read, "n", ListEventsResult::RPC_TYPE_STR, &[], "",
                ),
                MetaMethod::new_static(
                    // the API token authorizes the push, in Master DB mode the card is written to the event DB cards table
                    // and the cards ID is returned, in Replica DB mode it is queued in the qxChangesFeed for QuickEvent
                    // and the feed record ID is returned
                    METH_PUSH_READ_CARD, Flags::None, AccessLevel::Read, PushReadCardParam::RPC_TYPE_STR, "i", &[], "",
                ),
            ];

            match Method::from_request(&rq) {
                Method::Dir(dir) => dir.resolve(EVENTCTL_ROOT_METHODS),
                Method::Ls(ls) => ls.resolve(EVENTCTL_ROOT_METHODS, async move || {
                    Ok(list_events(app_state).await)
                }),
                Method::Other(m) => {
                    let method = m.method();

                    match method {
                        METH_CREATE_EVENT => {
                            let p = match CreateEventParam::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                                let owner = if is_admin(&rq) {
                                    p.owner
                                } else {
                                    sanitize_user_id(&rq).map(str::to_string)
                                        .ok_or_else(|| str_to_rpc_error("user id is required"))?
                                };
                                let (event_id, api_token) = State::create_event(&app_state, owner, client_cmd_tx.clone()).await
                                    .map_err(anyhow_to_rpc_error)?;
                                Ok(CreateEventResult { event_id, api_token }.to_rpcvalue())
                            })
                        },
                        METH_OPEN_EVENT => {
                            let p = match EventIdParam::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                                let mount_point = open_event(app_state, p.event_id, client_cmd_tx).await
                                    .map_err(anyhow_to_rpc_error)?;
                                Ok(OpenEventResult { event_id: p.event_id, mount_point }.to_rpcvalue())
                            })
                        },
                        METH_OPEN_EVENT_API_KEY => {
                            let p = match ApiTokenParam::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                                let event_id = State::api_token_to_event_id(&app_state, &p.api_token).await
                                    .map_err(anyhow_to_rpc_error)?;
                                let mount_point = open_event(app_state, event_id, client_cmd_tx).await
                                    .map_err(anyhow_to_rpc_error)?;
                                Ok(OpenEventResult { event_id, mount_point }.to_rpcvalue())
                            })
                        },
                        METH_EVENT_RECORD => m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                            let p = EventIdParam::try_from_rpcvalue(rq.param().unwrap_or_default())
                                .map_err(anyhow_to_rpc_error)?;
                            let res = app_state.load_event_record(p.event_id).await;
                            res.map(|record| record.to_rpcvalue()).map_err(anyhow_to_rpc_error)
                        }),
                        METH_API_TOKEN => {
                            let p = match EventIdParam::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            let role = caller_event_role(&rq, &app_state, p.event_id).await;
                            m.resolve(owner_or_api_token_method_rights(method, EVENTCTL_ROOT_METHODS, role), async move || {
                                let api_token = app_state.event_api_token(p.event_id).await
                                    .map_err(anyhow_to_rpc_error)?;
                                Ok(RpcValue::from(api_token))
                            })
                        },
                        METH_UPDATE_EVENT_RECORD => {
                            let p = match UpdateEventRecordParams::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            let role = caller_event_role(&rq, &app_state, p.event_id).await;
                            m.resolve(owner_only_method_rights(method, EVENTCTL_ROOT_METHODS, role), async move || {
                                let res = State::update_event_record(&app_state, p.event_id, p.change, client_cmd_tx).await
                                    .map_err(anyhow_to_rpc_error)?;
                                Ok(res)
                            })
                        },
                        METH_DELETE_EVENT => {
                            let p = match ApiTokenParam::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                                let event_id = State::api_token_to_event_id(&app_state, &p.api_token).await
                                    .map_err(anyhow_to_rpc_error)?;
                                if !matches!(caller_event_role(&rq, &app_state, event_id).await, Some(EventRole::Owner(_) | EventRole::Admin(_))) {
                                    return Err(permission_denied("Only the event owner or an admin can delete the event"));
                                }
                                let was_deleted = State::delete_event(&app_state, event_id, client_cmd_tx).await
                                    .map_err(anyhow_to_rpc_error)?;
                                Ok(RpcValue::from(was_deleted))
                            })
                        },
                        METH_LIST_EVENTS => m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                            let events = app_state.list_events().await
                                .map_err(anyhow_to_rpc_error)?;
                            Ok(ListEventsResult { events }.to_rpcvalue())
                        }),
                        METH_PUSH_READ_CARD => {
                            let p = match PushReadCardParam::try_from_rpcvalue(rq.param().unwrap_or_default())
                                .and_then(|p| p.card.validate().map(|_| p)) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_ROOT_METHODS, err),
                            };
                            m.resolve(EVENTCTL_ROOT_METHODS, async move || {
                                let event_id = State::api_token_to_event_id(&app_state, &p.api_token).await
                                    .map_err(anyhow_to_rpc_error)?;
                                open_event(app_state.clone(), event_id, client_cmd_tx.clone()).await
                                    .map_err(anyhow_to_rpc_error)?;
                                let user_id = sanitize_user_id(&rq).map(str::to_string);
                                push_read_card(&app_state, event_id, p.card, user_id, &client_cmd_tx).await
                            })
                        },
                        _ => err_unresolved_request(),
                    }
                }
            }
        }
        EventCtlNode::Event(event_id) => {
            const METH_EVENT_UPDATE_LATE_ENTRY: &str = "updateLateEntry";
            const METH_EVENT_UPDATE_RUN: &str = "updateRun";
            const METH_EVENT_TRANSACTION_BATCH: &str = "transactionBatch";
            const METH_EVENT_UPDATE_COMPETITOR: &str = "updateCompetitor";
            const METH_EVENT_CLOSE: &str = "close";
            const METH_SET_EVENT_DB_MODE: &str = "setEventDbMode";
            const EVENTCTL_NODE_METHODS: &[MetaMethod] = &[
                META_METHOD_DIR,
                META_METHOD_LS,
                MetaMethod::new_static(
                    METH_EVENT_UPDATE_LATE_ENTRY, Flags::UserIDRequired, AccessLevel::Read, LateEntryParams::RPC_TYPE_STR, "b|i", &[], "",
                ),
                MetaMethod::new_static(
                    METH_EVENT_UPDATE_RUN, Flags::UserIDRequired, AccessLevel::Write, RunChange::RPC_TYPE_STR, "b|i", &[], "",
                ),
                MetaMethod::new_static(
                    METH_EVENT_UPDATE_COMPETITOR, Flags::UserIDRequired, AccessLevel::Write, CompetitorChange::RPC_TYPE_STR, "b|i", &[], "",
                ),
                MetaMethod::new_static(
                    // like updateRun and updateCompetitor, but all the changes are done in a single transaction
                    METH_EVENT_TRANSACTION_BATCH, Flags::UserIDRequired, AccessLevel::Write, TRANSACTION_BATCH_PARAMS, TRANSACTION_BATCH_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_EVENT_STATUS, Flags::None, AccessLevel::Read, "", "{?}", &[], "",
                ),
                MetaMethod::new_static(
                    // only the owner, the API token holder (QuickEvent) or a user with Service access can close the event
                    METH_EVENT_CLOSE, Flags::UserIDRequired, AccessLevel::Service, "",  "", &[], "",
                ),
                MetaMethod::new_static(
                    METH_EVENT_IS_OPEN, Flags::IsGetter, AccessLevel::Read, "", bool::RPC_TYPE_STR,
                    &[(SIG_EVENT_IS_OPEN_CHNG, Some(bool::RPC_TYPE_STR))], "",
                ),
                MetaMethod::new_static(
                    METH_EVENT_DB_MODE, Flags::IsGetter, AccessLevel::Read, "", EventDbMode::RPC_TYPE_STR,
                    &[(SIG_EVENT_DB_MODE_CHNG, Some(EventDbMode::RPC_TYPE_STR))], "",
                ),
                MetaMethod::new_static(
                    // only user_id == event_owner, the API token holder (QuickEvent) or a user with Service access can change the database mode
                    METH_SET_EVENT_DB_MODE, Flags::IsSetter.union(Flags::UserIDRequired), AccessLevel::Service, EventDbMode::RPC_TYPE_STR, bool::RPC_TYPE_STR, &[], "",
                ),
            ];

            match Method::from_request(&rq) {
                Method::Dir(dir) => dir.resolve(EVENTCTL_NODE_METHODS),
                Method::Ls(ls) => ls.resolve(EVENTCTL_NODE_METHODS, async move || {
                    Ok(vec!["config".into(), "sql".into(), "pushDb".into(), "pullDb".into(), "qxChangesFeed".into()])
                }),
                Method::Other(m) => {
                    let method = m.method();
                    match method {
                        METH_EVENT_STATUS => m.resolve(EVENTCTL_NODE_METHODS, async move || {
                            let res = app_state.opened_event_status(event_id);
                            res.map(|status| status.to_rpcvalue()).map_err(anyhow_to_rpc_error)
                        }),
                        METH_EVENT_UPDATE_LATE_ENTRY => {
                            let params = match LateEntryParams::try_from(rq.param().unwrap_or_default()) {
                                Ok(params) => params,
                                Err(err) => return resolve_error(&m, EVENTCTL_NODE_METHODS, anyhow::anyhow!(err)),
                            };
                            let role = caller_event_role(&rq, &app_state, event_id).await;
                            m.resolve(EVENTCTL_NODE_METHODS, async move || {
                                let Some(role) = role.filter(|role| *role != EventRole::Other) else {
                                    return Err::<RpcValue, _>(permission_denied("Late entries cannot be made by unauthorized users"));
                                };
                                let Some(user_id) = role.user_id().or_else(|| sanitize_user_id(&rq)).map(str::to_string) else {
                                    return Err(str_to_rpc_error("user id is required"));
                                };
                                app_state.opened_event_status(event_id).map_err(anyhow_to_rpc_error)?;
                                let db_mode = app_state.event_db_mode(event_id).await.map_err(anyhow_to_rpc_error)?;
                                if !matches!(db_mode, EventDbMode::Master | EventDbMode::Replica) {
                                    return Err(str_to_rpc_error(&format!("Late entries cannot be updated in {db_mode:?} DB mode")));
                                }
                                if db_mode == EventDbMode::Replica {
                                    // QuickEvent picks the update up from the qxChangesFeed, checks it and applies it to the master DB.
                                    return append_late_entry_update(&app_state, event_id, params, user_id, &client_cmd_tx).await;
                                }
                                let qxsql = LocalEventSqlApi::new(event_id, app_state.clone(), client_cmd_tx.clone());
                                check_late_entry_change(&qxsql, &params, &role).await?;
                                write_late_entry_change(&qxsql, params, user_id, chrono::Utc::now().fixed_offset()).await
                            })
                        },
                        METH_EVENT_UPDATE_RUN => {
                            let change = match from_rpcvalue::<RunChange>(rq.param().unwrap_or_default()) {
                                Ok(change) => change,
                                Err(err) => return resolve_error(&m, EVENTCTL_NODE_METHODS, anyhow::anyhow!("{err}")),
                            };
                            let rights = escalate_event_owner_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), EVENTCTL_NODE_METHODS).await;
                            m.resolve(rights, async move || {
                                let sql_api = master_db_sql_api(event_id, app_state, client_cmd_tx).await?;
                                update_run(sql_api.as_ref(), change).await
                                    .map_err(anyhow_to_rpc_error)
                            })
                        },
                        METH_EVENT_UPDATE_COMPETITOR => {
                            let change = match from_rpcvalue::<CompetitorChange>(rq.param().unwrap_or_default()) {
                                Ok(change) => change,
                                Err(err) => return resolve_error(&m, EVENTCTL_NODE_METHODS, anyhow::anyhow!("{err}")),
                            };
                            let rights = escalate_event_owner_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), EVENTCTL_NODE_METHODS).await;
                            m.resolve(rights, async move || {
                                let sql_api = master_db_sql_api(event_id, app_state, client_cmd_tx).await?;
                                update_competitor(sql_api.as_ref(), change).await
                                    .map_err(anyhow_to_rpc_error)
                            })
                        },
                        METH_EVENT_TRANSACTION_BATCH => {
                            let param = match TransactionBatchParam::try_from(rq.param().unwrap_or_default()) {
                                Ok(param) => param,
                                Err(err) => return resolve_error(&m, EVENTCTL_NODE_METHODS, anyhow::anyhow!(err)),
                            };
                            let rights = escalate_event_owner_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), EVENTCTL_NODE_METHODS).await;
                            m.resolve(rights, async move || {
                                let sql_api = master_db_sql_api(event_id, app_state, client_cmd_tx).await?;
                                update_batch(sql_api.as_ref(), param).await
                                    .map(|ids| ids.to_rpcvalue())
                                    // alternate format prints the failed command including the cause
                                    .map_err(|err| str_to_rpc_error(&format!("{err:#}")))
                            })
                        },
                        METH_EVENT_CLOSE => m.resolve(escalate_owner_or_api_token_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), EVENTCTL_NODE_METHODS).await, async move || {
                            let res = State::close_event(&app_state, event_id, client_cmd_tx.clone()).await;
                            res.map_err(anyhow_to_rpc_error)
                        }),
                        METH_EVENT_IS_OPEN => m.resolve(EVENTCTL_NODE_METHODS, async move || {
                            Ok::<_, shvrpc::rpcmessage::RpcError>(RpcValue::from(app_state.is_event_open(event_id)))
                        }),
                        METH_EVENT_DB_MODE => m.resolve(EVENTCTL_NODE_METHODS, async move || {
                            let db_mode = app_state.event_db_mode(event_id).await
                                .map_err(anyhow_to_rpc_error)?;
                            Ok(db_mode.to_rpcvalue())
                        }),
                        METH_SET_EVENT_DB_MODE => {
                            let db_mode = match EventDbMode::try_from_rpcvalue(rq.param().unwrap_or_default()) {
                                Ok(db_mode) => db_mode,
                                Err(err) => return resolve_error(&m, EVENTCTL_NODE_METHODS, err),
                            };
                            let role = caller_event_role(&rq, &app_state, event_id).await;
                            m.resolve(owner_or_api_token_method_rights(method, EVENTCTL_NODE_METHODS, role), async move || {
                                State::set_event_db_mode(&app_state, event_id, db_mode, client_cmd_tx).await
                                    .map_err(anyhow_to_rpc_error)
                            })
                        }
                        _ => err_unresolved_request(),
                    }
                }
            }
        }
        EventCtlNode::EventConfig(event_id, path) => {
            crate::qe::eventconfignode::resolve_event_config_request(rq, event_id, path, app_state.clone(), client_cmd_tx).await
        }
        EventCtlNode::EventSqlApi(event_id) => {
            const METH_SQL_QUERY: &str = "query";
            const METH_SQL_EXEC: &str = "exec";
            const METH_SQL_CREATE: &str = "create";
            const METH_SQL_READ: &str = "read";
            const METH_SQL_UPDATE: &str = "update";
            const METH_SQL_DELETE: &str = "delete";
            const METH_SQL_TRANSACTION_BATCH: &str = "transactionBatch";
            const EVENTCTL_SQL_NODE_METHODS: &[MetaMethod] = &[
                META_METHOD_DIR, META_METHOD_LS,
                MetaMethod::new_static(
                    METH_SQL_QUERY, Flags::None, AccessLevel::Read, QUERY_PARAMS, QUERY_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_SQL_EXEC, Flags::UserIDRequired, AccessLevel::Write, EXEC_PARAMS, EXEC_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_SQL_CREATE, Flags::UserIDRequired, AccessLevel::Write, CREATE_PARAMS, CREATE_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_SQL_READ, Flags::None, AccessLevel::Read, READ_PARAMS, READ_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_SQL_UPDATE, Flags::UserIDRequired, AccessLevel::Write, UPDATE_PARAMS, UPDATE_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_SQL_DELETE, Flags::UserIDRequired, AccessLevel::Write, DELETE_PARAMS, DELETE_RESULT, &[], "",
                ),
                MetaMethod::new_static(
                    METH_SQL_TRANSACTION_BATCH, Flags::UserIDRequired, AccessLevel::Write, TRANSACTION_BATCH_PARAMS, TRANSACTION_BATCH_RESULT, &[], "",
                ),
            ];

            let methods = EVENTCTL_SQL_NODE_METHODS;
            match Method::from_request(&rq) {
                Method::Dir(dir) => dir.resolve(methods),
                Method::Ls(ls) => ls.resolve(methods, async move || Ok(vec![])),
                Method::Other(m) => {
                    let method = m.method();
                    let rights = escalate_event_owner_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), methods);
                    match method {
                        METH_SQL_QUERY => m.resolve(rights.await, async move || {
                            let query = QueryAndParams::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.query_read_only(query.query(), query.params()).await
                                .map(|res| res.to_rpcvalue())
                                .map_err(anyhow_to_rpc_error)
                        }),
                        METH_SQL_EXEC => m.resolve(rights.await, async move || {
                            let query = QueryAndParams::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.exec(query.query(), query.params()).await
                                .map(|res| res.to_rpcvalue())
                                .map_err(anyhow_to_rpc_error)
                        }),
                        METH_SQL_CREATE => m.resolve(rights.await, async move || {
                            let param = RecInsertParam::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.create_record_with_recchng(&param.table, &param.record, param.issuer).await
                                .map(|res| res.to_rpcvalue())
                                .map_err(anyhow_to_rpc_error)
                        }),
                        METH_SQL_READ => m.resolve(rights.await, async move || {
                            let param = RecReadParam::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let fields = qxsql::string_list_to_ref_vec(&param.fields);
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.read_record(&param.table, param.id, fields).await
                                .map(|res| res.to_rpcvalue())
                                .map_err(anyhow_to_rpc_error)
                        }),
                        METH_SQL_UPDATE => m.resolve(rights.await, async move || {
                            let param = RecUpdateParam::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.update_record_with_recchng(&param.table, param.id, &param.record, param.issuer).await
                                .map(|res| res.to_rpcvalue())
                                .map_err(anyhow_to_rpc_error)
                        }),
                        METH_SQL_DELETE => m.resolve(rights.await, async move || {
                            let param = RecDeleteParam::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.delete_record_with_recchng(&param.table, param.id, param.issuer).await
                                .map(|res| res.to_rpcvalue())
                                .map_err(anyhow_to_rpc_error)
                        }),
                        METH_SQL_TRANSACTION_BATCH => m.resolve(rights.await, async move || {
                            let param = TransactionBatchParam::try_from(rq.param().unwrap_or_default())
                                .map_err(|err| str_to_rpc_error(&err))?;
                            let sql_api = LocalEventSqlApi::new(event_id, app_state, client_cmd_tx);
                            sql_api.transaction_batch_with_recchng(&param.commands, param.issuer).await
                                .map(|res| res.to_rpcvalue())
                                // alternate format prints the failed command including the cause
                                .map_err(|err| str_to_rpc_error(&format!("{err:#}")))
                        }),
                        _ => err_unresolved_request(),
                    }
                }
            }
        }
        EventCtlNode::PushEventDbFileNode(event_id) => {
            const METH_PUSH_DB_COMMIT: &str = "commit";
            const PUSH_EVENT_DB_FILE_NODE_METHODS: &[MetaMethod] = &[
                META_METHOD_DIR, META_METHOD_LS, META_FILE_STAT, META_FILE_SIZE, META_FILE_CRC, META_FILE_SHA1, META_FILE_READ, META_FILE_WRITE, META_FILE_TRUNCATE, META_FILE_APPEND,
                MetaMethod::new_static(
                    // param is SHA-1 of the uncompressed database
                    METH_PUSH_DB_COMMIT, Flags::UserIDRequired, AccessLevel::Service, "b(20)", "n", &[], "",
                ),
            ];

            let methods = PUSH_EVENT_DB_FILE_NODE_METHODS;
            match Method::from_request(&rq) {
                Method::Dir(dir) => dir.resolve(methods),
                Method::Ls(ls) => ls.resolve(methods, async move || Ok(vec![])),
                Method::Other(m) => {
                    let method = m.method();
                    let rights = escalate_owner_or_api_token_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), methods);
                    if method == METH_PUSH_DB_COMMIT {
                        let expected_sha1 = match parse_sha1_param(rq.param().unwrap_or_default()) {
                            Ok(expected_sha1) => expected_sha1,
                            Err(err) => return resolve_error(&m, methods, err),
                        };
                        return m.resolve(rights.await, async move || {
                            State::commit_pushed_event_db(app_state, event_id, expected_sha1, client_cmd_tx).await
                                .map_err(anyhow_to_rpc_error)?;
                            Ok(RpcValue::null())
                        });
                    }
                    filenode::resolve_op(&m, &rq, methods, rights, async move |op| {
                        // commit holds the lifecycle write lock, so it cannot move the file under a running modification
                        let _commit_guard = if op.modifies_file() { Some(app_state.lock_lifecycle_shared().await) } else { None };
                        let file = pushed_event_db_file(event_id);
                        smol::unblock(move || op.execute(std::path::Path::new(&file))).await
                    }).await
                }
            }
        }
        EventCtlNode::QxChangesFeedNode(event_id) => {
            const QXCHANGES_FEED_NODE_METHODS: &[MetaMethod] = &[
                META_METHOD_DIR, META_METHOD_LS, META_FEED_LAST_ID, META_FEED_COUNT, META_FEED_READ, META_FEED_TRIM,
            ];
            resolve_feed_request(rq, app_state, event_id, QXCHANGES_FEED_NODE_METHODS).await
        }
        EventCtlNode::PullEventDbFileNode(event_id) => {
            const METH_PULL_DB_SNAPSHOT: &str = "snapshot";
            const METH_PULL_DB_SNAPSHOT_NOW: &str = "snapshotNow";
            /// Fields added to the standard file node stat, which uses keys up to 6
            const STAT_SNAPSHOT_AGE_MSEC: i32 = 7;
            const STAT_SNAPSHOT_GENERATION: i32 = 8;
            const PULL_EVENT_DB_FILE_NODE_METHODS: &[MetaMethod] = &[
                META_METHOD_DIR, META_METHOD_LS,
                MetaMethod::new_static(
                    filenode::METH_STAT, filenode::USER_ID_GETTER, AccessLevel::Service, "n", filenode::STAT_RESULT, &[],
                    "Standard file stat with the snapshot age in msec (key 7) and generation (key 8)",
                ),
                META_FILE_SIZE, META_FILE_CRC, META_FILE_SHA1,
                MetaMethod::new_static(
                    filenode::METH_READ, filenode::USER_ID_LARGE_RESULT, AccessLevel::Service,
                    "[i(0,):offset,i(0,):size,i:generation]", filenode::READ_RESULT, &[],
                    "Fails if the snapshot is not of the given generation, see the snapshot method",
                ),
                MetaMethod::new_static(
                    METH_PULL_DB_SNAPSHOT, Flags::UserIDRequired, AccessLevel::Service, "n", "i", &[],
                    "Creates DB snapshot, or postpones expiration of the existing one. Returns its generation. The snapshot expires when it is not used for 30 sec.",
                ),
                MetaMethod::new_static(
                    METH_PULL_DB_SNAPSHOT_NOW, Flags::UserIDRequired, AccessLevel::Service, "n", "i", &[],
                    "Creates new DB snapshot even if the existing one is being used. Returns its generation.",
                ),
            ];
            let methods = PULL_EVENT_DB_FILE_NODE_METHODS;
            let mut rq = rq;
            let generation = take_read_generation(&mut rq);
            match Method::from_request(&rq) {
                Method::Dir(dir) => dir.resolve(methods),
                Method::Ls(ls) => ls.resolve(methods, async move || Ok(vec![])),
                Method::Other(m) => {
                    let method = m.method();
                    if method == METH_PULL_DB_SNAPSHOT_NOW {
                        let rights = escalate_owner_or_api_token_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), methods).await;
                        return m.resolve(rights, async move || {
                            State::snapshot_event_db_now(app_state, event_id).await
                                .map(RpcValue::from)
                                .map_err(anyhow_to_rpc_error)
                        });
                    }
                    let rights = escalate_logged_in_user_rights(&rq, app_state.clone(), Some(event_id), method.to_owned(), methods);
                    let generation = match generation {
                        Ok(generation) => generation,
                        // with the caller's rights, so they get this error instead of a denied permission
                        Err(err) => return m.resolve(rights.await, async move || Err::<RpcValue, _>(anyhow_to_rpc_error(err))),
                    };
                    if method == METH_PULL_DB_SNAPSHOT {
                        return m.resolve(rights.await, async move || {
                            State::snapshot_event_db(app_state, event_id).await
                                .map(RpcValue::from)
                                .map_err(anyhow_to_rpc_error)
                        });
                    }
                    filenode::resolve_op(&m, &rq, methods, rights, async move |op| {
                        let event_snapshot = app_state.event_db_snapshot(event_id);
                        let now = std::time::Instant::now();
                        // held until the operation is done, so the file cannot be replaced meanwhile
                        let snapshot = event_snapshot.read(now, generation).await?;
                        let is_stat = matches!(op, filenode::FileOp::Stat);
                        let file = snapshot.file.clone();
                        let result = smol::unblock(move || op.execute(std::path::Path::new(&file))).await?;
                        if !is_stat {
                            return Ok(result);
                        }
                        let mut stat = result.as_imap().clone();
                        stat.insert(STAT_SNAPSHOT_AGE_MSEC, (snapshot.age(now).as_millis() as i64).into());
                        stat.insert(STAT_SNAPSHOT_GENERATION, snapshot.generation.into());
                        Ok(stat.into())
                    }).await
                }
            }
        }
    }
}

/// Takes the generation out of the `[offset, size, generation]` param of the pullDb read method,
/// so the standard file node param is left. `None` for other methods.
fn take_read_generation(rq: &mut RpcMessage) -> anyhow::Result<Option<i64>> {
    if rq.method() != Some(filenode::METH_READ) {
        return Ok(None);
    }
    let param = rq.param().unwrap_or_default();
    let [offset, size, generation] = param.as_list().as_slice() else {
        anyhow::bail!("Invalid read param, [offset, size, generation] expected, got: {}", param.to_cpon());
    };
    let generation = i64::try_from(generation).map_err(|e| anyhow::anyhow!("Invalid read generation: {e}"))?;
    let standard_param = RpcValue::from(vec![offset.clone(), size.clone()]);
    rq.set_param(standard_param);
    Ok(Some(generation))
}

/// Handles a request of the event qefeed DB record log node.
async fn resolve_feed_request(rq: RpcMessage, app_state: SharedAppState, event_id: EventId, methods: &'static [MetaMethod]) -> RequestHandlerResult {
    match Method::from_request(&rq) {
        Method::Dir(dir) => dir.resolve(methods),
        Method::Ls(ls) => ls.resolve(methods, async move || Ok(vec![])),
        Method::Other(m) => {
            let op = match FeedOp::from_request(m.method(), rq.param().unwrap_or_default()) {
                Some(Ok(op)) => op,
                Some(Err(err)) => return resolve_error(&m, methods, err),
                None => return err_unresolved_request(),
            };
            let rights = escalate_owner_or_api_token_rights(&rq, app_state.clone(), Some(event_id), m.method().to_owned(), methods).await;
            m.resolve(rights, async move || {
                let event = app_state.opened_event(event_id).map_err(anyhow_to_rpc_error)?;
                let db = event.use_qefeed_db().await.map_err(anyhow_to_rpc_error)?;
                let result = match op {
                    FeedOp::LastId => qefeed::last_id(&db).await.map(RpcValue::from),
                    FeedOp::Count => qefeed::count(&db).await.map(RpcValue::from),
                    FeedOp::Read { ids_above, count } => qefeed::read(&db, ids_above, count).await
                        .map(|updates| updates.into_iter().map(|update| QxChangeFeedRecord::from(update).to_rpcvalue()).collect::<Vec<_>>().into()),
                    FeedOp::Trim { up_to_id } => trim_feed(&app_state, event_id, &db, up_to_id).await.map(RpcValue::from),
                };
                result.map_err(anyhow_to_rpc_error)
            })
        }
    }
}

/// Trims the feed up to `up_to_id`, refused in Master DB mode. Changes left in the feed are applied
/// by qxeventd itself in Master DB mode, see [`replay_queued_changes`], the feed is empty after
/// a successful replay. Changes not applied yet, because the replay failed or is still running,
/// would be lost if QuickEvent trimmed them.
///
/// The refusal does not prevent changes from being applied twice, QuickEvent has to trim
/// the changes it applied before the event leaves Replica DB mode.
async fn trim_feed(app_state: &SharedAppState, event_id: EventId, db: &async_sqlite::Pool, up_to_id: i64) -> anyhow::Result<i64> {
    if app_state.event_db_mode(event_id).await? == EventDbMode::Master {
        anyhow::bail!("Event {event_id} qxChangesFeed cannot be trimmed in Master DB mode");
    }
    qefeed::trim(db, up_to_id).await
}

/// Emits the new last ID of the `eventctl/<event_id>/qxChangesFeed` node.
fn emit_feed_last_id_chng(client_cmd_tx: &ClientCommandSender, event_id: EventId, last_id: i64) {
    let message = RpcMessage::new_signal_with_source(format!("eventctl/{event_id}/qxChangesFeed"), SIG_LAST_ID_CHNG, qefeed::METH_LAST_ID)
        .with_param(last_id);
    if let Err(err) = client_cmd_tx.send_message(message) {
        warn!("Failed to send {SIG_LAST_ID_CHNG} signal for event {event_id}: {err}");
    }
}

fn parse_sha1_param(param: &RpcValue) -> anyhow::Result<Vec<u8>> {
    let sha1 = <&[u8]>::try_from(param).map_err(|e| anyhow::anyhow!("Invalid SHA-1 param: {e}"))?;
    if sha1.len() != 20 {
        anyhow::bail!("Invalid SHA-1 param, 20 bytes expected, got: {}", sha1.len());
    }
    Ok(sha1.to_vec())
}

async fn list_events(app_state: SharedAppState) -> Vec<String> {
    app_state.open_event_ids()
        .into_iter()
        .map(|id| format!("{id}"))
        .collect()
}

#[derive(Debug, Serialize, Deserialize, RpcTypeStr)]
struct LateEntryParams {
    stage_id: i64,
    change_id: Option<i64>,
    late_entry: Option<LateEntry>, // drop change if None
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issuer: Option<String>,
}
/// Writes the card readout to the master event DB in Master DB mode, returns the `cards` ID.
/// The master DB is in QuickEvent in Replica DB mode, the card is queued in the qxChangesFeed then,
/// the feed record ID is returned.
async fn push_read_card(app_state: &SharedAppState, event_id: EventId, card: ReadCard, user_id: Option<String>, client_cmd_tx: &ClientCommandSender) -> Result<RpcValue, RpcError> {
    match app_state.event_db_mode(event_id).await.map_err(anyhow_to_rpc_error)? {
        EventDbMode::Master => {
            let qxsql = LocalEventSqlApi::new(event_id, app_state.clone(), client_cmd_tx.clone());
            let (_, current_stage) = EventConfig::load_stages(&qxsql).await.map_err(anyhow_to_rpc_error)?;
            let id = write_read_card(&qxsql, &card, current_stage).await.map_err(anyhow_to_rpc_error)?;
            shvproto::to_rpcvalue(&id).map_err(|err| str_to_rpc_error(&err.to_string()))
        }
        EventDbMode::Replica => {
            let update = QxChangeUpdate {
                id: 0,
                created: chrono::Utc::now().fixed_offset(),
                user_id,
                stage_id: None,
                change_id: None,
                data: QxChangeData::ReadCard(card),
            };
            let event = app_state.opened_event(event_id).map_err(anyhow_to_rpc_error)?;
            let db = event.use_qefeed_db().await.map_err(anyhow_to_rpc_error)?;
            let id = qefeed::append(&db, &update).await.map_err(anyhow_to_rpc_error)?;
            emit_feed_last_id_chng(client_cmd_tx, event_id, id);
            Ok(RpcValue::from(id))
        }
        db_mode => Err(str_to_rpc_error(&format!("Read cards cannot be pushed in {db_mode:?} DB mode"))),
    }
}

/// Writes the card readout of `stage` to the master event DB, returns the `cards` ID.
async fn write_read_card(qxsql: &LocalEventSqlApi, card: &ReadCard, stage: usize) -> anyhow::Result<qxsql::RecId> {
    qxsql.create_record_with_recchng("cards", &read_card_record(card, stage as i64), None).await
}

/// QuickEvent SI time of a card without the time.
const NO_SI_TIME: i64 = 0xEEEE;

/// `cards` table record of the card readout of `stage_id`, like QuickEvent CardReaderPlugin::saveCardToSql() makes it.
/// The card is not assigned to a run. QuickEvent stores card times in seconds, `0xEEEE` if there is none,
/// a punch as `[code, seconds, msec]`. The whole card is stored as JSON in `data`.
fn read_card_record(card: &ReadCard, stage_id: i64) -> qxsql::Record {
    let si_time = |time: Option<SiMillis>| time.map_or(NO_SI_TIME, |SiMillis(ms)| ms / 1000);
    let punches = card.punches.iter().map(|punch| [punch.code, punch.time.0 / 1000, punch.time.0 % 1000]).collect::<Vec<_>>();
    record_from_slice(&[
        ("stageId", stage_id.into()),
        ("stationNumber", 0.into()),
        ("siId", card.card_number.into()),
        ("checkTime", si_time(card.check_time).into()),
        ("startTime", si_time(card.start_time).into()),
        ("finishTime", si_time(card.finish_time).into()),
        ("punches", serde_json::to_string(&punches).unwrap_or_default().into()),
        ("data", serde_json::to_string(card).unwrap_or_default().into()),
    ])
}

/// Appends the late entry update to the event qxChangesFeed and emits its new last ID.
/// Returns the ID of the appended record for a new late entry, `true` for a change of an existing one.
async fn append_late_entry_update(app_state: &SharedAppState, event_id: EventId, params: LateEntryParams, user_id: String, client_cmd_tx: &ClientCommandSender) -> Result<RpcValue, RpcError> {
    if params.change_id.is_none() && params.late_entry.is_none() {
        return Err(str_to_rpc_error("Run or Class ID is required"));
    }
    let update = QxChangeUpdate {
        id: 0,
        created: chrono::Utc::now().fixed_offset(),
        user_id: Some(user_id),
        stage_id: Some(params.stage_id),
        change_id: params.change_id,
        data: QxChangeData::LateEntry(params.late_entry),
    };
    let event = app_state.opened_event(event_id).map_err(anyhow_to_rpc_error)?;
    let db = event.use_qefeed_db().await.map_err(anyhow_to_rpc_error)?;
    let id = qefeed::append(&db, &update).await.map_err(anyhow_to_rpc_error)?;
    emit_feed_last_id_chng(client_cmd_tx, event_id, id);
    Ok(if update.change_id.is_some() { RpcValue::from(true) } else { RpcValue::from(id) })
}

/// Writes the late entry change to the master event DB, it has to be checked by [`check_late_entry_change`]
/// or come from the qxChangesFeed, where it was authorized.
/// Returns the `qxchanges` ID of a new late entry, whether an existing one was changed or dropped otherwise.
async fn write_late_entry_change(qxsql: &LocalEventSqlApi, params: LateEntryParams, user_id: String, created: chrono::DateTime<chrono::FixedOffset>) -> Result<RpcValue, RpcError> {
    if let Some(qxchange_id) = params.change_id {
        if params.late_entry.is_none() {
            // delete existing record with no changes
            let ok = qxsql.delete_record_with_recchng("qxchanges", qxchange_id.into(), None).await.map_err(anyhow_to_rpc_error)?;
            return Ok(RpcValue::from(ok))
        }
        let qxchange = QxChangeRecordChange {
            data: Some(params.late_entry.map(Data::LateEntry)),
            ..Default::default()
        };
        let ok = qxsql.update_record_with_recchng("qxchanges", qxchange_id.into(), &qxchange.to_record(), None).await.map_err(anyhow_to_rpc_error)?;
        Ok(RpcValue::from(ok))
    } else {
        let Some((foreign_table, foreign_id)) = params.late_entry.as_ref().map(late_entry_target) else {
            return Err(str_to_rpc_error("Run or Class ID is required"));
        };
        let qxchange = QxChangeRecord {
            stage_id: params.stage_id,
            foreign_table: Some(foreign_table.to_string()),
            foreign_id: Some(foreign_id),
            data_type: "LateEntry".to_string(),
            data: params.late_entry.map(Data::LateEntry),
            user_id: Some(user_id),
            status: qxchange::Status::default(),
            paid: false,
            status_message: None,
            created,
        };

        let id = qxsql.create_record_with_recchng("qxchanges", &qxchange.to_record(), None).await.map_err(anyhow_to_rpc_error)?;
        shvproto::to_rpcvalue(&id).map_err(|err| str_to_rpc_error(&err.to_string()))
    }
}

/// Applies changes queued in the feed in Replica DB mode to the master event DB, once the event
/// is in Master DB mode, QuickEvent is not the master anymore then. Late entry updates were
/// authorized when they were queued, so they are applied as they are, read cards are written
/// to the stage being run when they were pushed, see [`EventConfig::stage_at`].
///
/// Each change is trimmed in the feed before it is written to the event DB. The feed and the event
/// DB are separate files, so a close or crash between the two cannot be made atomic: applying
/// a change twice would duplicate a card or a new late entry, and a duplicated run late entry
/// would violate the `qxchanges` unique index, which would stop each later replay. A change whose
/// write fails after the trim is lost instead, it is logged with the error.
///
/// The replay stops on an error, so the rest is applied next time.
/// Returns the number of applied changes.
pub(crate) async fn replay_queued_changes(app_state: &SharedAppState, event_id: EventId, client_cmd_tx: &ClientCommandSender) -> anyhow::Result<usize> {
    let event = app_state.opened_event(event_id)?;
    // Concurrent replays would apply the same changes twice.
    let _replay = event.lock_feed_replay().await;
    let qxsql = LocalEventSqlApi::new(event_id, app_state.clone(), client_cmd_tx.clone());
    let mut applied = 0;
    loop {
        if app_state.event_db_mode(event_id).await? != EventDbMode::Master {
            return Ok(applied);
        }
        let updates = {
            let db = event.use_qefeed_db().await?;
            qefeed::read(&db, 0, qefeed::MAX_READ_RECORDS).await?
        };
        if updates.is_empty() {
            return Ok(applied);
        }
        for update in updates {
            let update_id = update.id;
            // logged with the error, so a lost change can be applied manually
            let lost = format!("it is trimmed and lost: {update:?}");
            {
                let db = event.use_qefeed_db().await?;
                qefeed::trim_record(&db, update_id).await?;
            }
            match update.data {
                QxChangeData::LateEntry(late_entry) => {
                    let (Some(stage_id), Some(user_id)) = (update.stage_id, update.user_id) else {
                        anyhow::bail!("Queued late entry update {update_id} of event {event_id} is missing its stage or user ID, {lost}");
                    };
                    let params = LateEntryParams {
                        stage_id,
                        change_id: update.change_id,
                        late_entry,
                        issuer: None,
                    };
                    write_late_entry_change(&qxsql, params, user_id, update.created).await
                        .map_err(|err| anyhow::anyhow!("Failed to apply queued late entry update {update_id} of event {event_id}: {err}, {lost}"))?;
                }
                QxChangeData::ReadCard(card) => {
                    // the stage being run when the card was pushed, the current stage may have changed since
                    let stage = EventConfig::load(&qxsql).await
                        .map_err(|err| anyhow::anyhow!("Failed to load config of event {event_id}: {err}, {lost}"))?
                        .stage_at(update.created);
                    write_read_card(&qxsql, &card, stage).await
                        .map_err(|err| anyhow::anyhow!("Failed to write queued read card {update_id} of event {event_id}: {err}, {lost}"))?;
                }
            }
            applied += 1;
        }
    }
}

/// Table and id of the run or class the late entry is about.
fn late_entry_target(late_entry: &LateEntry) -> (&'static str, i64) {
    match late_entry.kind {
        qxchange::LateEntryKind::Update { run_id } | qxchange::LateEntryKind::DeleteEntry { run_id } => ("runs", run_id),
        qxchange::LateEntryKind::NewEntry { class_id } => ("classes", class_id),
    }
}

/// Checks that the caller with `role` may make the late entry change in `params`:
/// - an existing change can be changed or dropped only by its author or an event organizer, and only while Pending,
/// - a change stays about the same run or class,
/// - late entries can be made only for an existing stage that is not run yet, not before the event's current stage.
async fn check_late_entry_change(qxsql: &LocalEventSqlApi, params: &LateEntryParams, role: &EventRole) -> Result<(), RpcError> {
    let stage = if let Some(change_id) = params.change_id {
        let result = qxsql.query(
            "SELECT user_id, status, stage_id, foreign_table, foreign_id FROM qxchanges WHERE id = :id AND data_type = 'LateEntry'",
            Some(&record_from_slice(&[("id", change_id.into())])),
        ).await.map_err(anyhow_to_rpc_error)?;
        let Some(row) = result.rows.first() else {
            return Err(str_to_rpc_error(&format!("Late entry {change_id} does not exist")));
        };
        let column = |ix: usize| row.get(ix).unwrap_or(&DbValue::Null);
        let is_author_or_organizer = match role {
            EventRole::LoggedInCompetitor(email) => column(0).as_str() == Some(email.as_str()),
            EventRole::Other => false,
            EventRole::Owner(_) | EventRole::Admin(_) | EventRole::ApiTokenHolder | EventRole::Organizer(_) => true,
        };
        if !is_author_or_organizer {
            return Err(permission_denied("Only the author or an event organizer can change a late entry"));
        }
        if column(1).as_str() != Some("Pending") {
            return Err(str_to_rpc_error("Only a pending late entry can be changed"));
        }
        if let Some(late_entry) = &params.late_entry {
            let (table, id) = late_entry_target(late_entry);
            if column(3).as_str() != Some(table) || column(4).to_int() != Some(id) {
                return Err(str_to_rpc_error("A late entry cannot be changed to another run or class"));
            }
        }
        column(2).to_int().ok_or_else(|| str_to_rpc_error(&format!("Late entry {change_id} has no stage")))?
    } else {
        params.stage_id
    };

    let (stage_count, current_stage) = EventConfig::load_stages(qxsql).await.map_err(anyhow_to_rpc_error)?;
    let stage_exists = usize::try_from(stage).is_ok_and(|stage| (1..=stage_count).contains(&stage));
    if !stage_exists {
        return Err(str_to_rpc_error(&format!("Stage {stage} does not exist")));
    }
    if usize::try_from(stage).is_ok_and(|stage| stage < current_stage) {
        return Err(str_to_rpc_error(&format!("Late entries of stage {stage} cannot be changed, stage {current_stage} is running")));
    }
    Ok(())
}

impl TryFrom<&RpcValue> for LateEntryParams {
    type Error = String;
    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_event_record_params_try_from_rpcvalue() {
        let value = RpcValue::from_cpon(r#"{"event_id":2,"change":{"api_token":"gubosinori","config":{"members":{"member@example.com":"Organizer"}},"stage_count":3}}"#).unwrap();
        let params = UpdateEventRecordParams::try_from_rpcvalue(&value).unwrap();

        assert_eq!(params.event_id, 2);
        assert_eq!(params.change.stage_count, Some(3));
        // the API token cannot be changed, it is not a part of the change
        assert!(!params.change.to_record().contains_key("api_token"));
        let config = params.change.config.unwrap();
        assert!(matches!(config.members.get("member@example.com"), Some(Role::Organizer)));
    }

    #[test]
    fn event_db_mode_try_from_rpcvalue() {
        let value = RpcValue::from_cpon(r#""Replica""#).unwrap();
        let db_mode = EventDbMode::try_from_rpcvalue(&value).unwrap();

        assert_eq!(db_mode, EventDbMode::Replica);
        assert_eq!(db_mode.to_rpcvalue().to_cpon(), r#""Replica""#);
        assert!(EventDbMode::try_from_rpcvalue(&RpcValue::from_cpon(r#""Foo""#).unwrap()).is_err());
    }

    #[test]
    fn params_reject_missing_field() {
        assert!(UpdateEventRecordParams::try_from_rpcvalue(&RpcValue::from_cpon(r#"{"event_id":2}"#).unwrap()).is_err());
    }

    #[test]
    fn event_record_rpc_types() {
        assert_eq!(
            EventRecord::RPC_TYPE_STR,
            "{i:id,s:name,s:place,s:date,s:time,i:stage_count,s:owner,{{s[Organizer,Banned]}:members}:config,s[Archived,ReadOnly,Master,Replica]:db_mode}"
        );
        assert_eq!(
            UpdateEventRecordParams::RPC_TYPE_STR,
            "{i:event_id,{s|n:name,s|n:place,s|n:date,s|n:time,i|n:stage_count,s|n:owner,{{s[Organizer,Banned]}:members}|n:config,s[Archived,ReadOnly,Master,Replica]|n:db_mode}:change}"
        );
        assert_eq!(EventDbMode::RPC_TYPE_STR, "s[Archived,ReadOnly,Master,Replica]");
        assert_eq!(ListEventsResult::RPC_TYPE_STR, "[{i:id,s:name,s:place,i:stage_count,s:date,s:time,s:owner,s[Archived,ReadOnly,Master,Replica]:db_mode}]");

        let record = EventRecord {
            id: 1,
            name: "ev".into(),
            place: "Brno".into(),
            date: "2026-10-31".into(),
            time: "10:00:00".into(),
            stage_count: 2,
            owner: "owner".into(),
            config: crate::qxeventconfig::QxEventConfig {
                members: [("member".to_string(), Role::Organizer)].into(),
            },
            db_mode: crate::state::EventDbMode::Master,
        };
        let value = record.to_rpcvalue();
        assert_eq!(value.get("date").unwrap().as_str(), "2026-10-31");
        assert_eq!(value.get("time").unwrap().as_str(), "10:00:00");
        let change = crate::state::EventRecordChange {
            date: Some(record.date.clone()),
            time: Some(record.time.clone()),
            ..Default::default()
        };
        assert_eq!(change.to_record(), qxsql::sql::record_from_slice(&[
            ("date", "2026-10-31".into()),
            ("time", "10:00:00".into()),
        ]));
        assert_eq!(value.get("db_mode").unwrap().as_str(), "Master");
        assert_eq!(value.get("config").unwrap().get("members").unwrap().get("member").unwrap().as_str(), "Organizer");
    }

    #[test]
    fn single_field_param_is_map() {
        let params = EventIdParam::try_from_rpcvalue(&RpcValue::from_cpon(r#"{"event_id":42}"#).unwrap()).unwrap();
        assert_eq!(params.event_id, 42);
        assert_eq!(params.to_rpcvalue().to_cpon(), r#"{"event_id":42}"#);
        assert!(EventIdParam::try_from_rpcvalue(&RpcValue::from_cpon("42").unwrap()).is_err());
        assert_eq!(EventIdParam::RPC_TYPE_STR, "{i:event_id}");

        let params = ApiTokenParam::try_from_rpcvalue(&RpcValue::from_cpon(r#"{"api_token":"tok"}"#).unwrap()).unwrap();
        assert_eq!(params.api_token, "tok");
        assert_eq!(params.to_rpcvalue().to_cpon(), r#"{"api_token":"tok"}"#);
    }
}
