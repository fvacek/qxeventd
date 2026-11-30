use async_sqlite::rusqlite::types::ValueRef;
use async_trait::async_trait;
use qxsql::{DbValue, RecChng, sql::{DbField, ExecResult, QueryResult}};
use qxsql::sql::Record;
use shvclient::ClientCommandSender;

pub struct LocalDbSqlApi(async_sqlite::Pool, Option<ClientCommandSender>);

impl LocalDbSqlApi {
    /// Like `query`, but rejects a statement that would modify the database, for queries sent by clients.
    /// `query` itself cannot, `qxsql` inserts records by `INSERT ... RETURNING` through it.
    pub async fn query_read_only(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> {
        let empty_params = Record::default();
        sql_query(&self.0, query, params.unwrap_or(&empty_params), true).await
    }
    pub fn new(pool: async_sqlite::Pool, client_command_sender: ClientCommandSender) -> Self {
        Self(pool, Some(client_command_sender))
    }
    pub fn new_without_recchng(pool: async_sqlite::Pool) -> Self {
        Self(pool, None)
    }
}

#[async_trait]
impl qxsql::QxSqlApi for LocalDbSqlApi {
    async fn query(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> { let empty_params = Record::default();
        let params = params.unwrap_or(&empty_params);
        sql_query(&self.0, query, params, false).await
    }
    async fn exec(&self, query: &str, params: Option<&Record>) -> anyhow::Result<ExecResult> {
        let empty_params = Record::default();
        let params = params.unwrap_or(&empty_params);
        sql_exec(&self.0, query, params).await
    }
}

#[async_trait]
impl qxsql::QxSqlApiRecChng for LocalDbSqlApi {
    fn filter_recchng(&self, mut recchng: RecChng) -> Option<RecChng> {
        if let Some(mut record) = recchng.record.take() {
            record.remove("api_token");
            recchng.record = Some(record);
        }
        Some(recchng)
    }

    async fn client_command_sender(&self) -> Option<ClientCommandSender> {
        self.1.clone()
    }

}

fn convert_dbvalue_to_sql(key: &str, value: &DbValue) -> Result<async_sqlite::rusqlite::types::Value, async_sqlite::rusqlite::Error> {
    match value {
        DbValue::String(s) => Ok(s.as_str().to_string().into()),
        DbValue::Int(i) => Ok((*i).into()),
        DbValue::DateTime(dt) => Ok(dt.to_rfc3339().into()),
        DbValue::Null => Ok(async_sqlite::rusqlite::types::Value::Null),
        DbValue::Blob(b) => Ok(b.clone().into()),
        DbValue::Bool(b) => Ok((*b).into()),
        _ => Err(async_sqlite::rusqlite::Error::ToSqlConversionFailure(
            format!("Unsupported value type for field {}", key).into(),
        )),
    }
}

pub(crate) fn process_record_params(record: &Record) -> Result<Vec<(String, async_sqlite::rusqlite::types::Value)>, async_sqlite::rusqlite::Error> {
    let mut params: Vec<(String, async_sqlite::rusqlite::types::Value)> = Vec::new();

    for (key, value) in record.iter() {
        let param_name = format!(":{}", key);
        let sql_value = convert_dbvalue_to_sql(key, value)?;
        params.push((param_name, sql_value));
    }
    Ok(params)
}

pub(crate) fn create_param_refs(params: &[(String, async_sqlite::rusqlite::types::Value)]) -> Vec<(&str, &dyn async_sqlite::rusqlite::ToSql)> {
    params
        .iter()
        .map(|(name, val)| (name.as_str(), val as &dyn async_sqlite::rusqlite::ToSql))
        .collect()
}

async fn sql_query(
    db_pool: &async_sqlite::Pool,
    query: &str,
    params: &Record,
    read_only: bool,
) -> anyhow::Result<QueryResult> {
    let query = query.to_string();
    let params = process_record_params(params)?;
    let table = db_pool
        .conn(move |conn| {
            let param_refs = create_param_refs(&params);
            let mut stmt = conn.prepare(&query)?;
            // Running the statement executes it, whatever it is, a non read-only one must not even start.
            if read_only && !stmt.readonly() {
                return Ok(None);
            }
            let fields: Vec<DbField> = stmt.column_names().iter().map(|s| DbField { name: s.to_string() }).collect();
            let rows = stmt
                .query_map(&param_refs[..], |row| {
                    let mut rec: Vec<DbValue> = Vec::new();
                    for i in 0..fields.len() {
                        let value = row.get_ref(i)?; // <-- get a ValueRef (borrowed SQL value)
                        match value {
                            ValueRef::Null => rec.push(DbValue::Null),
                            ValueRef::Integer(i) => rec.push(i.into()),
                            ValueRef::Real(r) => rec.push(r.into()),
                            ValueRef::Text(t) => rec.push(String::from_utf8_lossy(t).to_string().into()),
                            ValueRef::Blob(b) => rec.push(b.into()),
                        };
                    }
                    Ok(rec)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some(QueryResult { fields, rows }))
        })
        .await?;
    table.ok_or_else(|| anyhow::anyhow!("Only read-only statements are allowed in query, use exec to modify data"))
}

async fn sql_exec(
    db_pool: &async_sqlite::Pool,
    query: &str,
    params: &Record
) -> anyhow::Result<ExecResult> {
    let query = query.to_string();
    let params = process_record_params(params)?;
    let result = db_pool
        .conn(move |conn| {
            let param_refs = create_param_refs(&params);
            let mut stmt = conn.prepare(&query)?;
            let rows_affected = stmt.execute(&param_refs[..])?;
            Ok(ExecResult { rows_affected: rows_affected as i64, insert_id: None })
        })
        .await?;
    Ok(result)
}
