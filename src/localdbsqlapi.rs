use anyhow::Context;
use async_sqlite::rusqlite::{Connection, TransactionBehavior, types::ValueRef};
use async_trait::async_trait;
use qxsql::{DbValue, RecChng, RecId, RecSqlCommand, sql::{DbField, ExecResult, QueryResult}};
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
    /// Runs `func` in a transaction, it is rolled back on an error.
    pub async fn transaction<T: Send + 'static>(&self, func: impl FnOnce(&Connection) -> anyhow::Result<T> + Send + 'static) -> anyhow::Result<T> {
        // The closure can fail only with an SQLite error, so the result of `func` is passed inside.
        self.0.conn_mut(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let result = func(&tx);
            if result.is_ok() {
                tx.commit()?;
            }
            Ok(result)
        }).await?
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
    async fn transaction_batch(&self, commands: &[RecSqlCommand], _issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        let commands = commands.to_vec();
        // The closure can fail only with an SQLite error, so the result of the batch is passed inside.
        self.0.conn_mut(move |conn| Ok(sql_transaction_batch(conn, &commands))).await?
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

fn read_query_result(stmt: &mut async_sqlite::rusqlite::Statement<'_>, param_refs: &[(&str, &dyn async_sqlite::rusqlite::ToSql)]) -> Result<QueryResult, async_sqlite::rusqlite::Error> {
    let fields: Vec<DbField> = stmt.column_names().iter().map(|s| DbField { name: s.to_string() }).collect();
    let rows = stmt
        .query_map(param_refs, |row| {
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
    Ok(QueryResult { fields, rows })
}

/// The transaction is rolled back when dropped without commit, i.e. on any error.
fn sql_transaction_batch(conn: &mut async_sqlite::rusqlite::Connection, commands: &[RecSqlCommand]) -> anyhow::Result<Vec<RecId>> {
    let tx = conn.transaction_with_behavior(async_sqlite::rusqlite::TransactionBehavior::Immediate)?;
    let ids = commands.iter().enumerate()
        .map(|(ix, command)| exec_rec_command(&tx, command).with_context(|| format!("Batch command {ix}")))
        .collect::<anyhow::Result<Vec<_>>>()?;
    tx.commit()?;
    Ok(ids)
}

/// Executes a single command, returns ID of the affected record. It is an error if there is none.
/// It does not open a transaction, the caller has to, if more commands belong together.
pub(crate) fn exec_rec_command(conn: &async_sqlite::rusqlite::Connection, command: &RecSqlCommand) -> anyhow::Result<RecId> {
    let (query, params) = command.to_query()?;
    let params = process_record_params(&params)?;
    let result = read_query_result(&mut conn.prepare(&query)?, &create_param_refs(&params))?;
    command.check_result(&result)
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
            read_query_result(&mut stmt, &param_refs).map(Some)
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

#[cfg(test)]
mod tests {
    use super::*;
    use qxsql::{QxSqlApi, sql::record_from_slice};

    fn update(id: i64, start: DbValue) -> RecSqlCommand {
        RecSqlCommand::Update { table: "runs".into(), id: id.into(), record: record_from_slice(&[("starttimems", start)]), expected: None }
    }

    async fn starts(sql_api: &LocalDbSqlApi) -> Vec<Vec<DbValue>> {
        sql_api.query("SELECT id, starttimems FROM runs ORDER BY id", None).await.unwrap().rows
    }

    #[test]
    fn transaction_batch_is_atomic() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let pool = async_sqlite::PoolBuilder::new().path(dir.path().join("test.db")).open().await.unwrap();
            let sql_api = LocalDbSqlApi::new_without_recchng(pool);
            sql_api.exec("CREATE TABLE runs (id INTEGER PRIMARY KEY, starttimems INTEGER)", None).await.unwrap();
            sql_api.exec("INSERT INTO runs VALUES (1, 10), (2, 20)", None).await.unwrap();

            let ids = sql_api.transaction_batch(&[update(1, 20.into()), update(2, 10.into())], None).await.unwrap();
            assert_eq!(ids, vec![1.into(), 2.into()]);
            let swapped = vec![vec![1.into(), 20.into()], vec![2.into(), 10.into()]];
            assert_eq!(starts(&sql_api).await, swapped);

            let expecting = |expected: DbValue| RecSqlCommand::Update {
                table: "runs".into(),
                id: 2.into(),
                record: record_from_slice(&[("starttimems", 10.into())]),
                expected: Some(record_from_slice(&[("starttimems", expected)])),
            };
            sql_api.transaction_batch(&[expecting(10.into())], None).await.unwrap();
            for unexpected in [DbValue::Null, 11.into()] {
                let err = sql_api.transaction_batch(&[update(1, 99.into()), expecting(unexpected)], None).await.unwrap_err();
                assert!(format!("{err:#}").contains("changed in the meantime"), "{err:#}");
            }
            assert_eq!(starts(&sql_api).await, swapped);

            let delete = RecSqlCommand::Delete { table: "runs".into(), id: 2.into() };
            let err = sql_api.transaction_batch(&[update(1, DbValue::Null), delete.clone(), update(3, 0.into())], None).await.unwrap_err();
            assert_eq!(format!("{err:#}"), "Batch command 2: Record 3 does not exist in runs");
            assert_eq!(starts(&sql_api).await, swapped);

            let create = RecSqlCommand::Create { table: "runs".into(), record: record_from_slice(&[("starttimems", 30.into())]) };
            let ids = sql_api.transaction_batch(&[create, update(1, DbValue::Null), delete], None).await.unwrap();
            assert_eq!(ids, vec![3.into(), 1.into(), 2.into()]);
            assert_eq!(starts(&sql_api).await, vec![vec![1.into(), DbValue::Null], vec![3.into(), 30.into()]]);
        });
    }
}
