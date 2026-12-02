//! Db2 LUW through the IBM Data Server Driver (clidriver) over ODBC. The
//! driver library is loaded at connect time by our own minimal FFI
//! (`db2_cli`): no link-time libdb2, no odbc-api / odbc-sys (the driver's
//! SQLLEN is 32-bit on macOS arm64). Schemas are catalogs in `SYSCAT`.

use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::Value;

use super::db2_cli::{
    Cli, Conn, Env, SQL_BIGINT, SQL_BINARY, SQL_BIT, SQL_BLOB, SQL_CLOB, SQL_DATE, SQL_DBCLOB,
    SQL_DECIMAL, SQL_DOUBLE, SQL_FLOAT, SQL_INTEGER, SQL_LONGVARBINARY, SQL_LONGVARCHAR,
    SQL_NUMERIC, SQL_REAL, SQL_SMALLINT, SQL_TIME, SQL_TIMESTAMP, SQL_TINYINT, SQL_TYPE_DATE,
    SQL_TYPE_TIME, SQL_TYPE_TIMESTAMP, SQL_VARBINARY, SQL_WLONGVARCHAR, Statement,
};
use super::{Db, Driver, Fut, WindowReq};
use crate::console::Source;
use crate::db::{
    self, DbResult, GridColumnMeta, IndexDef, ObjectTree, SavedConnection, Stmt, WhereClause,
};
use crate::engine::{Dialect, Engine};
use crate::objects::{ObjKind, Script};

const D: Dialect = Dialect::Db2;

pub struct Db2 {
    conn: Arc<Mutex<Arc<Conn>>>,
    /// `CURRENT SCHEMA` at connect time (the sidebar's starting point).
    schema: String,
}

pub async fn connect(
    conn: &SavedConnection,
    host: String,
    port: u16,
    secret: String,
) -> DbResult<Db> {
    let user = conn.user.clone();
    let dsn = connection_string(&host, port, conn.database.trim(), &user, &secret);
    let fallback = user.to_uppercase();
    let (dbc, schema) = blocking(move || {
        let cli = Cli::load()?;
        let env = Env::new(&cli)?;
        let dbc = env.connection()?;
        dbc.open(&dsn)?;
        // The optimizer's default schema follows the user; the query is the
        // one the driver side also uses for the picker.
        let schema = current_schema(&dbc).unwrap_or(fallback);
        Ok((dbc, schema))
    })
    .await?;
    Ok(Db::new(Db2 {
        conn: Arc::new(Mutex::new(dbc)),
        schema,
    }))
}

/// `HOSTNAME=..;PORT=..;DATABASE=..;UID=..;PWD=..;PROTOCOL=TCPIP;` — no
/// `DRIVER=` (the clidriver is loaded, not registered).
fn connection_string(host: &str, port: u16, database: &str, user: &str, password: &str) -> String {
    format!(
        "HOSTNAME={};PORT={port};DATABASE={};UID={};PWD={};PROTOCOL=TCPIP;",
        dsn_value(host),
        dsn_value(database),
        dsn_value(user),
        dsn_value(password)
    )
}

/// A value for the connection string: one with `;`, `{` or `}` is enclosed
/// in braces and its `}` doubled (the ODBC rule).
fn dsn_value(v: &str) -> String {
    if v.contains(';') || v.contains('{') || v.contains('}') {
        format!("{{{}}}", v.replace('}', "}}"))
    } else {
        v.to_string()
    }
}

/// A single-quoted SQL literal; user-supplied names never reach SQL any
/// other way. A NUL byte is refused (it would cut the statement short at the
/// FFI boundary).
pub fn sql_literal(s: &str) -> DbResult<String> {
    if s.contains('\0') {
        return Err("NUL byte in a SQL literal".into());
    }
    Ok(format!("'{}'", s.replace('\'', "''")))
}

/// Inline statement parameters as literals (`?` outside strings, quoted
/// identifiers and comments). The FFI binds nothing; the values come from
/// `WhereClause` / grid saves and are escaped by [`sql_literal`].
fn inline_params(sql: &str, params: &[Option<String>]) -> DbResult<String> {
    let mut out = String::with_capacity(sql.len());
    let mut it = params.iter();
    let (mut single, mut double) = (false, false);
    let (mut line_comment, mut block_comment) = (false, false);
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if line_comment {
            out.push(c);
            if c == '\n' {
                line_comment = false;
            }
            continue;
        }
        if block_comment {
            out.push(c);
            if c == '*' && chars.peek() == Some(&'/') {
                out.push(chars.next().unwrap());
                block_comment = false;
            }
            continue;
        }
        match c {
            // `''` toggles twice: still inside the string.
            '\'' if !double => {
                single = !single;
                out.push(c);
            }
            '"' if !single => {
                double = !double;
                out.push(c);
            }
            '-' if !single && !double && chars.peek() == Some(&'-') => {
                out.push(c);
                out.push(chars.next().unwrap());
                line_comment = true;
            }
            '/' if !single && !double && chars.peek() == Some(&'*') => {
                out.push(c);
                out.push(chars.next().unwrap());
                block_comment = true;
            }
            '?' if !single && !double => match it.next() {
                Some(Some(v)) => out.push_str(&sql_literal(v)?),
                Some(None) => out.push_str("NULL"),
                None => return Err("not enough parameters for the statement".into()),
            },
            _ => out.push(c),
        }
    }
    if it.next().is_some() {
        return Err("too many parameters for the statement".into());
    }
    Ok(out)
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> DbResult<T> + Send + 'static,
) -> DbResult<T> {
    db::runtime()
        .spawn_blocking(f)
        .await
        .map_err(|e| format!("db2 task failed: {e}"))?
}

fn lock(conn: &Arc<Mutex<Arc<Conn>>>) -> DbResult<MutexGuard<'_, Arc<Conn>>> {
    // The guard must outlive the driver calls: the ODBC connection handle is
    // serialised by this mutex, not only the `Arc` around it.
    conn.lock()
        .map_err(|_| "db2 connection lock poisoned".to_string())
}

/// Largest CLOB/BLOB kept in a cell; bigger values end with a marker.
const LOB_LIMIT: usize = 1024 * 1024;
const TRUNCATED: &str = " … (truncated)";

fn is_binary(sql_type: i16) -> bool {
    matches!(
        sql_type,
        SQL_BINARY | SQL_VARBINARY | SQL_LONGVARBINARY | SQL_BLOB
    )
}

fn is_lob_text(sql_type: i16) -> bool {
    matches!(
        sql_type,
        SQL_LONGVARCHAR | SQL_WLONGVARCHAR | SQL_CLOB | SQL_DBCLOB
    )
}

/// A column's value as the grid's JSON: integers and floats as numbers,
/// DECIMAL as its exact text, dates and timestamps as text (timestamps
/// ISO), binary as hex, LOBs cut at [`LOB_LIMIT`].
fn cell_value(stmt: &Statement, col: u16, sql_type: i16) -> DbResult<Value> {
    if is_binary(sql_type) {
        return Ok(match stmt.bytes(col, LOB_LIMIT)? {
            Some((bytes, more)) => {
                let mut v = super::hex(&bytes);
                if more && let Value::String(s) = &mut v {
                    s.push_str(TRUNCATED);
                }
                v
            }
            None => Value::Null,
        });
    }
    let limit = if is_lob_text(sql_type) {
        LOB_LIMIT
    } else {
        usize::MAX
    };
    Ok(match stmt.text_limited(col, limit)? {
        Some((s, more)) => typed_value(&s, sql_type, more),
        None => Value::Null,
    })
}

fn typed_value(text: &str, sql_type: i16, truncated: bool) -> Value {
    if truncated {
        return Value::String(format!("{text}{TRUNCATED}"));
    }
    match sql_type {
        SQL_TINYINT | SQL_SMALLINT | SQL_INTEGER | SQL_BIGINT => text
            .trim()
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(text.to_string())),
        SQL_BIT => match text.trim() {
            "1" | "true" | "TRUE" => Value::Bool(true),
            "0" | "false" | "FALSE" => Value::Bool(false),
            _ => Value::String(text.to_string()),
        },
        SQL_REAL | SQL_FLOAT | SQL_DOUBLE => text
            .trim()
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(text.to_string())),
        SQL_TIMESTAMP | SQL_TYPE_TIMESTAMP => Value::String(iso_timestamp(text)),
        // Exact text: a JSON number would lose precision.
        SQL_DECIMAL | SQL_NUMERIC => Value::String(text.to_string()),
        SQL_DATE | SQL_TYPE_DATE | SQL_TIME | SQL_TYPE_TIME => Value::String(text.to_string()),
        _ => Value::String(text.to_string()),
    }
}

/// `2024-01-02 03:04:05.123` as ISO 8601 (`T` between date and time). The
/// driver writes the timestamp with a space; other shapes stay as they came.
fn iso_timestamp(s: &str) -> String {
    let b = s.as_bytes();
    if b.len() > 10 && b[10] == b' ' && b[..10].iter().all(|c| c.is_ascii_digit() || *c == b'-') {
        format!("{}T{}", &s[..10], &s[11..])
    } else {
        s.to_string()
    }
}

/// Rows of a statement as JSON objects, in column order.
fn query(conn: &Arc<Conn>, sql: &str, limit: usize) -> DbResult<Vec<Value>> {
    let stmt = conn.execute(sql)?;
    let cols = stmt.columns()?;
    let names: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
    let mut rows = Vec::new();
    while rows.len() < limit && stmt.fetch()? {
        let mut vals = Vec::with_capacity(cols.len());
        for (i, c) in cols.iter().enumerate() {
            vals.push(cell_value(&stmt, (i + 1) as u16, c.data_type)?);
        }
        rows.extend(super::objects_from(&names, vec![vals]));
    }
    Ok(rows)
}

fn exec_once(conn: &Arc<Conn>, sql: &str) -> DbResult<u64> {
    let stmt = conn.execute(sql)?;
    Ok(stmt.row_count()?.max(0) as u64)
}

fn current_schema(conn: &Arc<Conn>) -> DbResult<String> {
    let rows = query(conn, "SELECT CURRENT SCHEMA AS S FROM SYSIBM.SYSDUMMY1", 1)?;
    Ok(rows.first().map(|r| text(&r["S"])).unwrap_or_default())
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.trim().to_string(),
        Value::Null => String::new(),
        o => o.to_string(),
    }
}

fn num(v: &Value) -> i64 {
    match v {
        Value::Number(n) => n.as_i64().unwrap_or(0),
        Value::String(s) => s.trim().parse().unwrap_or(0),
        _ => 0,
    }
}

fn where_sql(filter: &Option<WhereClause>) -> DbResult<String> {
    match filter {
        Some(w) if !w.sql.is_empty() => {
            // `WhereClause` carries all values as present (no SQL NULLs).
            let params: Vec<Option<String>> = w.params.iter().cloned().map(Some).collect();
            Ok(format!("WHERE {}", inline_params(&w.sql, &params)?))
        }
        _ => Ok(String::new()),
    }
}

/// Sidebar section for a `SYSCAT.TABLES.TYPE` code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bucket {
    Table,
    View,
    MatView,
}

fn bucket(type_code: &str) -> Option<Bucket> {
    match type_code {
        // Tables, nicknames, aliases, typed tables.
        "T" | "N" | "A" | "U" => Some(Bucket::Table),
        // Views and typed views.
        "V" | "W" => Some(Bucket::View),
        // Materialized query tables.
        "S" => Some(Bucket::MatView),
        _ => None,
    }
}

/// Human-readable name of a `SYSCAT.TABLES.TYPE` code, for script errors.
fn type_label(type_code: &str) -> &'static str {
    match type_code {
        "A" => "alias",
        "H" => "hierarchy table",
        "N" => "nickname",
        "S" => "materialized query table",
        "T" => "table",
        "U" => "typed table",
        "V" => "view",
        "W" => "typed view",
        _ => "object",
    }
}

/// Run statements in one transaction: autocommit off, rollback on the first
/// error, autocommit back on afterwards.
async fn run_batch(conn: Arc<Mutex<Arc<Conn>>>, stmts: Vec<Stmt>) -> DbResult<u64> {
    blocking(move || {
        let conn = lock(&conn)?;
        conn.set_autocommit(false)?;
        let mut affected = 0u64;
        for st in &stmts {
            let started = std::time::Instant::now();
            let sql = match inline_params(&super::trim_sql(&st.sql), &st.params) {
                Ok(s) => s,
                Err(e) => {
                    let _ = conn.end_tran(false);
                    let _ = conn.set_autocommit(true);
                    return Err(e);
                }
            };
            match exec_once(&conn, &sql) {
                Ok(n) => {
                    affected += n;
                    crate::console::record(&st.sql, started, Source::Data, None);
                }
                Err(e) => {
                    crate::console::record(&st.sql, started, Source::Data, Some(&e));
                    let _ = conn.end_tran(false);
                    let _ = conn.set_autocommit(true);
                    return Err(format!("{e}\n  in: {}", st.sql));
                }
            }
        }
        conn.end_tran(true)?;
        conn.set_autocommit(true)?;
        Ok(affected)
    })
    .await
}

impl Db2 {
    fn clone_handle(&self) -> Db2 {
        Db2 {
            conn: self.conn.clone(),
            schema: self.schema.clone(),
        }
    }

    /// Rows of a query, on a blocking thread behind the connection mutex.
    async fn run_rows(&self, sql: String, limit: i64, source: Source) -> DbResult<Vec<Value>> {
        let conn = self.conn.clone();
        let label = sql.clone();
        db::run_logged(label, source, async move {
            blocking(move || {
                let conn = lock(&conn)?;
                query(&conn, &sql, limit.max(0) as usize)
            })
            .await
        })
        .await
    }

    /// `SYSCAT.TABLES.TYPE` of an object (tables, views, nicknames, aliases…).
    async fn object_type(&self, schema: &str, name: &str) -> DbResult<String> {
        let sql = format!(
            "SELECT TYPE AS K FROM SYSCAT.TABLES
              WHERE TABSCHEMA = {} AND TABNAME = {}",
            sql_literal(schema)?,
            sql_literal(name)?
        );
        Ok(self
            .run_rows(sql, 1, Source::Meta)
            .await?
            .first()
            .map(|r| text(&r["K"]))
            .unwrap_or_default())
    }

    /// A statement without rows: affected count.
    async fn exec_sql(&self, sql: String) -> DbResult<u64> {
        let conn = self.conn.clone();
        let label = sql.clone();
        db::run_logged(label, Source::Data, async move {
            blocking(move || {
                let conn = lock(&conn)?;
                exec_once(&conn, &sql)
            })
            .await
        })
        .await
    }
}

impl Driver for Db2 {
    fn engine(&self) -> Engine {
        Engine::Db2
    }

    fn default_schema(&self) -> Option<String> {
        Some(self.schema.clone())
    }

    fn version(&self) -> Fut<String> {
        let this = self.clone_handle();
        Box::pin(async move {
            let rows = this
                .run_rows(
                    "SELECT SERVICE_LEVEL AS V FROM SYSIBMADM.ENV_INST_INFO".into(),
                    1,
                    Source::Meta,
                )
                .await?;
            Ok(rows
                .first()
                .map(|r| text(&r["V"]))
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "Db2".into()))
        })
    }

    fn databases(&self) -> Fut<Vec<String>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let rows = this
                .run_rows(
                    "SELECT CURRENT SERVER AS N FROM SYSIBM.SYSDUMMY1".into(),
                    1,
                    Source::Meta,
                )
                .await?;
            Ok(rows.iter().map(|r| text(&r["N"])).collect())
        })
    }

    fn schemas(&self) -> Fut<Vec<String>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let rows = this
                .run_rows(
                    "SELECT SCHEMANAME AS N FROM SYSCAT.SCHEMATA
                      WHERE SCHEMANAME NOT LIKE 'SYS%'
                        AND SCHEMANAME NOT IN ('NULLID', 'SQLJ')
                      ORDER BY SCHEMANAME"
                        .into(),
                    100_000,
                    Source::Meta,
                )
                .await?;
            Ok(rows.iter().map(|r| text(&r["N"])).collect())
        })
    }

    fn objects(&self, schema: String) -> Fut<ObjectTree> {
        let this = self.clone_handle();
        Box::pin(async move {
            let sql = format!(
                "SELECT TABNAME AS N, TYPE AS K FROM SYSCAT.TABLES
                  WHERE TABSCHEMA = {}
                    AND TYPE IN ('T', 'V', 'N', 'A', 'S', 'U', 'W')
                  ORDER BY TABNAME",
                sql_literal(&schema)?
            );
            let rows = this.run_rows(sql, 100_000, Source::Meta).await?;
            let mut tree = ObjectTree::default();
            for r in &rows {
                let name = text(&r["N"]);
                match bucket(&text(&r["K"])) {
                    Some(Bucket::Table) => tree.tables.push(name),
                    Some(Bucket::View) => tree.views.push(name),
                    Some(Bucket::MatView) => tree.matviews.push(name),
                    None => {}
                }
            }
            Ok(tree)
        })
    }

    fn columns(&self, schema: String, table: String) -> Fut<Vec<GridColumnMeta>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let sql = format!(
                "SELECT C.COLNAME AS NAME, C.TYPENAME AS DT, C.LENGTH AS LEN,
                        C.SCALE AS SCALE, C.NULLS AS NULLS,
                        SUBSTR(C.\"DEFAULT\", 1, 255) AS DFLT, C.IDENTITY AS IDENT,
                        C.KEYSEQ AS KEYSEQ, C.REMARKS AS CMT
                   FROM SYSCAT.COLUMNS C
                  WHERE C.TABSCHEMA = {} AND C.TABNAME = {}
                  ORDER BY C.COLNO",
                sql_literal(&schema)?,
                sql_literal(&table)?
            );
            let rows = this.run_rows(sql, 10_000, Source::Meta).await?;
            Ok(rows
                .iter()
                .map(|r| {
                    let dt = text(&r["DT"]);
                    let len = num(&r["LEN"]);
                    let scale = num(&r["SCALE"]);
                    let sql_type = match dt.as_str() {
                        "CHARACTER" | "VARCHAR" | "GRAPHIC" | "VARGRAPHIC" | "BINARY"
                        | "VARBINARY"
                            if len > 0 =>
                        {
                            format!("{dt}({len})")
                        }
                        "DECIMAL" | "NUMERIC" if len > 0 => format!("{dt}({len},{scale})"),
                        _ => dt.clone(),
                    };
                    GridColumnMeta {
                        name: text(&r["NAME"]),
                        pg_type: super::short_type(&sql_type),
                        sql_type,
                        nullable: text(&r["NULLS"]) == "Y",
                        default: Some(text(&r["DFLT"])).filter(|d| !d.is_empty()),
                        comment: Some(text(&r["CMT"])).filter(|c| !c.is_empty()),
                        is_pk: num(&r["KEYSEQ"]) > 0,
                        foreign_key: None,
                        enum_values: Vec::new(),
                    }
                })
                .collect())
        })
    }

    fn count(&self, schema: String, table: String, filter: Option<WhereClause>) -> Fut<i64> {
        let this = self.clone_handle();
        Box::pin(async move {
            let sql = format!(
                "SELECT COUNT(*) AS N FROM {} {}",
                D.qualified(&schema, &table, true),
                where_sql(&filter)?
            );
            let rows = this.run_rows(sql, 1, Source::Meta).await?;
            Ok(rows.first().map(|r| num(&r["N"])).unwrap_or(0))
        })
    }

    fn window(&self, req: WindowReq) -> Fut<Vec<Value>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let limit = req.limit.max(0);
            // Db2 has no implicit row id: the grid edits by primary key, so
            // `with_key` adds nothing here.
            let sql = format!(
                "SELECT t.* FROM {} t {} {}",
                D.qualified(&req.schema, &req.table, true),
                where_sql(&req.filter)?,
                D.page(
                    req.order_by.as_deref().unwrap_or(""),
                    &limit.min(i64::from(i32::MAX)).to_string(),
                    &req.offset.to_string()
                )
            );
            this.run_rows(sql, limit, Source::Data).await
        })
    }

    fn query_rows(&self, sql: String, limit: i64) -> Fut<Vec<Value>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let sql = super::trim_sql(&sql);
            // Same router the workspace uses (comments skipped, `VALUES` too).
            if matches!(db::classify_statement(&sql), db::StmtKind::Query) {
                return this.run_rows(sql, limit, Source::Data).await;
            }
            let n = this.exec_sql(sql).await?;
            Ok(vec![serde_json::json!({ "rows affected": n })])
        })
    }

    fn query_columns(&self, sql: String) -> Fut<Vec<String>> {
        let conn = self.conn.clone();
        Box::pin(async move {
            let sql = super::trim_sql(&sql);
            blocking(move || {
                let conn = lock(&conn)?;
                // Execute without fetching: `SQLDescribeCol` gives the
                // columns of an empty result too.
                let stmt = conn.execute(&sql)?;
                Ok(stmt.columns()?.into_iter().map(|c| c.name).collect())
            })
            .await
        })
    }

    fn exec(&self, sql: String) -> Fut<u64> {
        let conn = self.conn.clone();
        Box::pin(async move {
            let stmts: Vec<Stmt> = db::split_statements(&sql)
                .into_iter()
                .map(Stmt::plain)
                .collect();
            run_batch(conn, stmts).await
        })
    }

    fn batch(&self, stmts: Vec<Stmt>) -> Fut<u64> {
        let conn = self.conn.clone();
        Box::pin(async move { run_batch(conn, stmts).await })
    }

    fn script(&self, kind: ObjKind, schema: String, name: String, which: Script) -> Fut<String> {
        let this = self.clone_handle();
        let target = D.qualified(&schema, &name, true);
        match kind {
            ObjKind::Table => {
                let cols = this.columns(schema.clone(), name.clone());
                Box::pin(async move {
                    // Nicknames and aliases live in SYSCAT.TABLES too, but
                    // they take no CREATE/DROP/TRUNCATE TABLE.
                    if matches!(which, Script::Create | Script::Drop | Script::Truncate) {
                        let code = this.object_type(&schema, &name).await?;
                        if matches!(code.as_str(), "N" | "A") {
                            return Err(format!(
                                "Db2: {} has no {} TABLE script",
                                type_label(&code),
                                which.label()
                            ));
                        }
                    }
                    let cols = cols.await?;
                    Ok(match which {
                        Script::Create => super::create_table_from(D, &target, &cols),
                        w => super::dml_script(D, w, &target, &cols),
                    })
                })
            }
            ObjKind::View => Box::pin(async move {
                match which {
                    Script::Create => {
                        let sql = format!(
                            "SELECT TEXT AS T FROM SYSCAT.VIEWS
                              WHERE VIEWSCHEMA = {} AND VIEWNAME = {}",
                            sql_literal(&schema)?,
                            sql_literal(&name)?
                        );
                        Ok(this
                            .run_rows(sql, 1, Source::Meta)
                            .await?
                            .first()
                            .map(|r| text(&r["T"]))
                            .unwrap_or_default())
                    }
                    Script::Drop => Ok(format!("DROP VIEW {target};")),
                    _ => Err("Db2: views have only CREATE and DROP scripts".into()),
                }
            }),
            _ => Box::pin(async move { Err("Db2: only table and view scripts".into()) }),
        }
    }

    fn indexes(&self, schema: String, table: String) -> Fut<Vec<IndexDef>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let sql = format!(
                "SELECT I.INDNAME AS NAME, I.UNIQUERULE AS U, I.INDEXTYPE AS ALGO,
                        (SELECT LISTAGG(C.COLNAME, ', ') WITHIN GROUP (ORDER BY C.COLSEQ)
                           FROM SYSCAT.INDEXCOLUSE C
                          WHERE C.INDSCHEMA = I.INDSCHEMA AND C.INDNAME = I.INDNAME) AS COLS
                   FROM SYSCAT.INDEXES I
                  WHERE I.TABSCHEMA = {} AND I.TABNAME = {}
                  ORDER BY I.INDNAME",
                sql_literal(&schema)?,
                sql_literal(&table)?
            );
            Ok(this
                .run_rows(sql, 1000, Source::Meta)
                .await
                .unwrap_or_default()
                .iter()
                .map(|r| {
                    let rule = text(&r["U"]);
                    IndexDef {
                        name: text(&r["NAME"]),
                        algorithm: text(&r["ALGO"]).to_lowercase(),
                        unique: matches!(rule.as_str(), "U" | "P"),
                        primary: rule == "P",
                        columns: text(&r["COLS"]),
                        include: String::new(),
                        condition: None,
                        comment: None,
                        constraint: None,
                    }
                })
                .collect())
        })
    }

    fn triggers(&self, schema: String, table: String) -> Fut<Vec<Value>> {
        let this = self.clone_handle();
        Box::pin(async move {
            let sql = format!(
                "SELECT TRIGNAME AS NAME, TRIGTIME || ' ' || TRIGEVENT AS TIMING,
                        STATUS AS STATUS
                   FROM SYSCAT.TRIGGERS
                  WHERE TABSCHEMA = {} AND TABNAME = {}
                  ORDER BY TRIGNAME",
                sql_literal(&schema)?,
                sql_literal(&table)?
            );
            this.run_rows(sql, 1000, Source::Meta).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_literal_doubles_quotes_and_refuses_nul() {
        assert_eq!(sql_literal("plain").unwrap(), "'plain'");
        assert_eq!(sql_literal("o'brien").unwrap(), "'o''brien'");
        // `'; DROP TABLE x --` stays one literal.
        assert_eq!(sql_literal("'; DROP").unwrap(), "'''; DROP'");
        assert!(sql_literal("a\0b").is_err());
    }

    #[test]
    fn connection_string_braces_special_values() {
        let dsn = connection_string("127.0.0.1", 50000, "SAMPLE", "db2inst1", "pw");
        assert_eq!(
            dsn,
            format!(
                "HOSTNAME=127.0.0.1;PORT=50000;DATABASE=SAMPLE;UID=db2inst1;PWD={};PROTOCOL=TCPIP;",
                "pw"
            )
        );
        // `;`, `{` and `}` force braces; `}` is doubled inside them.
        assert_eq!(
            connection_string("h", 1, "d;b", "u", "p}w"),
            "HOSTNAME=h;PORT=1;DATABASE={d;b};UID=u;PWD={p}}w};PROTOCOL=TCPIP;"
        );
    }

    #[test]
    fn typed_values_keep_decimal_text_and_iso_timestamps() {
        assert_eq!(typed_value("42", SQL_INTEGER, false), Value::from(42));
        assert_eq!(typed_value(" 7 ", SQL_BIGINT, false), Value::from(7));
        assert_eq!(
            typed_value("not an int", SQL_INTEGER, false),
            Value::String("not an int".into())
        );
        assert_eq!(
            typed_value("123.4500", SQL_DECIMAL, false),
            Value::String("123.4500".into())
        );
        assert_eq!(typed_value("1.5", SQL_DOUBLE, false), Value::from(1.5));
        // Not representable as a JSON number: keeps the driver text.
        assert_eq!(
            typed_value("NaN", SQL_DOUBLE, false),
            Value::String("NaN".into())
        );
        assert_eq!(
            typed_value("2024-01-02 03:04:05.123456", SQL_TIMESTAMP, false),
            Value::String("2024-01-02T03:04:05.123456".into())
        );
        assert_eq!(
            typed_value("2024-01-02", SQL_DATE, false),
            Value::String("2024-01-02".into())
        );
        assert_eq!(typed_value("1", SQL_BIT, false), Value::Bool(true));
        assert_eq!(
            typed_value("123.45", SQL_DECIMAL, true),
            Value::String("123.45 … (truncated)".into())
        );
    }

    #[test]
    fn identifiers_and_pages_use_db2_syntax() {
        assert_eq!(D.qualified("APP", "t\"x", true), "\"APP\".\"t\"\"x\"");
        assert_eq!(
            D.page("", "10", "20"),
            "ORDER BY 1 OFFSET 20 ROWS FETCH NEXT 10 ROWS ONLY"
        );
        assert_eq!(
            D.page("ORDER BY \"ID\"", "10", "0"),
            "ORDER BY \"ID\" OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY"
        );
    }

    #[test]
    fn type_codes_map_to_sidebar_buckets() {
        for code in ["T", "N", "A", "U"] {
            assert_eq!(bucket(code), Some(Bucket::Table), "{code}");
        }
        for code in ["V", "W"] {
            assert_eq!(bucket(code), Some(Bucket::View), "{code}");
        }
        assert_eq!(bucket("S"), Some(Bucket::MatView));
        assert_eq!(bucket("H"), None);
        assert_eq!(bucket("X"), None);
    }

    #[test]
    fn where_sql_escapes_params() {
        let w = WhereClause {
            sql: "\"A\" = ?".into(),
            params: vec!["o'brien".into()],
            terms: Vec::new(),
        };
        assert_eq!(where_sql(&Some(w)).unwrap(), "WHERE \"A\" = 'o''brien'");
        assert_eq!(where_sql(&None).unwrap(), "");
    }

    #[test]
    fn inline_params_keeps_question_marks_outside_code() {
        assert_eq!(
            inline_params("a = ? AND b = 'x?y'", &[Some("v".into())]).unwrap(),
            "a = 'v' AND b = 'x?y'"
        );
        assert_eq!(
            inline_params("a IS ? AND b = \"q?\"", &[None]).unwrap(),
            "a IS NULL AND b = \"q?\""
        );
        // Comments are not parameter positions (`?` is common in them).
        assert_eq!(
            inline_params("-- why?\nSET a = ?", &[Some("x".into())]).unwrap(),
            "-- why?\nSET a = 'x'"
        );
        assert_eq!(
            inline_params("/* a? */ SET a = 1", &[]).unwrap(),
            "/* a? */ SET a = 1"
        );
        assert!(inline_params("a = ?", &[]).is_err());
        assert!(inline_params("a = 1", &[Some("x".into())]).is_err());
    }

    /// Live check of a real Db2 through a local forward:
    /// `TUSK_TEST_DB2_URL=db2://user:pass@127.0.0.1:<port>/<database>`
    /// (plus the driver path: Settings or `DB2_CLI_DRIVER_INSTALL_PATH`).
    /// Skipped when the URL is unset:
    /// no host or credential is ever hardcoded here.
    #[test]
    fn connects_and_lists_schemas_through_the_environment_url() {
        let Ok(url) = std::env::var("TUSK_TEST_DB2_URL") else {
            return;
        };
        let u = crate::engine::parse_url(&url).expect("a db2:// connection URL");
        assert_eq!(u.engine, Engine::Db2);
        let conn = SavedConnection {
            engine: Engine::Db2,
            name: "db2-test".into(),
            host: u.host.unwrap_or_default(),
            port: u.port.unwrap_or(50000),
            database: u.database.unwrap_or_default(),
            user: u.user.unwrap_or_default(),
            ssl: crate::db::SslMode::Disable,
            folder: None,
            tag: None,
            last_used: None,
            ssh: None,
            status_color: None,
            path: None,
            options: Default::default(),
        };
        let rt = crate::db::runtime();
        let db = rt
            .block_on(connect(
                &conn,
                conn.host.clone(),
                conn.port,
                u.password.unwrap_or_default(),
            ))
            .expect("connect to the test Db2");
        let driver = db.driver();
        let schemas = rt.block_on(driver.schemas()).expect("list schemas");
        assert!(!schemas.is_empty());
        let rows = rt
            .block_on(driver.query_rows("SELECT 1 AS N FROM SYSIBM.SYSDUMMY1".into(), 1))
            .expect("run a query");
        assert_eq!(rows.len(), 1);
    }
}
