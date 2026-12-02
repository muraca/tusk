//! Minimal ODBC FFI over the IBM Data Server Driver (clidriver), loaded at
//! connect time with `libloading`. `odbc-api` and `odbc-sys` are not used:
//! on macOS arm64 the driver's `SQLLEN` is 32-bit and nothing may link
//! `libdb2.dylib` at build time (upstream builds have no clidriver).
//!
//! Handles are allocated and freed in `Drop`; the SQL built on top of this
//! layer lives in `db2.rs`. A `Cli` keeps the library loaded while any
//! handle of it exists (`Env` → `Conn` → `Statement` chains of `Arc`s).

use std::ffi::{CString, c_void};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use libloading::Library;

/// The driver's `SQLLEN` (lengths and indicators) is 32-bit on macOS arm64.
pub type SqlLen = i32;
pub type SqlReturn = i16;
type SqlSmallInt = i16;
type SqlUSmallInt = u16;
type SqlInteger = i32;
type Handle = *mut c_void;

const SUCCESS: SqlReturn = 0;
const SUCCESS_WITH_INFO: SqlReturn = 1;
const NO_DATA: SqlReturn = 100;

pub const HANDLE_ENV: SqlSmallInt = 1;
pub const HANDLE_DBC: SqlSmallInt = 2;
pub const HANDLE_STMT: SqlSmallInt = 3;

const ATTR_ODBC_VERSION: SqlInteger = 200;
const OV_ODBC3: usize = 3;
const ATTR_AUTOCOMMIT: SqlInteger = 102;
const AUTOCOMMIT_ON: usize = 1;
const AUTOCOMMIT_OFF: usize = 0;
const DRIVER_NOPROMPT: SqlUSmallInt = 0;
/// `SQL_NTS`: the statement / connection string is NUL-terminated.
const NTS_TEXT: SqlInteger = -3;
const NTS_CONN: SqlSmallInt = -3;
/// Indicator value for a NULL column.
pub const NULL_DATA: SqlLen = -1;
/// `SQL_C_CHAR`: fetch values as text.
pub const C_CHAR: SqlSmallInt = 1;
/// `SQL_C_BINARY`: fetch values as raw bytes.
pub const C_BINARY: SqlSmallInt = -2;
pub const COMMIT: SqlSmallInt = 0;
pub const ROLLBACK: SqlSmallInt = 1;
const SQL_CLOSE: SqlUSmallInt = 0;

// `SQLDescribeCol` type codes, for the value mapping in `db2.rs`.
pub const SQL_NUMERIC: SqlSmallInt = 2;
pub const SQL_DECIMAL: SqlSmallInt = 3;
pub const SQL_INTEGER: SqlSmallInt = 4;
pub const SQL_SMALLINT: SqlSmallInt = 5;
pub const SQL_FLOAT: SqlSmallInt = 6;
pub const SQL_REAL: SqlSmallInt = 7;
pub const SQL_DOUBLE: SqlSmallInt = 8;
pub const SQL_DATE: SqlSmallInt = 9;
pub const SQL_TIME: SqlSmallInt = 10;
pub const SQL_TIMESTAMP: SqlSmallInt = 11;
pub const SQL_LONGVARCHAR: SqlSmallInt = -1;
pub const SQL_BINARY: SqlSmallInt = -2;
pub const SQL_VARBINARY: SqlSmallInt = -3;
pub const SQL_LONGVARBINARY: SqlSmallInt = -4;
pub const SQL_BIGINT: SqlSmallInt = -5;
pub const SQL_TINYINT: SqlSmallInt = -6;
pub const SQL_BIT: SqlSmallInt = -7;
pub const SQL_WLONGVARCHAR: SqlSmallInt = -10;
pub const SQL_TYPE_DATE: SqlSmallInt = 91;
pub const SQL_TYPE_TIME: SqlSmallInt = 92;
pub const SQL_TYPE_TIMESTAMP: SqlSmallInt = 93;
pub const SQL_BLOB: SqlSmallInt = 113;
pub const SQL_CLOB: SqlSmallInt = 116;
pub const SQL_DBCLOB: SqlSmallInt = 117;

type FnAllocHandle = unsafe extern "C" fn(SqlSmallInt, Handle, *mut Handle) -> SqlReturn;
type FnSetEnvAttr = unsafe extern "C" fn(Handle, SqlInteger, *mut c_void, SqlInteger) -> SqlReturn;
type FnSetConnectAttr =
    unsafe extern "C" fn(Handle, SqlInteger, *mut c_void, SqlInteger) -> SqlReturn;
#[allow(clippy::type_complexity)]
type FnDriverConnect = unsafe extern "C" fn(
    Handle,
    *mut c_void,
    *const u8,
    SqlSmallInt,
    *mut u8,
    SqlSmallInt,
    *mut SqlSmallInt,
    SqlUSmallInt,
) -> SqlReturn;
type FnDisconnect = unsafe extern "C" fn(Handle) -> SqlReturn;
type FnExecDirect = unsafe extern "C" fn(Handle, *const u8, SqlInteger) -> SqlReturn;
type FnNumResultCols = unsafe extern "C" fn(Handle, *mut SqlSmallInt) -> SqlReturn;
#[allow(clippy::type_complexity)]
type FnDescribeCol = unsafe extern "C" fn(
    Handle,
    SqlUSmallInt,
    *mut u8,
    SqlSmallInt,
    *mut SqlSmallInt,
    *mut SqlSmallInt,
    *mut u32,
    *mut SqlSmallInt,
    *mut SqlSmallInt,
) -> SqlReturn;
type FnFetch = unsafe extern "C" fn(Handle) -> SqlReturn;
type FnGetData = unsafe extern "C" fn(
    Handle,
    SqlUSmallInt,
    SqlSmallInt,
    *mut c_void,
    SqlLen,
    *mut SqlLen,
) -> SqlReturn;
type FnRowCount = unsafe extern "C" fn(Handle, *mut SqlLen) -> SqlReturn;
type FnMoreResults = unsafe extern "C" fn(Handle) -> SqlReturn;
type FnEndTran = unsafe extern "C" fn(SqlSmallInt, Handle, SqlSmallInt) -> SqlReturn;
#[allow(clippy::type_complexity)]
type FnGetDiagRec = unsafe extern "C" fn(
    SqlSmallInt,
    Handle,
    SqlSmallInt,
    *mut u8,
    *mut SqlInteger,
    *mut u8,
    SqlSmallInt,
    *mut SqlSmallInt,
) -> SqlReturn;
type FnFreeStmt = unsafe extern "C" fn(Handle, SqlUSmallInt) -> SqlReturn;
type FnFreeHandle = unsafe extern "C" fn(SqlSmallInt, Handle) -> SqlReturn;

/// The clidriver install folder: the settings value if it is not blank, else
/// the environment value if it is not blank, else an error.
pub fn resolve_library_root(setting: &str, env: Option<&str>) -> Result<PathBuf, String> {
    let non_blank = |s: &str| {
        let t = s.trim();
        (!t.is_empty()).then(|| PathBuf::from(t))
    };
    non_blank(setting)
        .or_else(|| env.and_then(non_blank))
        .ok_or_else(|| {
            "Db2 driver path is not set: set Settings > ODBC Drivers > Db2 driver path \
             (or the DB2_CLI_DRIVER_INSTALL_PATH environment variable) to the IBM Data \
             Server Driver (clidriver) install path"
                .to_string()
        })
}

/// `$root/lib/libdb2.dylib`, which must exist.
fn library_file(root: &Path) -> Result<PathBuf, String> {
    let path = root.join("lib").join("libdb2.dylib");
    if !path.is_file() {
        return Err(format!(
            "{} not found: the Db2 driver path must be the IBM Data Server Driver \
             (clidriver) install path",
            path.display()
        ));
    }
    Ok(path)
}

/// `<Db2 driver path>/lib/libdb2.dylib`, the path from the settings or,
/// when that is blank, `DB2_CLI_DRIVER_INSTALL_PATH`.
pub fn library_path() -> Result<PathBuf, String> {
    if !(cfg!(target_os = "macos") && cfg!(target_arch = "aarch64")) {
        return Err("Db2 is supported on macOS arm64 only".into());
    }
    let setting = crate::settings::get().db2_driver_path.clone();
    let env = std::env::var("DB2_CLI_DRIVER_INSTALL_PATH").ok();
    library_file(&resolve_library_root(&setting, env.as_deref())?)
}

/// The loaded driver library and the entry points we use.
pub struct Cli {
    // Keeps the library loaded for the lifetime of every handle below.
    _lib: Library,
    alloc_handle: FnAllocHandle,
    set_env_attr: FnSetEnvAttr,
    set_connect_attr: FnSetConnectAttr,
    driver_connect: FnDriverConnect,
    disconnect: FnDisconnect,
    exec_direct: FnExecDirect,
    num_result_cols: FnNumResultCols,
    describe_col: FnDescribeCol,
    fetch: FnFetch,
    get_data: FnGetData,
    row_count: FnRowCount,
    more_results: FnMoreResults,
    end_tran: FnEndTran,
    get_diag_rec: FnGetDiagRec,
    free_stmt: FnFreeStmt,
    free_handle: FnFreeHandle,
}

// The entry points are plain function pointers and the handles are opaque;
// no handle is used without the connection mutex in `db2.rs`.
unsafe impl Send for Cli {}
unsafe impl Sync for Cli {}

impl Cli {
    pub fn load() -> Result<Arc<Cli>, String> {
        Cli::open(&library_path()?)
    }

    /// Loads the driver library at `path` (a `libdb2.dylib`).
    pub fn open(path: &Path) -> Result<Arc<Cli>, String> {
        // SAFETY: dlopen on a driver the user installed; symbols are copied
        // out as function pointers and the library stays owned by `Cli`.
        unsafe {
            let lib =
                Library::new(path).map_err(|e| format!("can't load {}: {e}", path.display()))?;
            macro_rules! sym {
                ($name:literal, $ty:ty) => {
                    *lib.get::<$ty>($name)
                        .map_err(|e| format!("{}: {e}", stringify!($name)))?
                };
            }
            Ok(Arc::new(Cli {
                alloc_handle: sym!(b"SQLAllocHandle", FnAllocHandle),
                set_env_attr: sym!(b"SQLSetEnvAttr", FnSetEnvAttr),
                set_connect_attr: sym!(b"SQLSetConnectAttr", FnSetConnectAttr),
                driver_connect: sym!(b"SQLDriverConnect", FnDriverConnect),
                disconnect: sym!(b"SQLDisconnect", FnDisconnect),
                exec_direct: sym!(b"SQLExecDirect", FnExecDirect),
                num_result_cols: sym!(b"SQLNumResultCols", FnNumResultCols),
                describe_col: sym!(b"SQLDescribeCol", FnDescribeCol),
                fetch: sym!(b"SQLFetch", FnFetch),
                get_data: sym!(b"SQLGetData", FnGetData),
                row_count: sym!(b"SQLRowCount", FnRowCount),
                more_results: sym!(b"SQLMoreResults", FnMoreResults),
                end_tran: sym!(b"SQLEndTran", FnEndTran),
                get_diag_rec: sym!(b"SQLGetDiagRec", FnGetDiagRec),
                free_stmt: sym!(b"SQLFreeStmt", FnFreeStmt),
                free_handle: sym!(b"SQLFreeHandle", FnFreeHandle),
                _lib: lib,
            }))
        }
    }
}

/// Read an indicator / length slot. The driver writes a 32-bit `SQLLEN`
/// into the low half of the zeroed 8-byte slot (little endian, arm64).
pub fn indicator(slot: i64) -> i32 {
    let b = slot.to_le_bytes();
    i32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

/// Strip `PWD=` / `PASSWORD=` values from driver diagnostics: they can echo
/// the connection string back.
pub fn redact_password(s: &str) -> String {
    let low = s.to_ascii_lowercase();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        let key = ["pwd=", "password="]
            .into_iter()
            .find(|k| low[i..].starts_with(k));
        if let Some(k) = key {
            out.push_str(&s[i..i + k.len()]);
            out.push_str("***");
            i += k.len();
            while i < s.len() && s.as_bytes()[i] != b';' {
                i += 1;
            }
        } else {
            let c = s[i..].chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
        }
    }
    out
}

fn diag(cli: &Cli, ty: SqlSmallInt, handle: Handle) -> String {
    let mut lines = Vec::new();
    for rec in 1..=8 {
        let mut state = [0u8; 6];
        let mut native: SqlInteger = 0;
        let mut msg = [0u8; 1024];
        let mut len: SqlSmallInt = 0;
        // SAFETY: valid handle and buffers; the driver writes at most the
        // buffer lengths passed.
        let r = unsafe {
            (cli.get_diag_rec)(
                ty,
                handle,
                rec,
                state.as_mut_ptr(),
                &mut native,
                msg.as_mut_ptr(),
                msg.len() as SqlSmallInt,
                &mut len,
            )
        };
        if r != SUCCESS && r != SUCCESS_WITH_INFO {
            break;
        }
        let state = String::from_utf8_lossy(&state)
            .trim_end_matches('\0')
            .to_string();
        let n = (len.max(0) as usize).min(msg.len());
        let text = String::from_utf8_lossy(&msg[..n])
            .trim_end_matches('\0')
            .to_string();
        lines.push(format!("[{state}] {text}"));
    }
    if lines.is_empty() {
        "no diagnostic from the driver".into()
    } else {
        redact_password(&lines.join("; "))
    }
}

fn check(
    r: SqlReturn,
    cli: &Cli,
    ty: SqlSmallInt,
    handle: Handle,
    what: &str,
) -> Result<(), String> {
    match r {
        SUCCESS | SUCCESS_WITH_INFO => Ok(()),
        _ => Err(format!("{what}: {}", diag(cli, ty, handle))),
    }
}

/// An ODBC environment (freed after every connection of it).
pub struct Env {
    cli: Arc<Cli>,
    handle: Handle,
}

// Handles have no thread affinity; the driver serialises calls behind the
// mutex every caller in `db2.rs` takes (`Sync` lets the `Arc`s cross).
unsafe impl Send for Env {}
unsafe impl Sync for Env {}

impl Env {
    pub fn new(cli: &Arc<Cli>) -> Result<Arc<Env>, String> {
        let mut handle: Handle = std::ptr::null_mut();
        // SAFETY: null input handle for an environment allocation is the
        // documented call; `handle` receives the new one.
        let r = unsafe { (cli.alloc_handle)(HANDLE_ENV, std::ptr::null_mut(), &mut handle) };
        check(
            r,
            cli,
            HANDLE_ENV,
            std::ptr::null_mut(),
            "allocate the ODBC environment",
        )?;
        let env = Arc::new(Env {
            cli: cli.clone(),
            handle,
        });
        // SAFETY: `handle` is a live environment handle; the attribute value
        // is an integer cast to the documented SQLPOINTER argument.
        let r =
            unsafe { (cli.set_env_attr)(handle, ATTR_ODBC_VERSION, OV_ODBC3 as *mut c_void, 0) };
        check(r, cli, HANDLE_ENV, handle, "set the ODBC 3 environment")?;
        Ok(env)
    }

    /// Allocate (but do not open) a connection handle of this environment.
    pub fn connection(self: &Arc<Self>) -> Result<Arc<Conn>, String> {
        Conn::allocate(self)
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        // SAFETY: the handle was allocated by `Env::new` and is freed once.
        unsafe {
            (self.cli.free_handle)(HANDLE_ENV, self.handle);
        }
    }
}

/// An ODBC connection handle.
pub struct Conn {
    env: Arc<Env>,
    handle: Handle,
}

// See `Env`: serialised by the connection mutex in `db2.rs`.
unsafe impl Send for Conn {}
unsafe impl Sync for Conn {}

impl Conn {
    pub fn allocate(env: &Arc<Env>) -> Result<Arc<Conn>, String> {
        let mut handle: Handle = std::ptr::null_mut();
        // SAFETY: the environment handle is live; `handle` receives the new
        // connection handle.
        let r = unsafe { (env.cli.alloc_handle)(HANDLE_DBC, env.handle, &mut handle) };
        check(r, &env.cli, HANDLE_ENV, env.handle, "allocate a connection")?;
        Ok(Arc::new(Conn {
            env: env.clone(),
            handle,
        }))
    }

    /// Open this (allocated) connection with an already built connection
    /// string.
    pub fn open(&self, dsn: &str) -> Result<(), String> {
        let cli = &self.env.cli;
        // `SQL_NTS` needs a NUL-terminated copy: `&str` is not.
        let dsn = CString::new(dsn).map_err(|_| "NUL byte in the connection string")?;
        let mut out = [0u8; 1024];
        let mut out_len: SqlSmallInt = 0;
        // SAFETY: live connection handle, NUL-terminated input, output
        // buffer sized by its length; the driver writes a NUL-terminated
        // string and its length when it wants to.
        let r = unsafe {
            (cli.driver_connect)(
                self.handle,
                std::ptr::null_mut(),
                dsn.as_ptr() as *const u8,
                NTS_CONN,
                out.as_mut_ptr(),
                out.len() as SqlSmallInt,
                &mut out_len,
                DRIVER_NOPROMPT,
            )
        };
        check(r, cli, HANDLE_DBC, self.handle, "open the Db2 connection")
    }

    pub fn set_autocommit(&self, on: bool) -> Result<(), String> {
        let v = if on { AUTOCOMMIT_ON } else { AUTOCOMMIT_OFF };
        // SAFETY: live connection handle; integer attribute value per ODBC.
        let r = unsafe {
            (self.env.cli.set_connect_attr)(self.handle, ATTR_AUTOCOMMIT, v as *mut c_void, 0)
        };
        check(r, &self.env.cli, HANDLE_DBC, self.handle, "set autocommit")
    }

    pub fn end_tran(&self, commit: bool) -> Result<(), String> {
        let mode = if commit { COMMIT } else { ROLLBACK };
        // SAFETY: live connection handle; SQLEndTran takes the handle type
        // and the completion mode.
        let r = unsafe { (self.env.cli.end_tran)(HANDLE_DBC, self.handle, mode) };
        check(
            r,
            &self.env.cli,
            HANDLE_DBC,
            self.handle,
            "end the transaction",
        )
    }

    /// Allocate a statement and run `sql` (no parameters bound).
    pub fn execute(self: &Arc<Self>, sql: &str) -> Result<Statement, String> {
        let stmt = Statement::new(self)?;
        let cli = &self.env.cli;
        // `SQL_NTS` needs a NUL-terminated copy: `&str` is not.
        let sql = CString::new(sql).map_err(|_| "NUL byte in the statement")?;
        // SAFETY: live statement handle, NUL-terminated statement text.
        let r = unsafe { (cli.exec_direct)(stmt.handle, sql.as_ptr() as *const u8, NTS_TEXT) };
        check(r, cli, HANDLE_STMT, stmt.handle, "execute the statement")?;
        Ok(stmt)
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        // SAFETY: both calls take the live handle; a handle never opened is
        // still freeable (the disconnect error is ignored).
        unsafe {
            (self.env.cli.disconnect)(self.handle);
            (self.env.cli.free_handle)(HANDLE_DBC, self.handle);
        }
    }
}

/// One result column.
#[allow(dead_code)] // The value mapping of the query task reads the type fields.
pub struct Column {
    pub name: String,
    pub data_type: SqlSmallInt,
    pub size: u32,
    pub decimal_digits: SqlSmallInt,
    pub nullable: SqlSmallInt,
}

/// A statement handle; frees itself after the connection.
pub struct Statement {
    conn: Arc<Conn>,
    handle: Handle,
}

// See `Env`: used behind the connection mutex in `db2.rs`.
unsafe impl Send for Statement {}
unsafe impl Sync for Statement {}

impl Statement {
    fn new(conn: &Arc<Conn>) -> Result<Statement, String> {
        let mut handle: Handle = std::ptr::null_mut();
        // SAFETY: the connection handle is live; `handle` receives the new
        // statement handle.
        let r = unsafe { (conn.env.cli.alloc_handle)(HANDLE_STMT, conn.handle, &mut handle) };
        check(
            r,
            &conn.env.cli,
            HANDLE_DBC,
            conn.handle,
            "allocate a statement",
        )?;
        Ok(Statement {
            conn: conn.clone(),
            handle,
        })
    }

    fn cli(&self) -> &Cli {
        &self.conn.env.cli
    }

    pub fn column_count(&self) -> Result<u16, String> {
        let mut n: SqlSmallInt = 0;
        // SAFETY: live statement handle; the driver writes the count.
        let r = unsafe { (self.cli().num_result_cols)(self.handle, &mut n) };
        check(
            r,
            self.cli(),
            HANDLE_STMT,
            self.handle,
            "count the result columns",
        )?;
        Ok(n.max(0) as u16)
    }

    pub fn columns(&self) -> Result<Vec<Column>, String> {
        let n = self.column_count()?;
        let mut out = Vec::with_capacity(n as usize);
        for i in 1..=n {
            let mut name = [0u8; 1024];
            let mut name_len: SqlSmallInt = 0;
            let mut data_type: SqlSmallInt = 0;
            let mut size: u32 = 0;
            let mut decimal_digits: SqlSmallInt = 0;
            let mut nullable: SqlSmallInt = 0;
            // SAFETY: live statement handle; every out-pointer is valid and
            // the name buffer length matches.
            let r = unsafe {
                (self.cli().describe_col)(
                    self.handle,
                    i,
                    name.as_mut_ptr(),
                    name.len() as SqlSmallInt,
                    &mut name_len,
                    &mut data_type,
                    &mut size,
                    &mut decimal_digits,
                    &mut nullable,
                )
            };
            check(r, self.cli(), HANDLE_STMT, self.handle, "describe a column")?;
            let len = (name_len.max(0) as usize).min(name.len());
            out.push(Column {
                name: String::from_utf8_lossy(&name[..len]).into_owned(),
                data_type,
                size,
                decimal_digits,
                nullable,
            });
        }
        Ok(out)
    }

    /// Fetch the next row: `false` at `SQL_NO_DATA`.
    pub fn fetch(&self) -> Result<bool, String> {
        // SAFETY: live statement handle.
        let r = unsafe { (self.cli().fetch)(self.handle) };
        match r {
            SUCCESS | SUCCESS_WITH_INFO => Ok(true),
            NO_DATA => Ok(false),
            _ => Err(format!(
                "fetch a row: {}",
                diag(self.cli(), HANDLE_STMT, self.handle)
            )),
        }
    }

    /// Read column `col` (1-based) with `SQLGetData`, looping while the
    /// driver reports truncation, and stop once `max` bytes are collected
    /// (the second item of the result says whether more was left).
    /// `None` for SQL NULL.
    fn read_data(
        &self,
        col: u16,
        c_type: SqlSmallInt,
        max: usize,
    ) -> Result<Option<(Vec<u8>, bool)>, String> {
        let mut out: Vec<u8> = Vec::new();
        loop {
            let mut buf = [0u8; 16 * 1024];
            // Zeroed 8-byte slot: only the low 32 bits get the SQLLEN.
            let mut slot: i64 = 0;
            // SAFETY: live statement handle; buffer/slot are valid for the
            // lengths passed and the driver writes at most them.
            let r = unsafe {
                (self.cli().get_data)(
                    self.handle,
                    col,
                    c_type,
                    buf.as_mut_ptr() as *mut c_void,
                    buf.len() as SqlLen,
                    &mut slot as *mut i64 as *mut SqlLen,
                )
            };
            match r {
                SUCCESS | SUCCESS_WITH_INFO => {}
                NO_DATA => return Ok(None),
                _ => {
                    return Err(format!(
                        "read a value: {}",
                        diag(self.cli(), HANDLE_STMT, self.handle)
                    ));
                }
            }
            let len = indicator(slot);
            if len == NULL_DATA {
                return Ok(None);
            }
            let n = match c_type {
                // Character data is always NUL-terminated, truncated or not;
                // on truncation the buffer is full except for that NUL.
                C_CHAR => buf.iter().position(|&b| b == 0).unwrap_or(buf.len()),
                // Binary: a truncated buffer is full, otherwise the indicator
                // is the number of bytes written.
                _ if r == SUCCESS_WITH_INFO => buf.len(),
                _ => (len.max(0) as usize).min(buf.len()),
            };
            out.extend_from_slice(&buf[..n]);
            if r == SUCCESS || n == 0 {
                return Ok(Some((out, false)));
            }
            if out.len() >= max {
                return Ok(Some((out, true)));
            }
        }
    }

    /// Text of column `col`, keeping at most `max` bytes on a UTF-8
    /// boundary; the flag says the value was cut.
    pub fn text_limited(&self, col: u16, max: usize) -> Result<Option<(String, bool)>, String> {
        let Some((bytes, more)) = self.read_data(col, C_CHAR, max)? else {
            return Ok(None);
        };
        let mut s = String::from_utf8_lossy(&bytes).into_owned();
        let mut truncated = more;
        if s.len() > max {
            let mut cut = max;
            while !s.is_char_boundary(cut) {
                cut -= 1;
            }
            s.truncate(cut);
            truncated = true;
        }
        Ok(Some((s, truncated)))
    }

    /// Raw bytes of column `col`, at most `max` (the flag says the value was
    /// cut); `None` for SQL NULL.
    pub fn bytes(&self, col: u16, max: usize) -> Result<Option<(Vec<u8>, bool)>, String> {
        self.read_data(col, C_BINARY, max)
    }

    /// Rows affected by the last statement.
    pub fn row_count(&self) -> Result<i64, String> {
        let mut slot: i64 = 0;
        // SAFETY: live statement handle; the slot is the documented output.
        let r =
            unsafe { (self.cli().row_count)(self.handle, &mut slot as *mut i64 as *mut SqlLen) };
        check(
            r,
            self.cli(),
            HANDLE_STMT,
            self.handle,
            "read the affected row count",
        )?;
        Ok(i64::from(indicator(slot)))
    }

    /// Advance to the next result set of the statement.
    #[allow(dead_code)] // Used by the query task (multi-statement scripts).
    pub fn more_results(&self) -> Result<bool, String> {
        // SAFETY: live statement handle.
        let r = unsafe { (self.cli().more_results)(self.handle) };
        match r {
            SUCCESS | SUCCESS_WITH_INFO => Ok(true),
            NO_DATA => Ok(false),
            _ => Err(format!(
                "next result set: {}",
                diag(self.cli(), HANDLE_STMT, self.handle)
            )),
        }
    }
}

impl Drop for Statement {
    fn drop(&mut self) {
        // SAFETY: the statement handle is live and freed once; closing it
        // first releases its cursors before the handle goes.
        unsafe {
            (self.conn.env.cli.free_stmt)(self.handle, SQL_CLOSE);
            (self.conn.env.cli.free_handle)(HANDLE_STMT, self.handle);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indicator_reads_the_low_i32() {
        assert_eq!(indicator(-1), -1);
        assert_eq!(indicator(42), 42);
        // Only the low half written (0x80000000) is read back.
        assert_eq!(indicator(0x0000_0000_8000_0000u64 as i64), i32::MIN);
        assert_eq!(indicator(0xffff_ffff_0000_0007u64 as i64), 7);
    }

    #[test]
    fn diagnostics_redact_the_password() {
        let s = redact_password("HOSTNAME=h;PWD={secret};DATABASE=d failed; PASSWORD={x}");
        assert!(!s.contains("secret"));
        assert!(!s.contains("{x}"));
        assert!(s.contains("PWD=***"));
    }

    #[test]
    fn setting_wins_over_env() {
        let root = resolve_library_root("/opt/from-setting", Some("/opt/from-env")).unwrap();
        assert_eq!(root, PathBuf::from("/opt/from-setting"));
    }

    #[test]
    fn blank_setting_falls_back_to_env() {
        let root = resolve_library_root("", Some("/opt/from-env")).unwrap();
        assert_eq!(root, PathBuf::from("/opt/from-env"));
        let root = resolve_library_root(" \t ", Some(" /opt/from-env ")).unwrap();
        assert_eq!(root, PathBuf::from("/opt/from-env"));
    }

    #[test]
    fn no_path_is_an_error_that_names_the_setting() {
        let err = resolve_library_root("", None).unwrap_err();
        assert!(
            err.contains("Settings > ODBC Drivers > Db2 driver path"),
            "{err}"
        );
        assert!(resolve_library_root("  ", Some("")).is_err());
    }

    #[test]
    fn loads_clidriver_and_allocates_handles() {
        // Driver folder from TUSK_TEST_DB2_DRIVER_PATH (the setting's role),
        // else DB2_CLI_DRIVER_INSTALL_PATH. Skipped when neither is set.
        let test_path = std::env::var("TUSK_TEST_DB2_DRIVER_PATH").ok();
        let env_path = std::env::var("DB2_CLI_DRIVER_INSTALL_PATH").ok();
        if test_path.is_none() && env_path.is_none() {
            return;
        }
        let root = resolve_library_root(test_path.as_deref().unwrap_or(""), env_path.as_deref())
            .expect("driver folder");
        let cli = Cli::open(&library_file(&root).expect("libdb2.dylib")).expect("load clidriver");
        let env = Env::new(&cli).expect("environment handle");
        let conn = env.connection().expect("connection handle");
        drop(conn);
        drop(env);
        drop(cli);
    }
}
