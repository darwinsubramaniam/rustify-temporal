//! The visibility query language of the Go server (SQL visibility store): parsing, validation
//! with its error messages, and compilation to SQL over the `executions_visibility` table.
//!
//! Reusable by anything that selects runs with a query (list, count, batch operations):
//! [`compile`] a query for a namespace, then hand the [`Compiled`] condition to
//! [`crate::store::visibility_page`] or [`crate::store::visibility_count`] — or use
//! `Engine::select_runs`, which does both without holding the engine lock.

pub mod convert;
pub mod parse;

pub use convert::Compiled;

use crate::engine::sadefs::Aliases;
use crate::util::{R, invalid};

/// Stack of the compile thread. The Go limits (200 nested levels, a tree 1000 deep) bound the
/// recursion; the deepest legal queries need 4 to 8 MB in a debug build (less in release), so
/// this leaves a wide margin. Only the pages touched are committed.
const COMPILE_STACK_BYTES: usize = 32 << 20;

/// The longest query accepted.
pub const MAX_QUERY_BYTES: usize = 1 << 20;

type Job = Box<dyn FnOnce() + Send>;

/// One long-lived thread compiles every query, so the deep recursion a query may need never runs
/// on a caller's (gRPC handler's) stack and no thread is created per query.
fn on_compile_thread<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> R<T> {
    use std::sync::mpsc;
    use std::sync::{Mutex, OnceLock};
    static JOBS: OnceLock<Mutex<mpsc::Sender<Job>>> = OnceLock::new();
    let jobs = JOBS.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<Job>();
        let spawned = std::thread::Builder::new()
            .name("vquery".into())
            .stack_size(COMPILE_STACK_BYTES)
            .spawn(move || {
                for job in rx {
                    // A panicking job only loses its own answer.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                }
            });
        if let Err(e) = spawned {
            tracing::error!("can't start the query compile thread: {e}");
        }
        Mutex::new(tx)
    });
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    let job: Job = Box::new(move || {
        let _ = reply_tx.send(f());
    });
    jobs.lock()
        .unwrap_or_else(|e| e.into_inner())
        .send(job)
        .map_err(|_| tonic::Status::unavailable("the query compile thread isn't running"))?;
    reply_rx
        .recv()
        .map_err(|_| tonic::Status::internal("compiling the query failed"))
}

/// Compile a visibility query. `now_ns` is the time NOW() stands for (Unix nanoseconds).
/// Errors are the Go server's `InvalidArgument("invalid query: ...")`.
pub fn compile(query: &str, aliases: &Aliases, now_ns: i128) -> R<Compiled> {
    // The Go server has no such limit, but nothing near it is a useful query, and the parse
    // tree of a longer one would only cost memory.
    if query.len() > MAX_QUERY_BYTES {
        return Err(invalid(format!(
            "invalid query: query is {} bytes long, more than the {MAX_QUERY_BYTES} allowed",
            query.len()
        )));
    }
    let (q, a) = (query.to_string(), aliases.clone());
    let c = on_compile_thread(move || compile_inner(&q, &a, now_ns))?
        .map_err(|e| invalid(format!("invalid query: {e}")))?;
    // The SQL store refuses ORDER BY once the rest of the query is known to be valid.
    if c.has_order_by {
        return Err(invalid(format!(
            "invalid query: {}: 'ORDER BY' clause",
            convert::NOT_SUPPORTED
        )));
    }
    Ok(c)
}

fn compile_inner(query: &str, aliases: &Aliases, now_ns: i128) -> Result<Compiled, String> {
    let mut clause = query.trim().to_string();
    let lower = clause.to_lowercase();
    if !clause.is_empty() && !lower.starts_with("order by") && !lower.starts_with("group by") {
        clause = format!("where {clause}");
    }
    let sql = format!("select * from table1 {clause}");
    let sel = parse::parse(&sql).map_err(|e| format!("{}: {}", convert::MALFORMED, e.0))?;
    let mut conv = convert::Converter {
        aliases,
        now_ns,
        seen_division: false,
    };
    conv.convert(sel)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(q: &str) -> String {
        compile(q, &Aliases::default(), 0).unwrap_err().message().to_string()
    }

    fn ok(q: &str) -> String {
        compile(q, &Aliases::default(), 0).unwrap().where_sql
    }

    /// Compile on a thread with a 2 MB stack, like the gRPC handlers'.
    fn on_small_stack(q: String) -> Result<String, String> {
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                compile(&q, &Aliases::default(), 0)
                    .map(|c| c.where_sql.len().to_string())
                    .map_err(|e| e.message().to_string())
            })
            .unwrap()
            .join()
            .unwrap()
    }

    #[test]
    fn deep_and_long_queries_are_refused_like_go_without_crashing() {
        let cmp = "WorkflowId = 'x'";
        let nested = |n: usize, open: &str, close: &str| format!("{}{cmp}{}", open.repeat(n), close.repeat(n));
        assert!(on_small_stack(nested(199, "(", ")")).is_ok());
        assert_eq!(
            on_small_stack(nested(200, "(", ")")).unwrap_err(),
            "invalid query: malformed SQL query: max nesting level reached at position 228"
        );
        assert!(on_small_stack(nested(199, "NOT ", "")).is_ok());
        assert!(
            on_small_stack(nested(200, "NOT ", ""))
                .unwrap_err()
                .contains("max nesting level reached")
        );
        assert!(on_small_stack(format!("HistoryLength = {}5", "- ".repeat(199))).is_ok());
        assert!(on_small_stack(format!("StartTime > {}NOW(){}", "f(".repeat(199), ")".repeat(199))).is_err());
        let chain = |n: usize| vec![cmp; n].join(" AND ");
        assert!(on_small_stack(chain(995)).is_ok());
        assert_eq!(
            on_small_stack(chain(996)).unwrap_err(),
            "invalid query: malformed SQL query: max ast depth reached"
        );
        for q in [
            vec![cmp; 40_000].join(" OR "),
            format!("HistoryLength = {}", vec!["1"; 300_000].join("+")),
        ] {
            assert!(on_small_stack(q).unwrap_err().contains("max ast depth reached"));
        }
        let wide = format!("WorkflowId IN ({})", vec!["'a'"; 100_000].join(", "));
        assert!(on_small_stack(wide).is_ok());
        assert!(on_small_stack(chain(70_000)).unwrap_err().contains("bytes long"));
    }

    #[test]
    fn compiles_filters() {
        assert_eq!(
            ok(""),
            "(search_attributes is null or instr(search_attributes, '\"TemporalNamespaceDivision\"') = 0 \
             or JSON_EXTRACT(search_attributes, '$.TemporalNamespaceDivision') is null)"
        );
        assert!(ok("ExecutionStatus = 'Running'").ends_with("(status = 1)"));
        assert!(ok("WorkflowId STARTS_WITH 'a_b'").contains("workflow_id like 'a!_b%' escape '!'"));
        assert!(ok("StartTime > '2020-01-01T00:00:00Z'").contains("start_time > '2020-01-01 00:00:00+00:00'"));
        assert!(!ok("TemporalNamespaceDivision = 'x'").contains("is null"));
        assert!(ok("ExecutionDuration > '1s'").contains("execution_duration > 1000000000"));
    }

    #[test]
    fn go_error_messages() {
        assert_eq!(err("Foo = 'x'"), "invalid query: invalid search attribute: Foo");
        assert_eq!(
            err("WorkflowId = 'x' ORDER BY StartTime"),
            "invalid query: operation is not supported: 'ORDER BY' clause"
        );
        assert_eq!(
            err("WorkflowId = 'x' LIMIT 5"),
            "invalid query: operation is not supported: 'LIMIT' clause"
        );
        assert_eq!(
            err("WorkflowId LIKE 'x'"),
            "invalid query: operation is not supported: operator 'LIKE' not supported for Keyword type search attribute 'WorkflowId'"
        );
        assert_eq!(
            err("HistoryLength = 'x'"),
            "invalid query: invalid expression: invalid value type for search attribute HistoryLength of type Int: \"x\" (type: string)"
        );
        assert_eq!(
            err("ExecutionStatus = 'Bogus'"),
            "invalid query: invalid expression: invalid ExecutionStatus value 'Bogus'"
        );
        assert_eq!(
            err("WorkflowId = Running"),
            "invalid query: operation is not supported: column name on the right side of comparison expression (did you forget to quote \"Running\"?)"
        );
        assert_eq!(
            err("WorkflowId"),
            "invalid query: invalid expression: incomplete expression"
        );
        assert_eq!(
            err("GROUP BY WorkflowType"),
            "invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowType"
        );
        assert_eq!(
            err("WorkflowId = 'a' and"),
            "invalid query: malformed SQL query: syntax error at position 48"
        );
    }
}
