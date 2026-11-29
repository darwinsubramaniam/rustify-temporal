//! The worker registry behind RecordWorkerHeartbeat, ListWorkers, CountWorkers and DescribeWorker,
//! like the Go server's matching worker registry: kept in memory (as on the Go server), entries
//! expire 5 minutes after their last heartbeat, a SHUTDOWN heartbeat removes the worker, and lists
//! are filtered with the same SQL-like query language (`TaskQueue = 'a' AND HeartbeatTime > ...`).
//!
//! Like the Go server, a query that doesn't parse is an error, while a condition that can't be
//! evaluated (unknown field, wrong operator or value type) just doesn't match. The parser has the
//! Go parser's limits (200 nesting levels, AST depth under 1000), so a parsed query is shallow.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::proto::temporal::api::worker::v1 as worker_pb;
use crate::util::*;

/// `matching.workerRegistryEntryTTL`.
const ENTRY_TTL_MS: i64 = 5 * 60_000;
/// `matching.workerRegistryEvictionInterval`.
const EVICTION_INTERVAL_MS: i64 = 60_000;
/// `matching.workerRegistryMaxEntries`.
const MAX_ENTRIES: usize = 1_000_000;
/// `matching.workerRegistryMinEvictAge`: entries younger than this survive capacity eviction.
const MIN_EVICT_AGE_MS: i64 = 60_000;
const SYSTEM_TQ_PREFIX: &str = "temporal-sys-";

struct Entry {
    hb: worker_pb::WorkerHeartbeat,
    last_seen_ms: i64,
    system: bool,
}

#[derive(Default)]
pub struct Registry {
    /// namespace -> worker instance key -> entry. A namespace appears once it got a heartbeat call.
    ns: HashMap<String, HashMap<String, Entry>>,
    total: usize,
    last_evict_ms: i64,
    max_entries: Option<usize>,
}

#[derive(Serialize, Deserialize, Default)]
struct PageToken {
    #[serde(default)]
    l: String,
}

impl Registry {
    /// Go's evictLoop: drop entries past the TTL, then the oldest ones (but none younger than the
    /// minimum evict age) while over capacity.
    fn evict(&mut self, now: i64) {
        self.last_evict_ms = now;
        let cutoff = now - ENTRY_TTL_MS;
        for m in self.ns.values_mut() {
            m.retain(|_, e| e.last_seen_ms >= cutoff);
        }
        self.total = self.ns.values().map(|m| m.len()).sum();
        let max = self.max_entries.unwrap_or(MAX_ENTRIES);
        if self.total > max {
            let threshold = now - MIN_EVICT_AGE_MS;
            let mut old: Vec<(i64, String, String)> = self
                .ns
                .iter()
                .flat_map(|(ns, m)| {
                    m.iter()
                        .filter(|(_, e)| e.last_seen_ms < threshold)
                        .map(|(k, e)| (e.last_seen_ms, ns.clone(), k.clone()))
                })
                .collect();
            old.sort();
            for (_, ns, k) in old.into_iter().take(self.total - max) {
                if let Some(m) = self.ns.get_mut(&ns) {
                    m.remove(&k);
                    self.total -= 1;
                }
            }
        }
    }

    fn evict_due(&mut self) {
        let now = now_ms();
        if now - self.last_evict_ms >= EVICTION_INTERVAL_MS {
            self.evict(now);
        }
    }

    pub fn record(&mut self, ns: &str, heartbeats: Vec<worker_pb::WorkerHeartbeat>) {
        let now = now_ms();
        let m = self.ns.entry(ns.to_string()).or_default();
        for hb in heartbeats {
            if hb.status == enums::WorkerStatus::Shutdown as i32 {
                if m.remove(&hb.worker_instance_key).is_some() {
                    self.total -= 1;
                }
                continue;
            }
            let system = hb.task_queue.starts_with(SYSTEM_TQ_PREFIX);
            let key = hb.worker_instance_key.clone();
            let e = Entry {
                hb,
                last_seen_ms: now,
                system,
            };
            if m.insert(key, e).is_none() {
                self.total += 1;
            }
        }
        self.evict_due();
    }

    fn filter(&mut self, ns: &str, q: Option<&Query>, include_system: bool) -> Vec<worker_pb::WorkerHeartbeat> {
        // Reads see exact expiry, as if the Go eviction loop had just run.
        self.evict(now_ms());
        let mut out: Vec<worker_pb::WorkerHeartbeat> = self
            .ns
            .get(ns)
            .map(|m| {
                m.values()
                    .filter(|e| include_system || !e.system)
                    .filter(|e| q.is_none_or(|q| eval(&q.0, &e.hb) == Ok(true)))
                    .map(|e| e.hb.clone())
                    .collect()
            })
            .unwrap_or_default();
        out.sort_by(|a, b| a.worker_instance_key.cmp(&b.worker_instance_key));
        out
    }

    /// ListWorkers, with the request's query already parsed ([`parse`]).
    pub fn list(
        &mut self,
        ns: &str,
        r: &wsv1::ListWorkersRequest,
        q: Option<&Query>,
    ) -> R<(Vec<worker_pb::WorkerHeartbeat>, Vec<u8>)> {
        let workers = self.filter(ns, q, r.include_system_workers);
        if workers.is_empty() || (r.page_size == 0 && r.next_page_token.is_empty()) {
            return Ok((workers, vec![]));
        }
        let mut cursor = String::new();
        if !r.next_page_token.is_empty() {
            let v: Option<PageToken> =
                serde_json::from_slice(&r.next_page_token).map_err(|_| invalid("invalid next_page_token"))?;
            cursor = v.unwrap_or_default().l;
        }
        let start = if cursor.is_empty() {
            0
        } else {
            workers.partition_point(|w| w.worker_instance_key.as_str() <= cursor.as_str())
        };
        if start >= workers.len() {
            return Ok((vec![], vec![]));
        }
        let end = if r.page_size > 0 {
            (start + r.page_size as usize).min(workers.len())
        } else {
            workers.len()
        };
        let page = workers[start..end].to_vec();
        let token = if end < workers.len() {
            serde_json::to_vec(&PageToken {
                l: page.last().map(|w| w.worker_instance_key.clone()).unwrap_or_default(),
            })
            .unwrap_or_default()
        } else {
            vec![]
        };
        Ok((page, token))
    }

    pub fn count(&mut self, ns: &str, q: Option<&Query>, include_system: bool) -> i64 {
        self.filter(ns, q, include_system).len() as i64
    }

    pub fn describe(&mut self, ns: &str, ns_id: &str, key: &str) -> R<worker_pb::WorkerHeartbeat> {
        self.evict(now_ms());
        let m = self.ns.get(ns).ok_or_else(|| namespace_not_found(ns_id))?;
        m.get(key)
            .map(|e| e.hb.clone())
            .ok_or_else(|| not_found(format!("Worker {key} not found")))
    }
}

/// The ListWorkers view of a heartbeat.
pub fn list_info(hb: &worker_pb::WorkerHeartbeat) -> worker_pb::WorkerListInfo {
    let host = hb.host_info.clone().unwrap_or_default();
    worker_pb::WorkerListInfo {
        worker_instance_key: hb.worker_instance_key.clone(),
        worker_identity: hb.worker_identity.clone(),
        task_queue: hb.task_queue.clone(),
        deployment_version: hb.deployment_version.clone(),
        sdk_name: hb.sdk_name.clone(),
        sdk_version: hb.sdk_version.clone(),
        status: hb.status,
        start_time: hb.start_time,
        host_name: host.host_name,
        worker_grouping_key: host.worker_grouping_key,
        process_id: host.process_id,
        plugins: hb.plugins.clone(),
        drivers: hb.drivers.clone(),
    }
}

// ---------------- the query language ----------------

/// What the Go server's SQL parser prepends to the filter; error positions count from its start.
const PREFIX: &str = "select * from table1 where ";
/// The Go parser's nesting limit (parentheses, NOT, unary operators).
const MAX_NESTING: usize = 200;
/// The Go parser's AST depth limit (`maxASTDepth`); the WHERE expression sits one level below
/// the statement, so its subtree must stay under this minus one.
const MAX_AST_DEPTH: usize = 1000;
const MAX_WHERE_HEIGHT: usize = MAX_AST_DEPTH - 1;

const KEYWORDS: &str = "accessible add against all alter analyze and as asc asensitive auto_increment before begin \
between bigint binary _binary bit blob bool boolean both by call cascade case cast change char character charset \
check collate column comment committed commit condition constraint continue convert substr substring create cross \
current_date current_time current_timestamp current_user cursor database databases day_hour day_microsecond \
day_minute day_second date datetime dec decimal declare default delayed delete desc describe deterministic distinct \
distinctrow div double drop duplicate each else elseif enclosed end enum escape escaped exists exit explain expansion \
extended false fetch float float4 float8 for force foreign from full fulltext generated geometry geometrycollection \
get global grant group group_concat having high_priority hour_microsecond hour_minute hour_second if ignore in index \
infile inout inner insensitive insert int int1 int2 int3 int4 int8 integer interval into io_after_gtids is isolation \
iterate join json key keys key_block_size kill language last_insert_id leading leave left less level like limit \
linear lines linestring load localtime localtimestamp lock long longblob longtext loop low_priority master_bind match \
maxvalue mediumblob mediumint mediumtext middleint minute_microsecond minute_second mod mode modifies \
multilinestring multipoint multipolygon names natural nchar next not no_write_to_binlog null numeric offset on only \
optimize optimizer_costs option optionally or order out outer outfile partition point polygon precision primary \
processlist procedure query range read reads read_write real references regexp release rename reorganize repair \
repeat repeatable replace require resignal restrict return revoke right rlike rollback schema schemas \
second_microsecond select sensitive separator serializable session set share show signal signed smallint spatial \
specific sql sqlexception sqlstate sqlwarning sql_big_result sql_cache sql_calc_found_rows sql_no_cache \
sql_small_result ssl start starting starts_with status stored straight_join stream table tables terminated text than \
then time timestamp tinyblob tinyint tinytext to trailing transaction trigger true truncate uncommitted undo union \
unique unlock unsigned update usage use using utc_date utc_time utc_timestamp values variables varbinary varchar \
varcharacter varying virtual vindex vindexes view vitess_keyspaces vitess_shards vitess_tablets vschema_tables when \
where while with write xor year year_month zerofill";

/// Keywords the grammar also accepts as column names.
const NON_RESERVED: &str = "against begin bigint bit blob bool char character charset comment committed commit date \
datetime decimal double duplicate enum expansion float foreign fulltext geometry geometrycollection global int \
integer isolation json key_block_size keys language last_insert_id less level linestring longblob longtext \
mediumblob mediumint mediumtext mode multilinestring multipoint multipolygon names nchar numeric offset only optimize \
partition point polygon primary procedure query read real reorganize repair repeatable rollback session serializable \
share signed smallint spatial start status text than time timestamp tinyblob tinyint tinytext transaction trigger \
truncate uncommitted unsigned variables varbinary varchar vindex vindexes view vitess_keyspaces vitess_shards \
vitess_tablets vschema_tables with write year zerofill";

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Id(String),
    /// A keyword, lowercased.
    Kw(String),
    Str(String),
    Num(String),
    Op(&'static str),
    Lex(String),
    Eof,
}

#[derive(Debug, Clone)]
struct Token {
    tok: Tok,
    /// Position in the Go parser's sense: one past the token's end, counted from 1.
    pos: usize,
}

impl Token {
    /// What Go's tokenizer keeps as the token's bytes (operators and EOF have none).
    fn near(&self) -> Option<&str> {
        match &self.tok {
            Tok::Id(s) | Tok::Kw(s) | Tok::Str(s) | Tok::Num(s) | Tok::Lex(s) => Some(s),
            Tok::Op(_) | Tok::Eof => None,
        }
    }
}

fn is_letter(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || c == b'@'
}

/// Go's tokenizer, producing one token at a time.
struct Lexer<'a> {
    src: &'a str,
    i: usize,
    kw: HashSet<&'static str>,
}

impl Lexer<'_> {
    /// Skip blanks and comments (`-- ...`, `# ...`, `/* ... */`); an unterminated comment comes
    /// back as its text.
    fn skip(&mut self) -> Result<(), String> {
        let b = self.src.as_bytes();
        loop {
            while self.i < b.len() && matches!(b[self.i], b' ' | b'\n' | b'\r' | b'\t') {
                self.i += 1;
            }
            let rest = &b[self.i..];
            if rest.starts_with(b"--") || rest.starts_with(b"#") {
                while self.i < b.len() && b[self.i] != b'\n' {
                    self.i += 1;
                }
            } else if rest.starts_with(b"/*") {
                match self.src[self.i + 2..].find("*/") {
                    Some(o) => self.i += 2 + o + 2,
                    None => {
                        let text = self.src[self.i..].to_string();
                        self.i = b.len();
                        return Err(text);
                    }
                }
            } else {
                return Ok(());
            }
        }
    }

    fn next_token(&mut self) -> Token {
        let src = self.src;
        let b = src.as_bytes();
        if let Err(comment) = self.skip() {
            return Token {
                tok: Tok::Lex(comment),
                pos: b.len() + 1,
            };
        }
        let mut i = self.i;
        if i >= b.len() {
            return Token {
                tok: Tok::Eof,
                pos: b.len() + 1,
            };
        }
        let start = i;
        let c = b[i];
        let tok = if is_letter(c) {
            while i < b.len() && (is_letter(b[i]) || b[i].is_ascii_digit()) {
                i += 1;
            }
            let word = &src[start..i];
            let lower = word.to_ascii_lowercase();
            if self.kw.contains(lower.as_str()) {
                Tok::Kw(lower)
            } else {
                Tok::Id(word.to_string())
            }
        } else if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
                i += 1;
            }
            if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
                i += 1;
                if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
                    i += 1;
                }
                while i < b.len() && b[i].is_ascii_digit() {
                    i += 1;
                }
            }
            Tok::Num(src[start..i].to_string())
        } else if c == b'\'' || c == b'"' {
            i += 1;
            let mut s = Vec::new();
            let mut done = false;
            while i < b.len() {
                let ch = b[i];
                i += 1;
                if ch == c {
                    if i < b.len() && b[i] == c {
                        s.push(c);
                        i += 1;
                        continue;
                    }
                    done = true;
                    break;
                }
                if ch == b'\\' {
                    if i >= b.len() {
                        break;
                    }
                    let e = b[i];
                    i += 1;
                    s.push(match e {
                        b'0' => 0,
                        b'b' => 8,
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'Z' => 26,
                        x => x,
                    });
                    continue;
                }
                s.push(ch);
            }
            let s = String::from_utf8_lossy(&s).into_owned();
            if done { Tok::Str(s) } else { Tok::Lex(s) }
        } else if c == b'`' {
            i += 1;
            let mut s = String::new();
            let mut done = false;
            while i < b.len() {
                if b[i] == b'`' {
                    if b.get(i + 1) == Some(&b'`') {
                        s.push('`');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    done = true;
                    break;
                }
                s.push(b[i] as char);
                i += 1;
            }
            if done { Tok::Id(s) } else { Tok::Lex(s) }
        } else {
            i += 1;
            let next = b.get(i).copied();
            let two = |i: &mut usize, op: &'static str| {
                *i += 1;
                Tok::Op(op)
            };
            match (c, next) {
                (b'&', Some(b'&')) => two(&mut i, "&&"),
                (b'|', Some(b'|')) => two(&mut i, "||"),
                (b'<', Some(b'>')) => two(&mut i, "!="),
                (b'<', Some(b'=')) => {
                    i += 1;
                    if b.get(i) == Some(&b'>') {
                        i += 1;
                        Tok::Op("<=>")
                    } else {
                        Tok::Op("<=")
                    }
                }
                (b'<', Some(b'<')) => two(&mut i, "<<"),
                (b'>', Some(b'=')) => two(&mut i, ">="),
                (b'>', Some(b'>')) => two(&mut i, ">>"),
                (b'!', Some(b'=')) => two(&mut i, "!="),
                (b'=', _) => Tok::Op("="),
                (b',', _) => Tok::Op(","),
                (b';', _) => Tok::Op(";"),
                (b'(', _) => Tok::Op("("),
                (b')', _) => Tok::Op(")"),
                (b'+', _) => Tok::Op("+"),
                (b'-', _) => Tok::Op("-"),
                (b'*', _) => Tok::Op("*"),
                (b'/', _) => Tok::Op("/"),
                (b'%', _) => Tok::Op("%"),
                (b'^', _) => Tok::Op("^"),
                (b'~', _) => Tok::Op("~"),
                (b'&', _) => Tok::Op("&"),
                (b'|', _) => Tok::Op("|"),
                (b'<', _) => Tok::Op("<"),
                (b'>', _) => Tok::Op(">"),
                (b'!', _) => Tok::Op("!"),
                (b'.', _) => Tok::Op("."),
                _ => Tok::Lex((c as char).to_string()),
            }
        };
        self.i = i;
        Token { tok, pos: i + 1 }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Val {
    Str(String),
    Num(String),
    Other,
}

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not,
    Col(String),
    Val(Val),
    Cmp(Box<Expr>, String, Box<Expr>),
    Range(Box<Expr>, bool, Box<Expr>, Box<Expr>),
    Is(Box<Expr>, String),
    /// Anything else (functions, arithmetic, tuples): it never matches.
    Other,
}

/// A parsed ListWorkers / CountWorkers query.
#[derive(Debug)]
pub struct Query(Expr);

/// A parsed expression and the height of the subtree the Go parser would build for it.
type Node = (Expr, usize);

enum Fail {
    Syntax(Token),
    Nesting(Token),
}

type PR<T> = Result<T, Fail>;

struct Parser<'a> {
    lex: Lexer<'a>,
    cur: Token,
    non_reserved: HashSet<&'static str>,
    nesting: usize,
    /// The tree got deeper than the Go parser allows (an error once the whole query parsed).
    too_deep: bool,
}

impl Parser<'_> {
    fn peek(&self) -> &Tok {
        &self.cur.tok
    }
    fn next(&mut self) -> Token {
        let t = self.lex.next_token();
        std::mem::replace(&mut self.cur, t)
    }
    fn fail<T>(&self) -> PR<T> {
        Err(Fail::Syntax(self.cur.clone()))
    }
    fn is_kw(&self, k: &str) -> bool {
        matches!(self.peek(), Tok::Kw(x) if x == k)
    }
    fn is_op(&self, o: &str) -> bool {
        matches!(self.peek(), Tok::Op(x) if *x == o)
    }
    fn expect_kw(&mut self, k: &str) -> PR<()> {
        if self.is_kw(k) {
            self.next();
            Ok(())
        } else {
            self.fail()
        }
    }
    fn expect_op(&mut self, o: &str) -> PR<()> {
        if self.is_op(o) {
            self.next();
            Ok(())
        } else {
            self.fail()
        }
    }

    /// Consume a token that opens a nesting level (`(`, NOT, a unary operator).
    fn nest(&mut self) -> PR<()> {
        let t = self.next();
        self.nesting += 1;
        if self.nesting == MAX_NESTING {
            return Err(Fail::Nesting(t));
        }
        Ok(())
    }
    fn open(&mut self) -> PR<()> {
        if !self.is_op("(") {
            return self.fail();
        }
        self.nest()
    }
    fn close(&mut self) -> PR<()> {
        self.expect_op(")")?;
        self.nesting -= 1;
        Ok(())
    }

    /// A tree node of the given height; past the Go limit nothing more is built.
    fn node(&mut self, e: Expr, h: usize) -> Node {
        if self.too_deep || h >= MAX_WHERE_HEIGHT {
            self.too_deep = true;
            return (Expr::Other, MAX_WHERE_HEIGHT);
        }
        (e, h)
    }

    fn query(&mut self) -> PR<(Expr, bool)> {
        let (e, _) = self.expr()?;
        if self.is_kw("group") {
            self.next();
            self.expect_kw("by")?;
            self.value_list()?;
        }
        if self.is_kw("having") {
            self.next();
            self.expr()?;
        }
        if self.is_kw("order") {
            self.next();
            self.expect_kw("by")?;
            loop {
                self.value()?;
                if self.is_kw("asc") || self.is_kw("desc") {
                    self.next();
                }
                if !self.is_op(",") {
                    break;
                }
                self.next();
            }
        }
        let mut limit = false;
        if self.is_kw("limit") {
            self.next();
            limit = true;
            self.value()?;
            if self.is_op(",") || self.is_kw("offset") {
                self.next();
                self.value()?;
            }
        }
        if self.is_op(";") {
            self.next();
        }
        if *self.peek() != Tok::Eof {
            return self.fail();
        }
        Ok((e, limit))
    }

    fn expr(&mut self) -> PR<Node> {
        let mut l = self.and()?;
        while self.is_kw("or") || self.is_op("||") {
            self.next();
            let r = self.and()?;
            let h = 1 + l.1.max(r.1);
            l = self.node(Expr::Or(Box::new(l.0), Box::new(r.0)), h);
        }
        Ok(l)
    }

    fn and(&mut self) -> PR<Node> {
        let mut l = self.not()?;
        while self.is_kw("and") || self.is_op("&&") {
            self.next();
            let r = self.not()?;
            let h = 1 + l.1.max(r.1);
            l = self.node(Expr::And(Box::new(l.0), Box::new(r.0)), h);
        }
        Ok(l)
    }

    fn not(&mut self) -> PR<Node> {
        if self.is_kw("not") {
            self.nest()?;
            let (_, h) = self.not()?;
            self.nesting -= 1;
            return Ok(self.node(Expr::Not, 1 + h));
        }
        self.condition()
    }

    fn condition(&mut self) -> PR<Node> {
        let l = self.value()?;
        let negated = if self.is_kw("not") {
            self.next();
            true
        } else {
            false
        };
        let tok = self.peek().clone();
        match tok {
            Tok::Op(op @ ("=" | "!=" | "<" | "<=" | ">" | ">=" | "<=>")) if !negated => {
                self.next();
                let r = self.value()?;
                let h = 1 + l.1.max(r.1);
                Ok(self.node(Expr::Cmp(Box::new(l.0), op.to_string(), Box::new(r.0)), h))
            }
            Tok::Kw(k) if k == "in" => {
                self.next();
                self.open()?;
                let th = self.value_list()?;
                self.close()?;
                let op = if negated { "not in" } else { "in" };
                // ValTuple and its expression list are two levels.
                let h = 1 + l.1.max(2 + th);
                Ok(self.node(Expr::Cmp(Box::new(l.0), op.into(), Box::new(Expr::Other)), h))
            }
            Tok::Kw(k) if k == "like" || k == "starts_with" || k == "regexp" || k == "rlike" => {
                self.next();
                let r = self.value()?;
                let mut h = 1 + l.1.max(r.1);
                if self.is_kw("escape") {
                    self.next();
                    let (_, eh) = self.value()?;
                    h = h.max(1 + eh);
                }
                let op = if k == "rlike" { "regexp".to_string() } else { k.clone() };
                let op = if negated { format!("not {op}") } else { op };
                Ok(self.node(Expr::Cmp(Box::new(l.0), op, Box::new(r.0)), h))
            }
            Tok::Kw(k) if k == "between" => {
                self.next();
                let from = self.value()?;
                self.expect_kw("and")?;
                let to = self.value()?;
                let h = 1 + l.1.max(from.1).max(to.1);
                Ok(self.node(Expr::Range(Box::new(l.0), negated, Box::new(from.0), Box::new(to.0)), h))
            }
            Tok::Kw(k) if k == "is" && !negated => {
                self.next();
                let not = if self.is_kw("not") {
                    self.next();
                    true
                } else {
                    false
                };
                let what = match self.peek() {
                    Tok::Kw(w) if w == "null" || w == "true" || w == "false" => w.clone(),
                    _ => return self.fail(),
                };
                self.next();
                let op = if not {
                    format!("is not {what}")
                } else {
                    format!("is {what}")
                };
                let h = 1 + l.1;
                Ok(self.node(Expr::Is(Box::new(l.0), op), h))
            }
            _ if negated => self.fail(),
            _ => Ok(l),
        }
    }

    /// A comma-separated list; returns the tallest element's height.
    fn value_list(&mut self) -> PR<usize> {
        let mut h = self.value()?.1;
        while self.is_op(",") {
            self.next();
            h = h.max(self.value()?.1);
        }
        Ok(h)
    }

    /// An operand, with arithmetic around it.
    fn value(&mut self) -> PR<Node> {
        let mut l = self.primary()?;
        while matches!(
            self.peek(),
            Tok::Op("+" | "-" | "*" | "/" | "%" | "&" | "|" | "^" | "<<" | ">>")
        ) || self.is_kw("div")
            || self.is_kw("mod")
        {
            self.next();
            let (_, rh) = self.primary()?;
            let h = 1 + l.1.max(rh);
            l = self.node(Expr::Other, h);
        }
        Ok(l)
    }

    fn primary(&mut self) -> PR<Node> {
        let t = self.peek().clone();
        match t {
            Tok::Str(s) => {
                self.next();
                Ok((Expr::Val(Val::Str(s)), 1))
            }
            Tok::Num(n) => {
                self.next();
                Ok((Expr::Val(Val::Num(n)), 1))
            }
            Tok::Kw(k) if k == "null" || k == "true" || k == "false" => {
                self.next();
                Ok((Expr::Val(Val::Other), 1))
            }
            Tok::Op(op @ ("-" | "+" | "~" | "!")) => {
                self.nest()?;
                let literal = matches!(self.peek(), Tok::Num(_)) && (op == "-" || op == "+");
                let (_, h) = self.primary()?;
                self.nesting -= 1;
                // A signed number stays a literal; anything else gets a unary node.
                let h = if literal && h == 1 { 1 } else { 1 + h };
                Ok(self.node(Expr::Other, h))
            }
            Tok::Op("(") => {
                self.open()?;
                let e = self.expr()?;
                if self.is_op(",") {
                    self.next();
                    let th = e.1.max(self.value_list()?);
                    self.close()?;
                    return Ok(self.node(Expr::Other, 2 + th));
                }
                self.close()?;
                // A parenthesised expression keeps a ParenExpr node.
                let h = 1 + e.1;
                Ok(self.node(e.0, h))
            }
            Tok::Id(name) => {
                self.next();
                if self.is_op("(") {
                    self.open()?;
                    let mut h = 2; // the function and its name
                    if !self.is_op(")") {
                        if self.is_op("*") {
                            self.next();
                            h = 5;
                        } else {
                            // select expressions, each an aliased expression
                            h = h.max(3 + self.value_list()?);
                        }
                    }
                    self.close()?;
                    return Ok(self.node(Expr::Other, h));
                }
                if self.is_op(".") {
                    self.next();
                    let col = match self.peek() {
                        Tok::Id(c) => c.clone(),
                        Tok::Kw(k) if self.non_reserved.contains(k.as_str()) => k.clone(),
                        _ => return self.fail(),
                    };
                    self.next();
                    return Ok((Expr::Col(format!("{name}.{col}")), 3));
                }
                Ok((Expr::Col(name), 3))
            }
            Tok::Kw(k) if self.non_reserved.contains(k.as_str()) => {
                self.next();
                Ok((Expr::Col(k), 3))
            }
            _ => self.fail(),
        }
    }
}

/// Parse a ListWorkers / CountWorkers query (Go's newWorkerQueryEngine); None for an empty query.
/// Needs no engine state, so callers parse before taking the engine lock.
pub fn parse(query: &str) -> R<Option<Query>> {
    if query.is_empty() {
        return Ok(None);
    }
    parse_query(query).map(|e| Some(Query(e)))
}

/// Stack for the parser: its recursion is bounded by the nesting limit, but at 200 levels it needs
/// more than a tokio worker thread's 2 MB in debug builds.
const PARSER_STACK: usize = 64 << 20;

fn parse_query(query: &str) -> R<Expr> {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name("worker-query-parser".into())
            .stack_size(PARSER_STACK)
            .spawn_scoped(s, || parse_on_this_thread(query))
            .map_err(|e| Status::internal(format!("query parser: {e}")))?
            .join()
            .unwrap_or_else(|_| Err(Status::internal("query parser failed")))
    })
}

fn parse_on_this_thread(query: &str) -> R<Expr> {
    let q = query.trim();
    let lower = q.to_ascii_lowercase();
    if lower.starts_with("where ") || lower.starts_with("select ") {
        // A plain error on the Go server: clients get a masked internal error.
        return Err(Status::unknown(format!("invalid filter: {q}")));
    }
    let src = if q.is_empty() {
        String::new()
    } else {
        format!("{PREFIX}{q}")
    };
    let mut lex = Lexer {
        src: &src,
        i: 0,
        kw: KEYWORDS.split_whitespace().collect(),
    };
    let cur = lex.next_token();
    let mut p = Parser {
        lex,
        cur,
        non_reserved: NON_RESERVED.split_whitespace().collect(),
        nesting: 0,
        too_deep: false,
    };
    let malformed = |f: Fail| {
        let (what, t) = match f {
            Fail::Syntax(t) => ("syntax error", t),
            Fail::Nesting(t) => ("max nesting level reached", t),
        };
        let near = t.near().map(|n| format!(" near '{n}'")).unwrap_or_default();
        invalid(format!("malformed query: {what} at position {}{near}", t.pos))
    };
    // The prefix itself: `select * from table1 where`.
    p.expect_kw("select").map_err(malformed)?;
    p.expect_op("*").map_err(malformed)?;
    p.expect_kw("from").map_err(malformed)?;
    if !matches!(p.peek(), Tok::Id(_)) {
        return Err(malformed(Fail::Syntax(p.cur.clone())));
    }
    p.next();
    p.expect_kw("where").map_err(malformed)?;
    let (e, limit) = p.query().map_err(malformed)?;
    if p.too_deep {
        return Err(invalid("malformed query: max ast depth reached"));
    }
    if limit {
        return Err(invalid("operation is not supported: 'limit' clause"));
    }
    Ok(e)
}

// ---------------- evaluation ----------------

fn status_name(s: i32) -> String {
    match s {
        0 => "Unspecified".into(),
        1 => "Running".into(),
        2 => "ShuttingDown".into(),
        3 => "Shutdown".into(),
        n => n.to_string(),
    }
}

fn string_field(col: &str, hb: &worker_pb::WorkerHeartbeat) -> Option<String> {
    let dv = hb.deployment_version.as_ref();
    Some(match col {
        "WorkerInstanceKey" => hb.worker_instance_key.clone(),
        "WorkerIdentity" => hb.worker_identity.clone(),
        "HostName" => hb.host_info.as_ref().map(|h| h.host_name.clone()).unwrap_or_default(),
        "TaskQueue" => hb.task_queue.clone(),
        "DeploymentName" => dv.map(|d| d.deployment_name.clone()).unwrap_or_default(),
        "BuildId" => dv.map(|d| d.build_id.clone()).unwrap_or_default(),
        "SdkName" => hb.sdk_name.clone(),
        "SdkVersion" => hb.sdk_version.clone(),
        "WorkerStatus" | "status" => status_name(hb.status),
        _ => return None,
    })
}

/// A time field: None when the heartbeat doesn't carry it (Go's zero time).
fn time_field(col: &str, hb: &worker_pb::WorkerHeartbeat) -> Option<Option<i128>> {
    let t = match col {
        "StartTime" => hb.start_time,
        "HeartbeatTime" => hb.heartbeat_time,
        _ => return None,
    };
    Some(t.map(|t| t.seconds as i128 * 1_000_000_000 + t.nanos as i128))
}

/// The value as Go's sqlparser prints it (strings quoted with ' and escaped).
fn render(v: &Val) -> String {
    match v {
        Val::Str(s) => {
            let mut out = String::from("'");
            for c in s.chars() {
                match c {
                    '\0' => out.push_str("\\0"),
                    '\'' => out.push_str("\\'"),
                    '"' => out.push_str("\\\""),
                    '\u{8}' => out.push_str("\\b"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    '\u{1a}' => out.push_str("\\Z"),
                    '\\' => out.push_str("\\\\"),
                    c => out.push(c),
                }
            }
            out.push('\'');
            out
        }
        Val::Num(n) => n.clone(),
        Val::Other => String::new(),
    }
}

fn extract_string(s: &str) -> Option<String> {
    (s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'')).then(|| s[1..s.len() - 1].to_string())
}

/// Go's sqlquery.ConvertToTime: nanoseconds since the epoch, or an RFC 3339 string.
fn convert_time(s: &str) -> Option<i128> {
    if let Ok(n) = s.parse::<i64>() {
        return Some(n.max(0) as i128);
    }
    parse_rfc3339(&extract_string(s)?)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn parse_rfc3339(s: &str) -> Option<i128> {
    let b = s.as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> {
        let part = s.get(r)?;
        part.bytes().all(|c| c.is_ascii_digit()).then(|| part.parse().ok())?
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d, h, mi, sec) = (
        num(0..4)?,
        num(5..7)?,
        num(8..10)?,
        num(11..13)?,
        num(14..16)?,
        num(17..19)?,
    );
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 59 {
        return None;
    }
    let mut i = 19;
    let mut nanos: i128 = 0;
    if b[i] == b'.' {
        i += 1;
        let st = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        let frac = &s[st..i];
        if frac.is_empty() || frac.len() > 9 {
            return None;
        }
        nanos = format!("{frac:0<9}").parse().ok()?;
    }
    let offset = match b.get(i)? {
        b'Z' if i + 1 == b.len() => 0,
        c @ (b'+' | b'-') if i + 6 == b.len() && b[i + 3] == b':' => {
            let oh = num(i + 1..i + 3)?;
            let om = num(i + 4..i + 6)?;
            let o = oh * 3600 + om * 60;
            if *c == b'-' { -o } else { o }
        }
        _ => return None,
    };
    let secs = days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60 + sec - offset;
    Some(secs as i128 * 1_000_000_000 + nanos)
}

fn col_name(e: &Expr) -> Option<&str> {
    match e {
        Expr::Col(c) => Some(c),
        _ => None,
    }
}

/// Evaluate a parsed query against a heartbeat; Err means the condition couldn't be evaluated.
fn eval(e: &Expr, hb: &worker_pb::WorkerHeartbeat) -> Result<bool, ()> {
    match e {
        // Chains like `a AND b AND c` are left-deep: walk their spine instead of recursing.
        Expr::And(..) | Expr::Or(..) => {
            let is_and = matches!(e, Expr::And(..));
            let mut rights = vec![];
            let mut cur = e;
            while let (Expr::And(l, r), true) | (Expr::Or(l, r), false) = (cur, is_and) {
                rights.push(r.as_ref());
                cur = l;
            }
            // AND stops at the first false, OR at the first true; errors stop both.
            if eval(cur, hb)? != is_and {
                return Ok(!is_and);
            }
            for r in rights.into_iter().rev() {
                if eval(r, hb)? != is_and {
                    return Ok(!is_and);
                }
            }
            Ok(is_and)
        }
        Expr::Cmp(l, op, r) => {
            let col = col_name(l).ok_or(())?;
            let Expr::Val(v) = r.as_ref() else { return Err(()) };
            if *v == Val::Other {
                return Err(());
            }
            let rendered = render(v);
            if let Some(have) = string_field(col, hb) {
                let want = extract_string(&rendered).ok_or(())?;
                if want.is_empty() {
                    return Err(());
                }
                return match op.as_str() {
                    "=" => Ok(have == want),
                    "!=" => Ok(have != want),
                    "starts_with" => Ok(have.starts_with(&want)),
                    "not starts_with" => Ok(!have.starts_with(&want)),
                    _ => Err(()),
                };
            }
            let have = time_field(col, hb).ok_or(())?.unwrap_or(0);
            let want = convert_time(&rendered).ok_or(())?;
            match op.as_str() {
                ">=" => Ok(have >= want),
                "<=" => Ok(have <= want),
                ">" => Ok(have > want),
                "<" => Ok(have < want),
                "=" => Ok(have == want),
                "!=" => Ok(have != want),
                _ => Err(()),
            }
        }
        Expr::Range(l, negated, from, to) => {
            let col = col_name(l).ok_or(())?;
            let t = time_field(col, hb).ok_or(())?;
            let bound = |e: &Expr| match e {
                Expr::Val(v) if *v != Val::Other => convert_time(&render(v)).ok_or(()),
                _ => Err(()),
            };
            let (f, to) = (bound(from)?, bound(to)?);
            let Some(t) = t else { return Ok(false) };
            let inside = t >= f && t <= to;
            Ok(inside != *negated)
        }
        Expr::Is(l, op) => {
            let col = col_name(l).ok_or(())?;
            let is_null = match op.as_str() {
                "is null" => true,
                "is not null" => false,
                _ => return Err(()),
            };
            if let Some(v) = string_field(col, hb) {
                return Ok(v.is_empty() == is_null);
            }
            let t = time_field(col, hb).ok_or(())?;
            Ok(t.is_none() == is_null)
        }
        Expr::Not | Expr::Col(_) | Expr::Val(_) | Expr::Other => Err(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(q: &str) -> String {
        parse_query(q).unwrap_err().message().to_string()
    }

    fn hb() -> worker_pb::WorkerHeartbeat {
        worker_pb::WorkerHeartbeat {
            worker_instance_key: "k1".into(),
            task_queue: "tqa".into(),
            sdk_name: "py".into(),
            status: 1,
            start_time: Some(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            ..Default::default()
        }
    }

    fn matches(q: &str) -> bool {
        eval(&parse_query(q).unwrap(), &hb()) == Ok(true)
    }

    #[test]
    fn syntax_errors_match_go() {
        assert_eq!(err("TaskQueue ="), "malformed query: syntax error at position 39");
        assert_eq!(
            err("bad bad"),
            "malformed query: syntax error at position 35 near 'bad'"
        );
        assert_eq!(
            err("TaskQueue = 'tqa' AND"),
            "malformed query: syntax error at position 49"
        );
        assert_eq!(
            err("(TaskQueue = 'tqa'"),
            "malformed query: syntax error at position 46"
        );
        assert_eq!(
            err("TaskQueue = 'tqa"),
            "malformed query: syntax error at position 44 near 'tqa'"
        );
        assert_eq!(
            err("TaskQueue == 'tqa'"),
            "malformed query: syntax error at position 40"
        );
        assert_eq!(err("   "), "malformed query: syntax error at position 1");
        assert_eq!(
            err("TaskQueue = 'a' ; drop"),
            "malformed query: syntax error at position 50 near 'drop'"
        );
        assert_eq!(
            err("TaskQueue = 'x' limit 1"),
            "operation is not supported: 'limit' clause"
        );
        assert_eq!(parse_query("select x").unwrap_err().code(), tonic::Code::Unknown);
    }

    #[test]
    fn limits_match_go() {
        // Each expected message comes from Go's sqlparser on the same input.
        let paren = |n: usize| format!("{}a=1{}", "(".repeat(n), ")".repeat(n));
        assert!(parse_query(&paren(199)).is_ok());
        assert_eq!(
            err(&paren(200)),
            "malformed query: max nesting level reached at position 228"
        );
        assert!(parse_query(&format!("{}a=1", "not ".repeat(199))).is_ok());
        assert_eq!(
            err(&format!("{}a=1", "not ".repeat(200))),
            "malformed query: max nesting level reached at position 827 near 'not'"
        );
        assert_eq!(
            err(&format!("{}1 = a", "-".repeat(199))),
            "malformed query: syntax error at position 232"
        );
        let chain = |p: &str, n: usize, op: &str| vec![p; n].join(op);
        for (p, ok) in [
            ("a=1", 995),
            ("a", 996),
            ("1=1", 997),
            ("1", 998),
            ("a is null", 995),
            ("a between 1 and 2", 995),
            ("(a=1)", 994),
            ("t.a", 996),
            ("not a", 995),
            ("a in (1,2)", 995),
            ("f(a)", 993),
            ("f()", 997),
            ("a+1", 995),
            ("-a", 995),
            ("-1", 998),
            ("!a", 995),
            ("(1,2)", 996),
        ] {
            assert!(parse_query(&chain(p, ok, " and ")).is_ok(), "{p} x {ok}");
            assert_eq!(
                err(&chain(p, ok + 1, " and ")),
                "malformed query: max ast depth reached",
                "{p}"
            );
        }
        assert_eq!(
            err(&chain("a=1", 996, " or ")),
            "malformed query: max ast depth reached"
        );
        // Long chains are refused without building (or dropping) a deep tree.
        assert_eq!(
            err(&chain("a=1", 300_000, " AND ")),
            "malformed query: max ast depth reached"
        );
        // A syntax error later in the query wins over the depth.
        assert!(err(&format!("{} and (", chain("a=1", 2000, " and "))).contains("syntax error"));
    }

    #[test]
    fn deep_queries_fit_a_worker_stack() {
        let q = format!(
            "{} and {}",
            vec!["a=1"; 995].join(" or "),
            "(".repeat(199) + "TaskQueue = 'tqa'" + &")".repeat(199)
        );
        let h = std::thread::Builder::new()
            .stack_size(2 << 20) // tokio's worker thread stack
            .spawn(move || {
                let e = parse_query(&q).map(|e| (eval(&e, &hb()), e));
                drop(e);
                let deep = format!("{}TaskQueue = 'tqa'", "not ".repeat(199));
                parse_query(&deep).is_ok()
            })
            .unwrap();
        assert!(h.join().unwrap());
    }

    #[test]
    fn registry_evicts_and_caps() {
        let mut r = Registry {
            max_entries: Some(3),
            ..Default::default()
        };
        let hb = |k: &str| worker_pb::WorkerHeartbeat {
            worker_instance_key: k.into(),
            ..Default::default()
        };
        r.record("ns", vec![hb("a"), hb("b"), hb("c"), hb("d")]);
        // Over capacity, but everything is younger than the minimum evict age.
        r.evict(now_ms());
        assert_eq!(r.total, 4);
        for e in r.ns.get_mut("ns").unwrap().values_mut() {
            e.last_seen_ms -= 2 * MIN_EVICT_AGE_MS;
        }
        r.ns.get_mut("ns").unwrap().get_mut("a").unwrap().last_seen_ms -= 1000;
        r.evict(now_ms());
        assert_eq!(r.total, 3);
        assert!(!r.ns["ns"].contains_key("a"), "the oldest goes first");
        // Past the TTL, a heartbeat call evicts once the eviction interval is up.
        for e in r.ns.get_mut("ns").unwrap().values_mut() {
            e.last_seen_ms -= ENTRY_TTL_MS;
        }
        r.last_evict_ms -= EVICTION_INTERVAL_MS;
        r.record("other", vec![hb("x")]);
        assert_eq!((r.total, r.ns["ns"].len()), (1, 0));
    }

    #[test]
    fn evaluation() {
        assert!(matches("TaskQueue starts_with 'tq'"));
        assert!(matches("Status = 'Running' and WorkerStatus != 'Shutdown'"));
        assert!(!matches("Status = 'WORKER_STATUS_RUNNING'"));
        assert!(matches("TaskQueue <> 'x' and (SdkName = 'py' or HostName = 'zz')"));
        assert!(matches("StartTime = '2023-11-14T22:13:20Z'"));
        assert!(matches("StartTime >= 1700000000000000000"));
        assert!(matches(
            "StartTime not between '2020-01-01T00:00:00Z' and '2021-01-01T00:00:00Z'"
        ));
        assert!(matches(
            "HostName IS NULL and StartTime is not null and HeartbeatTime is null"
        ));
        assert!(!matches("Foo = 'x' OR TaskQueue = 'tqa'"));
        assert!(matches("TaskQueue = 'tqa' OR Foo = 'x'"));
        assert!(!matches("NOT TaskQueue = 'x'"));
        assert!(!matches("TaskQueue in ('tqa')"));
        assert!(!matches("taskqueue = 'tqa'"));
        assert!(matches("TaskQueue = \"tqa\" order by TaskQueue"));
        assert!(matches("HeartbeatTime < '2030-01-01T00:00:00+02:00'"));
    }
}
