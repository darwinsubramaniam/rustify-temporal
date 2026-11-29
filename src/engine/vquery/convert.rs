//! Turns a parsed visibility query into SQL over the visibility table, with the Go server's
//! validation and error messages (its `QueryConverter` and SQL store converter).

use super::parse::{Node, ValKind, to_sql};
use crate::engine::sadefs::{self, Aliases};
use crate::util::enums::{IndexedValueType as T, WorkflowExecutionStatus};

pub const MALFORMED: &str = "malformed SQL query";
pub const NOT_SUPPORTED: &str = "operation is not supported";
pub const INVALID_EXPR: &str = "invalid expression";
pub const INVALID_SA: &str = "invalid search attribute";

const TEXT_FTS: &str = "executions_visibility_fts_text";

/// A search attribute named in a query.
#[derive(Clone, Debug)]
pub struct Column {
    /// As the user wrote it.
    pub alias: String,
    /// The store's field name.
    pub field: String,
    pub ty: T,
}

/// A value from a query, typed the way the Go converter types it.
#[derive(Clone, Debug, PartialEq)]
pub enum V {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    List(Vec<V>),
}

impl V {
    fn go_type(&self) -> &'static str {
        match self {
            V::Str(_) => "string",
            V::Int(_) => "int64",
            V::Float(_) => "float64",
            V::Bool(_) => "bool",
            V::List(_) => "[]interface {}",
        }
    }

    /// `%v`
    fn go_v(&self) -> String {
        match self {
            V::Str(s) => s.clone(),
            V::Int(i) => i.to_string(),
            V::Float(f) => go_float(*f),
            V::Bool(b) => b.to_string(),
            V::List(l) => format!("[{}]", l.iter().map(V::go_v).collect::<Vec<_>>().join(" ")),
        }
    }

    /// `%#v`
    fn go_sharp_v(&self) -> String {
        match self {
            V::Str(s) => go_quote(s),
            _ => self.go_v(),
        }
    }
}

/// Go's shortest `%v` formatting of a float64.
pub fn go_float(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "+Inf".into() } else { "-Inf".into() };
    }
    let a = f.abs();
    if a != 0.0 && !(1e-4..1e21).contains(&a) {
        let s = format!("{f:e}");
        let (m, e) = s.split_once('e').unwrap_or((&s, "0"));
        let (sign, digits) = match e.strip_prefix('-') {
            Some(d) => ('-', d),
            None => ('+', e),
        };
        return format!("{m}e{sign}{digits:0>2}");
    }
    format!("{f}")
}

/// Go's `%q` of a string.
pub fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

type C<T> = Result<T, String>;

/// What a query compiled into.
#[derive(Debug, Default)]
pub struct Compiled {
    /// SQL condition on the visibility table (without the namespace filter).
    pub where_sql: String,
    /// The field to group counts by.
    pub group_by: Option<Column>,
    /// The query had an ORDER BY clause (refused by the SQL store after the rest is checked).
    pub has_order_by: bool,
}

pub struct Converter<'a> {
    pub aliases: &'a Aliases,
    /// Reference time for NOW(), Unix nanoseconds.
    pub now_ns: i128,
    pub seen_division: bool,
}

impl Converter<'_> {
    pub fn convert(&mut self, sel: super::parse::Select) -> C<Compiled> {
        if sel.limit {
            return Err(format!("{NOT_SUPPORTED}: 'LIMIT' clause"));
        }
        let mut out = Compiled::default();
        let user = match &sel.where_ {
            Some(w) => Some(self.where_expr(w)?),
            None => None,
        };
        if sel.group_by.len() > 1 {
            return Err(format!(
                "{NOT_SUPPORTED}: 'GROUP BY' clause supports only a single field"
            ));
        }
        for g in &sel.group_by {
            let col = self.column(g)?;
            if col.field != sadefs::EXECUTION_STATUS
                && col.field != sadefs::NAMESPACE_DIVISION
                && !col.field.starts_with("TemporalLowCardinalityKeyword")
            {
                return Err(format!(
                    "{NOT_SUPPORTED}: 'GROUP BY' clause is not supported for search attribute {}",
                    col.alias
                ));
            }
            out.group_by = Some(col);
        }
        for o in &sel.order_by {
            let col = self.column(o)?;
            if col.ty == T::Text {
                return Err(format!(
                    "{NOT_SUPPORTED}: unable to sort by search attribute type {}",
                    sadefs::type_name(col.ty)
                ));
            }
        }
        out.has_order_by = !sel.order_by.is_empty();
        let mut parts = Vec::new();
        if !self.seen_division {
            // `TemporalNamespaceDivision IS NULL`, without parsing the JSON of runs that don't
            // mention it.
            parts.push(format!(
                "(search_attributes is null or instr(search_attributes, '\"{0}\"') = 0 or {1} is null)",
                sadefs::NAMESPACE_DIVISION,
                sadefs::column_sql(sadefs::NAMESPACE_DIVISION)
            ));
        }
        if let Some(u) = user {
            parts.push(format!("({u})"));
        }
        out.where_sql = if parts.is_empty() {
            "1".into()
        } else {
            parts.join(" and ")
        };
        Ok(out)
    }

    fn where_expr(&mut self, n: &Node) -> C<String> {
        match n {
            Node::Paren(e) => Ok(format!("({})", self.where_expr(e)?)),
            Node::Not(e) => Ok(format!("not ({})", self.where_expr(e)?)),
            Node::And(a, b) => {
                let a = self.where_expr(a)?;
                let b = self.where_expr(b)?;
                Ok(format!("({a}) and ({b})"))
            }
            Node::Or(a, b) => {
                let a = self.where_expr(a)?;
                let b = self.where_expr(b)?;
                Ok(format!("({a}) or ({b})"))
            }
            Node::Cmp(l, op, r) => self.comparison(l, op, r),
            Node::Range(l, op, from, to) => {
                let col = self.column(l)?;
                if !matches!(col.ty, T::Datetime | T::Double | T::Int | T::Keyword) {
                    return Err(format!(
                        "{INVALID_EXPR}: cannot do range condition on search attribute '{}' of type {}",
                        col.alias,
                        sadefs::type_name(col.ty)
                    ));
                }
                let from = self.value(from, &col)?;
                let to = self.value(to, &col)?;
                Ok(format!(
                    "{} {op} {} and {}",
                    sadefs::column_sql(&col.field),
                    sql_value(&col.field, &from),
                    sql_value(&col.field, &to)
                ))
            }
            Node::Is(e, op) => {
                let col = self.column(e)?;
                match *op {
                    "is null" | "is not null" => Ok(format!("{} {op}", sadefs::column_sql(&col.field))),
                    _ => Err(format!(
                        "{INVALID_EXPR}: 'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'"
                    )),
                }
            }
            Node::Func(..) => Err(format!("{NOT_SUPPORTED}: function expression")),
            Node::Col(_) => Err(format!("{INVALID_EXPR}: incomplete expression")),
            other => Err(format!("{NOT_SUPPORTED}: expression of type {}", other.go_type())),
        }
    }

    fn comparison(&mut self, l: &Node, op: &str, r: &Node) -> C<String> {
        let col = self.column(l)?;
        let v = self.value(r, &col)?;
        let supported: &[&str] = match col.ty {
            T::Keyword => &[
                "=",
                "!=",
                "<",
                ">",
                "<=",
                ">=",
                "in",
                "not in",
                "starts_with",
                "not starts_with",
            ],
            T::KeywordList => &["=", "!=", "in", "not in"],
            T::Text => &["=", "!="],
            _ => &["=", "!=", "<", ">", "<=", ">=", "in", "not in"],
        };
        if !supported.contains(&op) {
            return Err(format!(
                "{NOT_SUPPORTED}: operator '{}' not supported for {} type search attribute '{}'",
                op.to_uppercase(),
                sadefs::type_name(col.ty),
                col.alias
            ));
        }
        let colsql = sadefs::column_sql(&col.field);
        match col.ty {
            T::Keyword if op == "starts_with" || op == "not starts_with" => {
                let s = match sql_literal(&col.field, &v) {
                    Lit::Str(s) => s,
                    _ => {
                        return Err(format!(
                            "{INVALID_EXPR}: right-hand side of {} operator must be a literal string (got: {})",
                            go_quote(op),
                            v.go_v()
                        ));
                    }
                };
                let like = if op == "starts_with" { "like" } else { "not like" };
                Ok(format!("{colsql} {like} '{}' escape '!'", escape_like_prefix(&s)))
            }
            T::KeywordList => {
                let values = match (op, sql_literal(&col.field, &v)) {
                    ("=" | "!=", Lit::Str(s)) => vec![s],
                    ("=" | "!=", other) => {
                        return Err(format!(
                            "{INVALID_EXPR}: unexpected value type (expected string, got {})",
                            other.to_sql()
                        ));
                    }
                    (_, Lit::Tuple(items)) => {
                        let mut out = Vec::new();
                        for it in items {
                            match it {
                                Lit::Str(s) => out.push(s),
                                other => {
                                    return Err(format!(
                                        "{INVALID_EXPR}: unexpected value type in tuple (expected string, got {})",
                                        other.to_sql()
                                    ));
                                }
                            }
                        }
                        out
                    }
                    (_, other) => {
                        return Err(format!(
                            "{INVALID_EXPR}: unexpected value type (expected tuple of strings, got {})",
                            other.to_sql()
                        ));
                    }
                };
                let neg = if op == "!=" || op == "not in" { "not " } else { "" };
                let items: Vec<String> = values.iter().map(|v| format!("'{}'", sadefs::fold(v))).collect();
                Ok(format!(
                    "{neg}exists (select 1 from json_each(search_attributes, '$.{}') where value in ({}))",
                    sadefs::folded_key(&col.field),
                    items.join(", ")
                ))
            }
            T::Text => {
                let s = match sql_literal(&col.field, &v) {
                    Lit::Str(s) => s,
                    other => {
                        return Err(format!(
                            "{INVALID_EXPR}: unexpected value type (expected string, got {})",
                            other.to_sql()
                        ));
                    }
                };
                let tokens: Vec<String> = s.split(' ').filter(|t| !t.is_empty()).map(String::from).collect();
                if tokens.is_empty() {
                    return Err(format!(
                        "{INVALID_EXPR}: unexpected value for Text type search attribute (no tokens found)"
                    ));
                }
                Ok(fts_condition(TEXT_FTS, &col.field, &tokens, op == "!="))
            }
            _ => Ok(format!("{colsql} {op} {}", sql_value(&col.field, &v))),
        }
    }

    /// A search attribute named in the query (`convertColName`).
    pub fn column(&mut self, n: &Node) -> C<Column> {
        let Node::Col(name) = n else {
            return Err(format!("{INVALID_EXPR}: must be a column name but was {}", n.go_type()));
        };
        let alias = name.replace('`', "");
        let (field, ty) = resolve_alias(&alias, self.aliases)?;
        if field == sadefs::NAMESPACE_DIVISION {
            self.seen_division = true;
        }
        Ok(Column { alias, field, ty })
    }

    /// A value compared with `col` (`parseValueExpr`).
    fn value(&mut self, n: &Node, col: &Column) -> C<V> {
        match n {
            Node::Val(kind, raw) => self.sql_val(*kind, raw, n, col),
            Node::Bool(b) => validate_type(&col.alias, col.ty, V::Bool(*b)),
            Node::Tuple(items) => {
                let mut out = Vec::new();
                for it in items {
                    out.push(self.value(it, col)?);
                }
                Ok(V::List(out))
            }
            Node::Unary(op, e) => {
                if *op != "+" && *op != "-" {
                    return Err(format!("{NOT_SUPPORTED}: unary operator {}", go_quote(op)));
                }
                if !matches!(**e, Node::Val(k, _) if k != ValKind::Str) {
                    return Err(format!(
                        "{INVALID_EXPR}: unary operator not supported in {}",
                        go_quote(&to_sql(n))
                    ));
                }
                let v = self.value(e, col)?;
                match v {
                    V::Int(i) if *op == "-" => Ok(V::Int(-i)),
                    V::Float(f) if *op == "-" => Ok(V::Float(-f)),
                    V::Int(_) | V::Float(_) => Ok(v),
                    _ => Err(format!("{INVALID_EXPR}: unary expression {}", go_quote(&to_sql(n)))),
                }
            }
            Node::Func(..) => {
                if col.ty != T::Datetime {
                    return Err(format!(
                        "{NOT_SUPPORTED}: function calls are only supported with Datetime search attributes"
                    ));
                }
                self.datetime_expr(n)
            }
            Node::Binary(..) => {
                if col.ty != T::Datetime {
                    return Err(format!(
                        "{NOT_SUPPORTED}: binary operators are only supported with Datetime search attributes"
                    ));
                }
                self.datetime_expr(n)
            }
            Node::Col(_) => Err(format!(
                "{NOT_SUPPORTED}: column name on the right side of comparison expression (did you forget to quote {}?)",
                go_quote(&to_sql(n))
            )),
            other => Err(format!("{INVALID_EXPR}: unexpected value type {}", other.go_type())),
        }
    }

    fn sql_val(&mut self, kind: ValKind, raw: &str, n: &Node, col: &Column) -> C<V> {
        let sql_value = if kind == ValKind::Str {
            format!("'{raw}'")
        } else {
            raw.to_string()
        };
        let v = parse_value(&sql_value)
            .ok_or_else(|| format!("{INVALID_EXPR}: unable to parse value {}", go_quote(&to_sql(n))))?;
        match col.field.as_str() {
            sadefs::EXECUTION_STATUS => match v {
                V::Int(i) => match status_name(i) {
                    Some(name) => Ok(V::Str(name.into())),
                    None => Err(format!("{INVALID_EXPR}: invalid ExecutionStatus value {i}")),
                },
                V::Str(s) => {
                    if status_from_str(&s).is_some() {
                        Ok(V::Str(s))
                    } else {
                        Err(format!("{INVALID_EXPR}: invalid ExecutionStatus value '{s}'"))
                    }
                }
                other => Err(format!(
                    "{INVALID_EXPR}: unexpected value type {} for search attribute ExecutionStatus",
                    other.go_type()
                )),
            },
            sadefs::EXECUTION_DURATION => match v {
                V::Int(i) => Ok(V::Int(i)),
                V::Str(s) => match parse_duration_str(&s) {
                    Ok(d) => Ok(V::Int(d)),
                    Err(_) => Err(format!(
                        "{INVALID_EXPR}: invalid duration value for search attribute ExecutionDuration: {s}"
                    )),
                },
                other => Err(format!(
                    "{INVALID_EXPR}: unexpected value type {} for search attribute ExecutionDuration",
                    other.go_type()
                )),
            },
            _ => validate_type(&col.alias, col.ty, v),
        }
    }

    /// NOW() or NOW() +/- 'duration'.
    fn datetime_expr(&mut self, n: &Node) -> C<V> {
        let unsupported = || {
            format!(
                "{NOT_SUPPORTED}: expression {}, only NOW() and NOW() +/- 'duration' are supported",
                go_quote(&to_sql(n))
            )
        };
        let t = match n {
            Node::Func(..) => self.now_func(n)?,
            Node::Binary(l, op, r) => {
                if !matches!(**l, Node::Func(..)) {
                    return Err(unsupported());
                }
                let now = self.now_func(l)?;
                if *op != "+" && *op != "-" {
                    return Err(format!(
                        "{NOT_SUPPORTED}: operator {} in {}, only + and - are supported",
                        go_quote(op),
                        go_quote(&to_sql(n))
                    ));
                }
                let raw = match &**r {
                    Node::Val(ValKind::Str | ValKind::Int, raw) => raw.clone(),
                    _ => {
                        return Err(format!(
                            "{INVALID_EXPR}: duration offset in {} must be a quoted string or integer nanoseconds, e.g. NOW() - '5h' or NOW() - 300000000000",
                            go_quote(&to_sql(n))
                        ));
                    }
                };
                let d = parse_duration_str(&raw)
                    .map_err(|e| format!("{INVALID_EXPR}: invalid duration in {}: {e}", go_quote(&to_sql(n))))?;
                if *op == "-" { now - d as i128 } else { now + d as i128 }
            }
            _ => return Err(unsupported()),
        };
        Ok(V::Str(sadefs::format_sql_time(t, 6)))
    }

    fn now_func(&self, n: &Node) -> C<i128> {
        match n {
            Node::Func(name, args) if name.eq_ignore_ascii_case("now") && args.is_empty() && !name.contains('.') => {
                Ok(self.now_ns)
            }
            _ => Err(format!("{NOT_SUPPORTED}: function {}", go_quote(&to_sql(n)))),
        }
    }
}

/// Find the store field and type of a search attribute name (`ResolveSearchAttributeAlias`).
pub fn resolve_alias(alias: &str, aliases: &Aliases) -> C<(String, T)> {
    if sadefs::is_mappable(alias)
        && let Some(f) = aliases.alias_to_field.get(alias)
        && let Some(t) = sadefs::field_type(f)
    {
        return Ok((f.clone(), t));
    }
    if let Some(t) = sadefs::field_type(alias) {
        return Ok((alias.to_string(), t));
    }
    let field = if alias.strip_prefix(sadefs::RESERVED_PREFIX).unwrap_or(alias) == "ScheduleId" {
        "WorkflowId".to_string()
    } else if let Some(rest) = alias.strip_prefix(sadefs::RESERVED_PREFIX) {
        rest.to_string()
    } else {
        format!("{}{alias}", sadefs::RESERVED_PREFIX)
    };
    match sadefs::field_type(&field) {
        Some(t) => Ok((field, t)),
        None => Err(format!("{INVALID_SA}: {alias}")),
    }
}

/// `sqlquery.ParseValue`
fn parse_value(s: &str) -> Option<V> {
    if s.is_empty() {
        return Some(V::Str(String::new()));
    }
    if s.starts_with('\'') && s.ends_with('\'') {
        return Some(V::Str(s.trim_matches('\'').to_string()));
    }
    if let Ok(i) = s.parse::<i64>() {
        return Some(V::Int(i));
    }
    if s.bytes()
        .all(|c| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E' | b'+' | b'-'))
        && let Ok(f) = s.parse::<f64>()
        // Go's ParseFloat refuses values out of range (Rust gives infinity).
        && f.is_finite()
    {
        return Some(V::Float(f));
    }
    None
}

/// `validateValueType`
fn validate_type(alias: &str, ty: T, v: V) -> C<V> {
    let type_err = || {
        format!(
            "{INVALID_EXPR}: invalid value type for search attribute {alias} of type {}: {} (type: {})",
            sadefs::type_name(ty),
            v.go_sharp_v(),
            v.go_type()
        )
    };
    match ty {
        T::Int | T::Double => match v {
            V::Int(_) | V::Float(_) => Ok(v),
            _ => Err(type_err()),
        },
        T::Bool => match v {
            V::Bool(_) => Ok(v),
            _ => Err(type_err()),
        },
        T::Datetime => match &v {
            V::Int(ns) => Ok(V::Str(sadefs::format_sql_time(*ns as i128, 6))),
            V::Str(s) => match sadefs::parse_rfc3339(s) {
                Some((ns, _)) => Ok(V::Str(sadefs::format_sql_time(ns, 6))),
                None => Err(format!("{INVALID_EXPR}: unable to parse datetime '{s}'")),
            },
            _ => Err(type_err()),
        },
        T::Keyword | T::KeywordList => match v {
            V::Str(_) => Ok(v),
            _ => Err(type_err()),
        },
        T::Text => match &v {
            V::Str(s) if s.trim().is_empty() => Err(format!(
                "{INVALID_EXPR}: no tokens found filtering on Text type search attribute {alias}"
            )),
            V::Str(_) => Ok(v),
            _ => Err(type_err()),
        },
        T::Unspecified => Err(format!(
            "{INVALID_EXPR}: unknown search attribute type Unspecified for {alias}"
        )),
    }
}

/// The Go names of the workflow statuses.
pub fn status_name(i: i64) -> Option<&'static str> {
    Some(match i {
        0 => "Unspecified",
        1 => "Running",
        2 => "Completed",
        3 => "Failed",
        4 => "Canceled",
        5 => "Terminated",
        6 => "ContinuedAsNew",
        7 => "TimedOut",
        8 => "Paused",
        _ => return None,
    })
}

/// `WorkflowExecutionStatusFromString`: the proto name or the short name.
pub fn status_from_str(s: &str) -> Option<i64> {
    if let Some(st) = WorkflowExecutionStatus::from_str_name(s) {
        return Some(st as i64);
    }
    (0..=8).find(|i| status_name(*i) == Some(s))
}

/// A value as SQL text (the store converter's `buildValueExpr`).
enum Lit {
    Str(String),
    Raw(String),
    Tuple(Vec<Lit>),
}

impl Lit {
    fn to_sql(&self) -> String {
        match self {
            Lit::Str(s) => format!("'{s}'"),
            Lit::Raw(s) => s.clone(),
            Lit::Tuple(items) => format!("({})", items.iter().map(Lit::to_sql).collect::<Vec<_>>().join(", ")),
        }
    }
}

fn sql_literal(field: &str, v: &V) -> Lit {
    match v {
        V::Str(s) if field == sadefs::EXECUTION_STATUS => Lit::Raw(status_from_str(s).unwrap_or(0).to_string()),
        V::Str(s) => Lit::Str(escape_string(s)),
        V::Int(i) => Lit::Raw(i.to_string()),
        V::Float(f) => Lit::Raw(format!("{f}")),
        V::Bool(b) => Lit::Raw(b.to_string()),
        V::List(items) => Lit::Tuple(items.iter().map(|x| sql_literal(field, x)).collect()),
    }
}

fn sql_value(field: &str, v: &V) -> String {
    sql_literal(field, v).to_sql()
}

/// The Go store's string escaping (MySQL style, applied even on SQLite).
fn escape_string(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        match c {
            '\'' => out.push_str("''"),
            '"' => out.push_str("\\\""),
            '\u{8}' => out.push_str("\\b"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out
}

fn escape_like_prefix(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c == '%' || c == '_' || c == '!' {
            out.push('!');
        }
        out.push(c);
    }
    out.push('%');
    out
}

fn fts_condition(table: &str, field: &str, values: &[String], negate: bool) -> String {
    let fts = format!("{field} : (\"{}\")", values.join("\" OR \""));
    let op = if negate { "not in" } else { "in" };
    format!("rowid {op} (select rowid from {table} where {table} = '{fts}')")
}

// ---------- durations ----------

/// `ParseDurationStr`: integer nanoseconds, a Go duration (with `d` for days), or hh:mm:ss.
pub fn parse_duration_str(s: &str) -> Result<i64, String> {
    if let Ok(n) = s.parse::<i64>() {
        return Ok(n);
    }
    if let Some(d) = go_parse_duration(&expand_days(s)) {
        return Ok(d);
    }
    parse_hhmmss(s)
}

/// Replace `<number>d` with hours, as the Go server's duration parser does.
fn expand_days(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        let start = i;
        let mut j = i;
        while j < b.len() && b[j].is_ascii_digit() {
            j += 1;
        }
        let int_digits = j - start;
        let mut k = j;
        if k < b.len() && b[k] == b'.' {
            k += 1;
            while k < b.len() && b[k].is_ascii_digit() {
                k += 1;
            }
        }
        let frac_ok = k > j + 1 || (int_digits > 0 && k >= j);
        if (int_digits > 0 || frac_ok) && k > start && k < b.len() && b[k] == b'd' {
            let num: f64 = s[start..k].parse().unwrap_or(f64::NAN);
            if num.is_nan() {
                out.push_str(&s[start..=k]);
            } else {
                out.push_str(&format!("{:.6}h", 24.0 * num));
            }
            i = k + 1;
            continue;
        }
        let ch = s[i..].chars().next().unwrap_or(' ');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Go's `time.ParseDuration`, nanoseconds.
fn go_parse_duration(s: &str) -> Option<i64> {
    let (neg, mut rest) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if rest == "0" {
        return Some(0);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total: f64 = 0.0;
    while !rest.is_empty() {
        let b = rest.as_bytes();
        let mut i = 0;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        let int_part = &rest[..i];
        let mut frac_part = "";
        if i < b.len() && b[i] == b'.' {
            let fs = i + 1;
            i += 1;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            frac_part = &rest[fs..i];
        }
        if int_part.is_empty() && frac_part.is_empty() {
            return None;
        }
        let ustart = i;
        while i < b.len() && b[i] != b'.' && !b[i].is_ascii_digit() {
            i += 1;
        }
        let unit = &rest[ustart..i];
        let mult: f64 = match unit {
            "ns" => 1.0,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            _ => return None,
        };
        let num: f64 = format!("{}.{}", if int_part.is_empty() { "0" } else { int_part }, frac_part)
            .trim_end_matches('.')
            .parse()
            .ok()?;
        total += num * mult;
        rest = &rest[i..];
    }
    if total > i64::MAX as f64 {
        return None;
    }
    Some(if neg { -(total as i64) } else { total as i64 })
}

fn parse_hhmmss(s: &str) -> Result<i64, String> {
    let mut nums = Vec::new();
    let mut rest = s;
    for i in 0..3 {
        if i > 0 {
            rest = rest.strip_prefix(':').ok_or("invalid duration")?;
        }
        let b = rest.as_bytes();
        let mut j = 0;
        if j < b.len() && (b[j] == b'+' || b[j] == b'-') {
            j += 1;
        }
        let ds = j;
        while j < b.len() && b[j].is_ascii_digit() {
            j += 1;
        }
        if j == ds {
            return Err("invalid duration".into());
        }
        nums.push(rest[..j].parse::<i64>().map_err(|_| "invalid duration")?);
        rest = &rest[j..];
    }
    let (h, m, sec) = (nums[0], nums[1], nums[2]);
    if h < 0 {
        return Err("invalid duration: hours must be a positive number".into());
    }
    if !(0..=59).contains(&m) {
        return Err("invalid duration: minutes must be from 0 to 59".into());
    }
    if !(0..=59).contains(&sec) {
        return Err("invalid duration: seconds must be from 0 to 59".into());
    }
    Ok(((h * 60 + m) * 60 + sec) * 1_000_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration_str("5"), Ok(5));
        assert_eq!(parse_duration_str("1h30m"), Ok(5_400_000_000_000));
        assert_eq!(parse_duration_str("1d"), Ok(86_400_000_000_000));
        assert_eq!(parse_duration_str("01:00:05"), Ok(3_605_000_000_000));
        assert_eq!(parse_duration_str("abc"), Err("invalid duration".into()));
        assert_eq!(
            parse_duration_str("1:75:00"),
            Err("invalid duration: minutes must be from 0 to 59".into())
        );
    }

    #[test]
    fn go_formatting() {
        assert_eq!(go_float(1.0), "1");
        assert_eq!(go_float(1.5), "1.5");
        assert_eq!(go_float(1e21), "1e+21");
        assert_eq!(go_float(1e-5), "1e-05");
        assert_eq!(go_quote("a\"b"), "\"a\\\"b\"");
    }
}
