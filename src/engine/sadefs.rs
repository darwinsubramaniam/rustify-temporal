//! Search attribute definitions, as the Go server's SQL visibility store has them: the system
//! attributes (stored as columns), the predefined `Temporal*` ones, the pre-allocated custom
//! fields (`Keyword01`, `Int01`, ...) that namespaces map their aliases to, and the conversions
//! between search attribute payloads and stored values.

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

use crate::util::{common, enums::IndexedValueType as T};

pub const NAMESPACE_DIVISION: &str = "TemporalNamespaceDivision";
pub const EXECUTION_STATUS: &str = "ExecutionStatus";
pub const EXECUTION_DURATION: &str = "ExecutionDuration";
pub const RESERVED_PREFIX: &str = "Temporal";
/// Separates keyword list items in the stored JSON, as the Go SQLite store does.
pub const KEYWORD_LIST_SEPARATOR: &str = "\u{2661}";

/// System search attributes: stored as columns of the visibility table.
pub const SYSTEM: &[(&str, T, &str)] = &[
    ("WorkflowId", T::Keyword, "workflow_id"),
    ("RunId", T::Keyword, "run_id"),
    ("WorkflowType", T::Keyword, "workflow_type_name"),
    ("StartTime", T::Datetime, "start_time"),
    ("ExecutionTime", T::Datetime, "execution_time"),
    ("CloseTime", T::Datetime, "close_time"),
    ("ExecutionStatus", T::Keyword, "status"),
    ("TaskQueue", T::Keyword, "task_queue"),
    ("HistoryLength", T::Int, "history_length"),
    ("ExecutionDuration", T::Int, "execution_duration"),
    ("StateTransitionCount", T::Int, "state_transition_count"),
    ("HistorySizeBytes", T::Int, "history_size_bytes"),
    ("ParentWorkflowId", T::Keyword, "parent_workflow_id"),
    ("ParentRunId", T::Keyword, "parent_run_id"),
    ("RootWorkflowId", T::Keyword, "root_workflow_id"),
    ("RootRunId", T::Keyword, "root_run_id"),
];

/// Predefined search attributes, kept with the custom ones in the search attribute JSON.
pub const PREDEFINED: &[(&str, T)] = &[
    ("TemporalChangeVersion", T::KeywordList),
    ("BinaryChecksums", T::KeywordList),
    ("BuildIds", T::KeywordList),
    ("BatcherNamespace", T::Keyword),
    ("BatcherUser", T::Keyword),
    ("TemporalScheduledStartTime", T::Datetime),
    ("TemporalScheduledById", T::Keyword),
    ("TemporalSchedulePaused", T::Bool),
    ("TemporalNamespaceDivision", T::Keyword),
    ("TemporalPauseInfo", T::KeywordList),
    ("TemporalReportedProblems", T::KeywordList),
    ("TemporalWorkerDeploymentVersion", T::Keyword),
    ("TemporalWorkflowVersioningBehavior", T::Keyword),
    ("TemporalWorkerDeployment", T::Keyword),
    ("TemporalUsedWorkerDeploymentVersions", T::KeywordList),
    ("TemporalExternalPayloadCount", T::Int),
    ("TemporalExternalPayloadSizeBytes", T::Int),
];

/// Fields of the SQL store that namespaces map custom search attribute aliases to.
pub const CUSTOM_FIELDS: &[(T, usize)] = &[
    (T::Bool, 3),
    (T::Int, 3),
    (T::Double, 3),
    (T::Datetime, 3),
    (T::Keyword, 10),
    (T::KeywordList, 3),
    (T::Text, 3),
];

/// The Go name of a search attribute type (`Keyword`, `KeywordList`, ...).
pub fn type_name(t: T) -> &'static str {
    match t {
        T::Unspecified => "Unspecified",
        T::Text => "Text",
        T::Keyword => "Keyword",
        T::Int => "Int",
        T::Double => "Double",
        T::Bool => "Bool",
        T::Datetime => "Datetime",
        T::KeywordList => "KeywordList",
    }
}

pub fn is_system(name: &str) -> bool {
    SYSTEM.iter().any(|(n, _, _)| *n == name)
}

pub fn is_predefined(name: &str) -> bool {
    PREDEFINED.iter().any(|(n, _)| *n == name)
}

/// Whether a user can map an alias with this name.
pub fn is_mappable(name: &str) -> bool {
    !is_system(name) && !is_predefined(name)
}

/// The custom fields of the store, by name (`Keyword01` ...).
pub fn custom_fields() -> Vec<(String, T)> {
    let mut out = Vec::new();
    for &(t, n) in CUSTOM_FIELDS {
        for i in 1..=n {
            out.push((format!("{}{i:02}", type_name(t)), t));
        }
    }
    out
}

/// Every search attribute the store knows, by field name: what `GetSearchAttributes` reports.
pub fn all_types() -> BTreeMap<String, T> {
    let mut m = BTreeMap::new();
    for (n, t, _) in SYSTEM {
        m.insert(n.to_string(), *t);
    }
    for (n, t) in PREDEFINED {
        m.insert(n.to_string(), *t);
    }
    for (n, t) in custom_fields() {
        m.insert(n, t);
    }
    m
}

/// The type of a field name (system, predefined or custom field).
pub fn field_type(name: &str) -> Option<T> {
    if let Some((_, t, _)) = SYSTEM.iter().find(|(n, _, _)| *n == name) {
        return Some(*t);
    }
    if let Some((_, t)) = PREDEFINED.iter().find(|(n, _)| *n == name) {
        return Some(*t);
    }
    custom_fields().into_iter().find(|(n, _)| n == name).map(|(_, t)| t)
}

/// The JSON key of a keyword list's case-folded copy, which queries match against.
pub fn folded_key(field: &str) -> String {
    format!("{field}__folded")
}

/// How keyword list items compare: whole items, case-insensitive (the Go SQLite store's
/// full-text tokenizer for keyword lists folds case and splits only on its separator).
pub fn fold(s: &str) -> String {
    s.to_lowercase()
}

/// The SQL expression that reads a field from the visibility table.
pub fn column_sql(field: &str) -> String {
    if let Some((_, _, col)) = SYSTEM.iter().find(|(n, _, _)| *n == field) {
        return col.to_string();
    }
    let path = format!("JSON_EXTRACT(search_attributes, '$.{field}')");
    if field_type(field) == Some(T::Datetime) {
        format!("STRFTIME('%Y-%m-%d %H:%M:%f+00:00', {path})")
    } else {
        path
    }
}

/// A namespace's custom search attributes: alias to field and back.
#[derive(Default, Clone, Debug)]
pub struct Aliases {
    pub field_to_alias: HashMap<String, String>,
    pub alias_to_field: HashMap<String, String>,
}

impl Aliases {
    pub fn new(field_to_alias: &HashMap<String, String>) -> Aliases {
        let mut a = Aliases::default();
        for (f, al) in field_to_alias {
            if al.is_empty() {
                continue;
            }
            a.field_to_alias.insert(f.clone(), al.clone());
            a.alias_to_field.insert(al.clone(), f.clone());
        }
        a
    }
}

/// Merge custom search attribute aliases (field -> alias) into a namespace's, as the Go
/// server's UpdateNamespace does: an empty alias frees the field, an alias already in use is
/// ignored, and a field already mapped can't be mapped again.
pub fn upsert_aliases(
    current: &mut HashMap<String, String>,
    upsert: HashMap<String, String>,
) -> Result<(), tonic::Status> {
    let mut result = current.clone();
    let in_use: std::collections::HashSet<&String> = current.values().collect();
    for (field, alias) in upsert {
        if alias.is_empty() {
            result.remove(&field);
        } else if in_use.contains(&alias) {
            continue;
        } else if current.contains_key(&field) {
            return Err(crate::util::invalid(
                "Custom search attribute field name already allocated.",
            ));
        } else {
            result.insert(field, alias);
        }
    }
    *current = result;
    Ok(())
}

/// Decode a search attribute payload (`json/plain`) into the JSON value the store keeps for a
/// field of type `t`; `None` when it doesn't decode as that type.
pub fn decode_for_store(p: &common::Payload, t: T) -> Option<Value> {
    let v: Value = serde_json::from_slice(&p.data).ok()?;
    match t {
        T::Keyword | T::Text => match v {
            Value::String(_) => Some(v),
            Value::Array(a) if a.len() == 1 && a[0].is_string() => Some(a[0].clone()),
            _ => None,
        },
        T::Int => match &v {
            Value::Number(n) if n.is_i64() => Some(v),
            Value::Array(a) if a.len() == 1 && a[0].is_i64() => Some(a[0].clone()),
            _ => None,
        },
        T::Double => match &v {
            Value::Number(_) => Some(v),
            Value::Array(a) if a.len() == 1 && a[0].is_number() => Some(a[0].clone()),
            _ => None,
        },
        T::Bool => match &v {
            Value::Bool(_) => Some(v),
            Value::Array(a) if a.len() == 1 && a[0].is_boolean() => Some(a[0].clone()),
            _ => None,
        },
        T::Datetime => {
            let s = match &v {
                Value::String(s) => s.clone(),
                Value::Array(a) if a.len() == 1 => a[0].as_str()?.to_string(),
                _ => return None,
            };
            let t = parse_rfc3339(&s)?;
            Some(Value::String(format_rfc3339(t.0, t.1)))
        }
        T::KeywordList => {
            let items: Vec<String> = match v {
                Value::String(s) => vec![s],
                Value::Array(a) => a
                    .into_iter()
                    .map(|x| x.as_str().map(String::from))
                    .collect::<Option<_>>()?,
                _ => return None,
            };
            Some(Value::Array(items.into_iter().map(Value::String).collect()))
        }
        T::Unspecified => None,
    }
}

/// Encode a stored value back into a search attribute payload of type `t`, the way the Go
/// store answers list requests (with the `type` metadata).
pub fn encode_from_store(v: &Value, t: T) -> common::Payload {
    let v = match (t, v) {
        (T::KeywordList, Value::String(s)) => Value::Array(
            s.split(KEYWORD_LIST_SEPARATOR)
                .map(|x| Value::String(x.into()))
                .collect(),
        ),
        (_, Value::String(s)) if s.contains(KEYWORD_LIST_SEPARATOR) => Value::Array(
            s.split(KEYWORD_LIST_SEPARATOR)
                .map(|x| Value::String(x.into()))
                .collect(),
        ),
        _ => v.clone(),
    };
    encode_value(&v, t)
}

/// A `json/plain` payload carrying `v`, with the search attribute type in its metadata.
pub fn encode_value(v: &Value, t: T) -> common::Payload {
    let mut metadata = HashMap::new();
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    metadata.insert("type".to_string(), type_name(t).as_bytes().to_vec());
    common::Payload {
        metadata,
        data: serde_json::to_vec(v).unwrap_or_default(),
        ..Default::default()
    }
}

// ---------- time ----------

/// Days since 1970-01-01 of a civil date.
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// The civil date of a day count since 1970-01-01.
pub fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Parse an RFC 3339 time (as Go's `time.RFC3339Nano` layout accepts it) into Unix
/// nanoseconds and the zone offset in seconds.
pub fn parse_rfc3339(s: &str) -> Option<(i128, i64)> {
    let b = s.as_bytes();
    let num = |from: usize, len: usize| -> Option<i64> {
        let part = b.get(from..from + len)?;
        if !part.iter().all(|c| c.is_ascii_digit()) {
            return None;
        }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d, h, mi, se) = (
        num(0, 4)?,
        num(5, 2)?,
        num(8, 2)?,
        num(11, 2)?,
        num(14, 2)?,
        num(17, 2)?,
    );
    if !(1..=12).contains(&mo) || d < 1 || d > days_in_month(y, mo) || h > 23 || mi > 59 || se > 59 {
        return None;
    }
    let mut i = 19;
    let mut frac: i128 = 0;
    if b.get(i) == Some(&b'.') || b.get(i) == Some(&b',') {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        let digits = &s[start..i];
        if digits.is_empty() {
            return None;
        }
        let mut ns = String::from(&digits[..digits.len().min(9)]);
        while ns.len() < 9 {
            ns.push('0');
        }
        frac = ns.parse().ok()?;
    }
    let offset = match b.get(i)? {
        b'Z' if i + 1 == b.len() => 0,
        b'+' | b'-' if i + 6 == b.len() && b[i + 3] == b':' => {
            let (oh, om) = (num(i + 1, 2)?, num(i + 4, 2)?);
            if oh > 23 || om > 59 {
                return None;
            }
            let o = oh * 3600 + om * 60;
            if b[i] == b'-' { -o } else { o }
        }
        _ => return None,
    };
    let secs = days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + se - offset;
    Some((secs as i128 * 1_000_000_000 + frac, offset))
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn split_nanos(ns: i128, offset: i64) -> (i64, i64, i64, i64, i64, i64, i64) {
    let secs = ns.div_euclid(1_000_000_000) as i64 + offset;
    let frac = ns.rem_euclid(1_000_000_000) as i64;
    let (y, m, d) = civil_from_days(secs.div_euclid(86400));
    let sod = secs.rem_euclid(86400);
    (y, m, d, sod / 3600, sod % 3600 / 60, sod % 60, frac)
}

/// Fraction digits like Go's `.999999999` layouts: up to `digits`, trailing zeros dropped.
fn frac_str(frac: i64, digits: usize) -> String {
    let s = format!("{frac:09}");
    let s = s[..digits].trim_end_matches('0');
    if s.is_empty() { String::new() } else { format!(".{s}") }
}

fn zone_str(offset: i64, z: bool) -> String {
    if offset == 0 && z {
        return "Z".into();
    }
    let sign = if offset < 0 { '-' } else { '+' };
    let o = offset.abs();
    format!("{sign}{:02}:{:02}", o / 3600, o % 3600 / 60)
}

/// Go's `time.RFC3339Nano` format.
pub fn format_rfc3339(ns: i128, offset: i64) -> String {
    let (y, m, d, h, mi, s, f) = split_nanos(ns, offset);
    format!(
        "{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}{}{}",
        frac_str(f, 9),
        zone_str(offset, true)
    )
}

/// The SQL store's timestamp text (`2006-01-02 15:04:05.999999999-07:00`, UTC), as the Go
/// SQLite driver writes it; `digits` limits the fraction (6 for query values).
pub fn format_sql_time(ns: i128, digits: usize) -> String {
    let (y, m, d, h, mi, s, f) = split_nanos(ns, 0);
    format!(
        "{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}{}+00:00",
        frac_str(f, digits)
    )
}

/// Upper bound of close times: what open runs sort as.
pub const MAX_SQL_TIME: &str = "9999-12-31 23:59:59+00:00";

/// Parse a stored SQL timestamp back into Unix milliseconds.
pub fn parse_sql_time_ms(s: &str) -> Option<i64> {
    let iso = s.replacen(' ', "T", 1);
    parse_rfc3339(&iso).map(|(ns, _)| (ns / 1_000_000) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_round_trip() {
        let (ns, off) = parse_rfc3339("2024-02-29T12:34:56.789Z").unwrap();
        assert_eq!(off, 0);
        assert_eq!(format_rfc3339(ns, 0), "2024-02-29T12:34:56.789Z");
        assert_eq!(format_sql_time(ns, 6), "2024-02-29 12:34:56.789+00:00");
        let (ns2, off2) = parse_rfc3339("2024-02-29T14:34:56.789+02:00").unwrap();
        assert_eq!(ns, ns2);
        assert_eq!(format_rfc3339(ns2, off2), "2024-02-29T14:34:56.789+02:00");
        assert!(parse_rfc3339("2024-02-30T00:00:00Z").is_none());
        assert!(parse_rfc3339("2024-01-01 00:00:00Z").is_none());
        assert_eq!(parse_sql_time_ms("1970-01-01 00:00:01.5+00:00"), Some(1500));
    }

    #[test]
    fn knows_the_fields() {
        let all = all_types();
        assert_eq!(all.len(), 61);
        assert_eq!(field_type("Keyword10"), Some(T::Keyword));
        assert_eq!(column_sql("ExecutionStatus"), "status");
        assert!(column_sql("Datetime01").starts_with("STRFTIME"));
    }
}
