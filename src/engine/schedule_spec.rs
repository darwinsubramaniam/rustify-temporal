//! Schedule specs, as the Go server's scheduler reads them (service/worker/scheduler spec.go and
//! calendar.go): calendar, cron-string and interval specs turned into one canonical form, the
//! next matching time after any instant (time zones, DST, exclusions, start and end times), and
//! the deterministic jitter (farmhash of the time and a per-schedule seed).
//!
//! Times are nanoseconds since the Unix epoch.

use crate::proto::temporal::api::schedule::v1 as sched_pb;

pub type Nanos = i64;
pub const SEC: Nanos = 1_000_000_000;

const MIN_CALENDAR_YEAR: i32 = 2000;
const MAX_CALENDAR_YEAR: i32 = 2100;
const MAX_COMMENT_LEN: usize = 200;

const MONTHS: [&str; 12] = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
];
const DOWS: [&str; 7] = [
    "sunday",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
];

pub fn ts_ns(t: &Option<prost_types::Timestamp>) -> Nanos {
    match t {
        None => 0,
        Some(t) => (t.seconds as i128 * SEC as i128 + t.nanos as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64,
    }
}

pub fn ns_ts(ns: Nanos) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: ns.div_euclid(SEC),
        nanos: ns.rem_euclid(SEC) as i32,
    }
}

pub fn dur_ns(d: &Option<prost_types::Duration>) -> Nanos {
    match d {
        None => 0,
        Some(d) => (d.seconds as i128 * SEC as i128 + d.nanos as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64,
    }
}

pub fn ns_dur(ns: Nanos) -> prost_types::Duration {
    prost_types::Duration {
        seconds: ns / SEC,
        nanos: (ns % SEC) as i32,
    }
}

// ---------- civil time ----------

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i32, i32, i32) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    ((if m <= 2 { y + 1 } else { y }) as i32, m as i32, d as i32)
}

fn is_leap(y: i32) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}

fn days_in_month(m: i32, y: i32) -> i32 {
    match m {
        2 if is_leap(y) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Local wall-clock fields of an instant.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Civil {
    pub y: i32,
    pub mo: i32,
    pub d: i32,
    pub h: i32,
    pub mi: i32,
    pub s: i32,
    pub wd: i32,
}

/// A time zone, looked up like Go's time.LoadLocation.
#[derive(Clone, Debug)]
pub struct Tz(jiff::tz::TimeZone);

impl Tz {
    pub fn utc() -> Tz {
        Tz(jiff::tz::TimeZone::UTC)
    }

    fn load(name: &str, data: &[u8]) -> Result<Tz, String> {
        if !data.is_empty() {
            return jiff::tz::TimeZone::tzif(name, data)
                .map(Tz)
                .map_err(|_| "malformed time zone information".into());
        }
        match name {
            "" | "UTC" => Ok(Tz::utc()),
            "Local" => Ok(Tz(jiff::tz::TimeZone::system())),
            _ if name.contains("..") || name.starts_with('/') || name.starts_with('\\') => {
                Err("time: invalid location name".into())
            }
            _ => jiff::tz::TimeZone::get(name)
                .map(Tz)
                .map_err(|_| format!("unknown time zone {name}")),
        }
    }

    fn offset(&self, unix: i64) -> i64 {
        match jiff::Timestamp::from_second(unix) {
            Ok(t) => self.0.to_offset(t).seconds() as i64,
            Err(_) => 0,
        }
    }

    pub fn civil(&self, unix: i64) -> Civil {
        let local = unix + self.offset(unix);
        let days = local.div_euclid(86400);
        let secs = local.rem_euclid(86400);
        let (y, mo, d) = civil_from_days(days);
        Civil {
            y,
            mo,
            d,
            h: (secs / 3600) as i32,
            mi: (secs / 60 % 60) as i32,
            s: (secs % 60) as i32,
            wd: (days + 4).rem_euclid(7) as i32,
        }
    }

    /// Go's time.Date: the instant of a wall-clock time (fields may overflow; a time skipped
    /// by DST resolves with the offset before the gap, a repeated time to its first occurrence).
    pub fn date(&self, y: i32, mo: i32, d: i32, h: i32, mi: i32, s: i32) -> i64 {
        let local = (days_from_civil(y as i64, mo as i64, 1) + d as i64 - 1) * 86400
            + h as i64 * 3600
            + mi as i64 * 60
            + s as i64;
        let o1 = self.offset(local);
        let utc = local - o1;
        let o2 = self.offset(utc);
        if o2 != o1 { local - o2 } else { utc }
    }
}

// ---------- ranges ----------

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Int,
    Year,
    Month,
    Dow,
}

fn range(start: i32, end: i32, step: i32) -> sched_pb::Range {
    sched_pb::Range { start, end, step }
}

fn parse_value(s: &str, min: i32, max: i32, mode: Mode) -> Result<i32, ()> {
    let names: &[&str] = match mode {
        Mode::Month if s.len() >= 3 => &MONTHS,
        Mode::Dow if s.len() >= 2 => &DOWS,
        _ => &[],
    };
    let lower = s.to_lowercase();
    for (i, n) in names.iter().enumerate() {
        if n.starts_with(&lower) {
            let v = if mode == Mode::Month { i as i32 + 1 } else { i as i32 };
            return if v < min || v > max { Err(()) } else { Ok(v) };
        }
    }
    let v = go_atoi(s)?;
    if v < min as i64 || v > max as i64 {
        return Err(());
    }
    Ok(v as i32)
}

/// strconv.Atoi: optional sign, decimal digits only.
fn go_atoi(s: &str) -> Result<i64, ()> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    s.parse::<i64>().map_err(|_| ())
}

fn atoi_error(s: &str) -> String {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        format!("strconv.Atoi: parsing {s:?}: value out of range")
    } else {
        format!("strconv.Atoi: parsing {s:?}: invalid syntax")
    }
}

fn make_range(s: &str, field: &str, def: &str, min: i32, max: i32, mode: Mode) -> Result<Vec<sched_pb::Range>, String> {
    let mut s = s.trim();
    if s.is_empty() {
        s = def;
    }
    if s == "*" && mode == Mode::Year {
        return Ok(vec![]);
    }
    let mut out = vec![];
    for part in s.split(',') {
        let mut part = part;
        let mut step = 1;
        let mut has_step = false;
        let slashes = part.matches('/').count();
        if slashes > 1 {
            return Err(format!("{field} has too many slashes"));
        }
        if slashes == 1 {
            let (a, b) = part.split_once('/').unwrap_or_default();
            if b.is_empty() {
                return Err(format!("{field} missing step value"));
            }
            part = a;
            let v = go_atoi(b).map_err(|_| atoi_error(b))?;
            if v < 1 {
                return Err(format!("{field} has invalid Step"));
            }
            step = v.min(i32::MAX as i64) as i32;
            has_step = true;
        }
        let (mut start, mut end) = (min, max);
        if part != "*" {
            if part.contains('-') {
                if part.matches('-').count() > 1 {
                    return Err(format!("{field} has too many dashes"));
                }
                let (a, b) = part.split_once('-').unwrap_or_default();
                start = parse_value(a, min, max, mode)
                    .map_err(|_| format!("{field} Start is not in range [{min}-{max}]"))?;
                end = parse_value(b, start, max, mode)
                    .map_err(|_| format!("{field} End is before Start or not in range [{min}-{max}]"))?;
            } else {
                start =
                    parse_value(part, min, max, mode).map_err(|_| format!("{field} is not in range [{min}-{max}]"))?;
                if !has_step {
                    end = start;
                }
            }
        }
        if mode == Mode::Dow && end == 7 {
            if (7 - start) % step == 0 && (step > 1 || step == 1 && start > 1) {
                out.push(range(0, 0, 0));
                if start == 7 {
                    continue;
                }
            }
            end = 6;
        }
        if start == end {
            end = 0;
        }
        if step == 1 {
            step = 0;
        }
        out.push(range(start, end, step));
    }
    Ok(out)
}

fn calendar_to_structured(c: &sched_pb::CalendarSpec) -> Result<sched_pb::StructuredCalendarSpec, String> {
    let mut errs = vec![];
    let mut mk = |s: &str, field: &str, def: &str, min: i32, max: i32, mode: Mode| match make_range(
        s, field, def, min, max, mode,
    ) {
        Ok(r) => r,
        Err(e) => {
            errs.push(e);
            vec![]
        }
    };
    let ss = sched_pb::StructuredCalendarSpec {
        second: mk(&c.second, "Second", "0", 0, 59, Mode::Int),
        minute: mk(&c.minute, "Minute", "0", 0, 59, Mode::Int),
        hour: mk(&c.hour, "Hour", "0", 0, 23, Mode::Int),
        day_of_week: mk(&c.day_of_week, "DayOfWeek", "*", 0, 7, Mode::Dow),
        day_of_month: mk(&c.day_of_month, "DayOfMonth", "*", 1, 31, Mode::Int),
        month: mk(&c.month, "Month", "*", 1, 12, Mode::Month),
        year: mk(&c.year, "Year", "*", MIN_CALENDAR_YEAR, MAX_CALENDAR_YEAR, Mode::Year),
        comment: c.comment.clone(),
    };
    if !errs.is_empty() {
        return Err(errs.join(", "));
    }
    Ok(ss)
}

/// Go's timestamp.ParseDuration: time.ParseDuration plus a "d" (days) unit.
fn parse_duration(s: &str) -> Result<Nanos, String> {
    let orig = s;
    let bad = || format!("time: invalid duration {orig:?}");
    let (neg, mut rest) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if rest == "0" {
        return Ok(0);
    }
    if rest.is_empty() {
        return Err(bad());
    }
    let mut total: f64 = 0.0;
    while !rest.is_empty() {
        let num_end = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let num = &rest[..num_end];
        if num.is_empty() || num == "." {
            return Err(bad());
        }
        let v: f64 = num.parse().map_err(|_| bad())?;
        rest = &rest[num_end..];
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];
        let mult: f64 = match unit {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            "d" => 86400e9,
            "" => return Err(format!("time: missing unit in duration {orig:?}")),
            _ => return Err(format!("time: unknown unit {unit:?} in duration {orig:?}")),
        };
        total += v * mult;
    }
    if total > i64::MAX as f64 {
        return Err(bad());
    }
    Ok(if neg { -(total as i64) } else { total as i64 })
}

fn parse_cron_interval(c: &str) -> Result<sched_pb::IntervalSpec, String> {
    let Some((_, iv)) = c.split_once(' ') else {
        return Err("CronString does not have interval after @every".into());
    };
    let (iv, phase) = iv.split_once('/').unwrap_or((iv, ""));
    let interval = parse_duration(iv)?;
    let phase = if phase.is_empty() {
        None
    } else {
        Some(ns_dur(parse_duration(phase)?))
    };
    Ok(sched_pb::IntervalSpec {
        interval: Some(ns_dur(interval)),
        phase,
    })
}

type CronParts = (
    Option<sched_pb::StructuredCalendarSpec>,
    Option<sched_pb::IntervalSpec>,
    String,
);

fn parse_cron(c: &str) -> Result<CronParts, String> {
    let mut c = c.trim();
    let mut tz = String::new();
    if c.starts_with("TZ=") || c.starts_with("CRON_TZ=") {
        let Some((t, rest)) = c.split_once(' ') else {
            return Err("CronString has time zone but missing fields".into());
        };
        c = rest;
        tz = t.split_once('=').map(|x| x.1).unwrap_or_default().to_string();
    }
    let (body, comment) = c.split_once('#').unwrap_or((c, ""));
    let body = body.trim();
    let comment = comment.trim();
    if body.starts_with("@every") {
        return Ok((None, Some(parse_cron_interval(body)?), String::new()));
    }
    let body = match body {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * 0",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        b => b,
    };
    let toks: Vec<&str> = body.split_whitespace().collect();
    let mut cal = sched_pb::CalendarSpec {
        comment: comment.to_string(),
        ..Default::default()
    };
    let s = |i: usize| toks[i].to_string();
    match toks.len() {
        5 => {
            (cal.minute, cal.hour, cal.day_of_month, cal.month, cal.day_of_week) = (s(0), s(1), s(2), s(3), s(4));
        }
        6 => {
            (
                cal.minute,
                cal.hour,
                cal.day_of_month,
                cal.month,
                cal.day_of_week,
                cal.year,
            ) = (s(0), s(1), s(2), s(3), s(4), s(5));
        }
        7 => {
            (
                cal.second,
                cal.minute,
                cal.hour,
                cal.day_of_month,
                cal.month,
                cal.day_of_week,
                cal.year,
            ) = (s(0), s(1), s(2), s(3), s(4), s(5), s(6));
        }
        _ => return Err("CronString does not have 5-7 fields".into()),
    }
    Ok((Some(calendar_to_structured(&cal)?), None, tz))
}

fn validate_structured(c: &sched_pb::StructuredCalendarSpec) -> Result<(), String> {
    let mut errs = vec![];
    let mut check = |rs: &[sched_pb::Range], field: &str, min: i32, max: i32| {
        for r in rs {
            if r.start < min || r.start > max {
                errs.push(format!("{field} Start is not in range [{min}-{max}]"));
            }
            if r.end != 0 && (r.end < r.start || r.end > max) {
                errs.push(format!("{field} End is before Start or not in range [{min}-{max}]"));
            }
            if r.step < 0 {
                errs.push(format!("{field} has invalid Step"));
            }
        }
    };
    check(&c.second, "Second", 0, 59);
    check(&c.minute, "Minute", 0, 59);
    check(&c.hour, "Hour", 0, 23);
    check(&c.day_of_month, "DayOfMonth", 1, 31);
    check(&c.month, "Month", 1, 12);
    check(&c.year, "Year", MIN_CALENDAR_YEAR, MAX_CALENDAR_YEAR);
    check(&c.day_of_week, "DayOfWeek", 0, 6);
    if c.comment.len() > MAX_COMMENT_LEN {
        errs.push("comment is too long".into());
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(format!("invalid calendar spec: {}", errs.join(", ")))
    }
}

fn validate_interval(i: &sched_pb::IntervalSpec) -> Result<(), String> {
    let (iv, phase) = (dur_ns(&i.interval), dur_ns(&i.phase));
    if iv < SEC {
        Err("interval is too small".into())
    } else if phase < 0 {
        Err("phase is negative".into())
    } else if phase >= iv {
        Err("phase cannot be greater than Interval".into())
    } else {
        Ok(())
    }
}

/// Go's canonicalizeSpec: calendars and cron strings become structured calendars and
/// intervals, then everything is validated.
fn canonicalize(spec: &sched_pb::ScheduleSpec) -> Result<sched_pb::ScheduleSpec, String> {
    let mut spec = spec.clone();
    for c in std::mem::take(&mut spec.calendar) {
        let s = calendar_to_structured(&c)?;
        spec.structured_calendar.push(s);
    }
    for c in std::mem::take(&mut spec.exclude_calendar) {
        let s = calendar_to_structured(&c)?;
        spec.exclude_structured_calendar.push(s);
    }
    let mut cron_tz: Option<String> = None;
    for cs in std::mem::take(&mut spec.cron_string) {
        let (cal, iv, tz) = parse_cron(&cs)?;
        if cron_tz.as_ref().is_some_and(|t| *t != tz) {
            return Err("conflicting timezone names".into());
        }
        cron_tz = Some(tz);
        if let Some(c) = cal {
            spec.structured_calendar.push(c);
        }
        if let Some(i) = iv {
            spec.interval.push(i);
        }
    }
    if let Some(tz) = cron_tz.filter(|t| !t.is_empty()) {
        if !spec.timezone_name.is_empty() && spec.timezone_name != tz || !spec.timezone_data.is_empty() {
            return Err("conflicting timezone names".into());
        } else if spec.timezone_name.is_empty() {
            spec.timezone_name = tz;
        }
    }
    for c in &spec.structured_calendar {
        validate_structured(c)?;
    }
    for i in &spec.interval {
        validate_interval(i)?;
    }
    Ok(spec)
}

/// Go's CleanSpec: fill in range defaults for display.
pub fn clean_spec(spec: &mut sched_pb::ScheduleSpec) {
    fn clean(rs: &mut [sched_pb::Range]) {
        for r in rs {
            if r.end < r.start {
                r.end = r.start;
            }
            if r.step == 0 {
                r.step = 1;
            }
        }
    }
    for c in spec
        .structured_calendar
        .iter_mut()
        .chain(spec.exclude_structured_calendar.iter_mut())
    {
        clean(&mut c.second);
        clean(&mut c.minute);
        clean(&mut c.hour);
        clean(&mut c.day_of_month);
        clean(&mut c.month);
        clean(&mut c.year);
        clean(&mut c.day_of_week);
    }
}

// ---------- compiled calendars ----------

#[derive(Clone, Debug)]
struct Calendar {
    year: Option<Vec<i32>>,
    month: u64,
    dom: u64,
    dow: u64,
    hour: u64,
    minute: u64,
    second: u64,
}

fn each(ranges: &[sched_pb::Range], mut f: impl FnMut(i32)) {
    for r in ranges {
        let step = if r.step == 0 { 1 } else { r.step.max(1) };
        let end = r.end.max(r.start);
        let mut v = r.start;
        while v <= end {
            f(v);
            v = v.saturating_add(step);
            if v == i32::MAX {
                break;
            }
        }
    }
}

fn bits(ranges: &[sched_pb::Range]) -> u64 {
    let mut b = 0u64;
    each(ranges, |v| {
        if (0..64).contains(&v) {
            b |= 1 << v
        }
    });
    b
}

fn has(b: u64, v: i32) -> bool {
    (0..64).contains(&v) && b & (1 << v) != 0
}

impl Calendar {
    fn new(c: &sched_pb::StructuredCalendarSpec) -> Calendar {
        let year = if c.year.is_empty() {
            None
        } else {
            let mut v = vec![];
            each(&c.year, |y| v.push(y));
            Some(v)
        };
        Calendar {
            year,
            month: bits(&c.month),
            dom: bits(&c.day_of_month),
            dow: bits(&c.day_of_week),
            hour: bits(&c.hour),
            minute: bits(&c.minute),
            second: bits(&c.second),
        }
    }

    fn year_ok(&self, y: i32) -> bool {
        self.year.as_ref().is_none_or(|v| v.contains(&y))
    }

    fn matches(&self, tz: &Tz, unix: i64) -> bool {
        let c = tz.civil(unix);
        self.year_ok(c.y)
            && has(self.month, c.mo)
            && has(self.dom, c.d)
            && has(self.dow, c.wd)
            && has(self.hour, c.h)
            && has(self.minute, c.mi)
            && has(self.second, c.s)
    }

    /// The first matching second after `unix` (Go's compiledCalendar.next), or None.
    fn next(&self, tz: &Tz, unix: i64) -> Option<i64> {
        let c = tz.civil(unix);
        let (mut y, mut mo, mut d, mut h, mut m, mut s) = (c.y, c.mo, c.d, c.h, c.mi, c.s);
        let mut dst = 0i64;
        if tz.civil(unix - 3600).h == h {
            dst = 3600;
        }
        s += 1;
        'outer: loop {
            if s >= 60 {
                m += 1;
                s = 0;
            }
            if m >= 60 {
                let prev = tz.date(y, mo, d, h, 0, 0);
                h += 1;
                m = 0;
                let next = tz.date(y, mo, d, h, 0, 0);
                if dst == 0 && next - prev > 3600 {
                    h -= 1;
                    dst = 3600;
                } else {
                    dst = 0;
                }
            }
            if h >= 24 {
                d += 1;
                h = 0;
            }
            if d > days_in_month(mo, y) {
                mo += 1;
                d = 1;
            }
            if mo > 12 {
                y += 1;
                mo = 1;
            }
            if y > MAX_CALENDAR_YEAR {
                return None;
            }
            if !self.year_ok(y) {
                (y, mo, d, h, m, s) = (y + 1, 1, 1, 0, 0, 0);
                dst = 0;
                continue 'outer;
            }
            while !has(self.month, mo) {
                (mo, d, h, m, s) = (mo + 1, 1, 0, 0, 0);
                dst = 0;
                if mo > 12 {
                    continue 'outer;
                }
            }
            while !has(self.dom, d) || !has(self.dow, tz.civil(tz.date(y, mo, d, h, m, s)).wd) {
                (d, h, m, s) = (d + 1, 0, 0, 0);
                dst = 0;
                if d > days_in_month(mo, y) {
                    continue 'outer;
                }
            }
            while !has(self.hour, h) {
                (h, m, s) = (h + 1, 0, 0);
                dst = 0;
                if h >= 24 {
                    continue 'outer;
                }
            }
            while !has(self.minute, m) {
                (m, s) = (m + 1, 0);
                if m >= 60 {
                    continue 'outer;
                }
            }
            while !has(self.second, s) {
                s += 1;
                if s >= 60 {
                    continue 'outer;
                }
            }
            let t = tz.date(y, mo, d, h, m, s);
            if tz.civil(t).h != h {
                (h, m, s) = (h + 1, 0, 0);
                continue 'outer;
            }
            return Some(t + dst);
        }
    }
}

// ---------- jitter ----------

const C1: u32 = 0xcc9e2d51;
const C2: u32 = 0x1b873593;

fn fmix(mut h: u32) -> u32 {
    h ^= h >> 16;
    h = h.wrapping_mul(0x85ebca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2ae35);
    h ^ (h >> 16)
}

fn mur(a: u32, h: u32) -> u32 {
    let a = a.wrapping_mul(C1).rotate_right(17).wrapping_mul(C2);
    let h = (h ^ a).rotate_right(19);
    h.wrapping_mul(5).wrapping_add(0xe6546b64)
}

fn le32(s: &[u8], i: usize) -> u32 {
    u32::from_le_bytes([s[i], s[i + 1], s[i + 2], s[i + 3]])
}

/// farmhash Fingerprint32 (go-farm's Hash32), which the Go scheduler hashes jitter with.
pub fn fingerprint32(s: &[u8]) -> u32 {
    let n = s.len();
    if n <= 4 {
        let (mut b, mut c) = (0u32, 9u32);
        for &x in s {
            b = b.wrapping_mul(C1).wrapping_add(x as i8 as i32 as u32);
            c ^= b;
        }
        return fmix(mur(b, mur(n as u32, c)));
    }
    if n <= 12 {
        let mut a = n as u32;
        let mut b = (n * 5) as u32;
        let mut c = 9u32;
        let d = b;
        a = a.wrapping_add(le32(s, 0));
        b = b.wrapping_add(le32(s, n - 4));
        c = c.wrapping_add(le32(s, (n >> 1) & 4));
        return fmix(mur(c, mur(b, mur(a, d))));
    }
    if n <= 24 {
        let a = le32(s, (n >> 1) - 4);
        let b = le32(s, 4);
        let c = le32(s, n - 8);
        let d = le32(s, n >> 1);
        let e = le32(s, 0);
        let f = le32(s, n - 4);
        let mut h = d.wrapping_mul(C1).wrapping_add(n as u32);
        let mut a = a.rotate_right(12).wrapping_add(f);
        h = mur(c, h).wrapping_add(a);
        a = a.rotate_right(3).wrapping_add(c);
        h = mur(e, h).wrapping_add(a);
        a = a.wrapping_add(f).rotate_right(12).wrapping_add(d);
        h = mur(b, h).wrapping_add(a);
        return fmix(h);
    }
    let mix = |x: u32| x.wrapping_mul(C1).rotate_right(17).wrapping_mul(C2);
    let step = |x: u32| x.rotate_right(19).wrapping_mul(5).wrapping_add(0xe6546b64);
    let mut h = n as u32;
    let mut g = C1.wrapping_mul(n as u32);
    let mut f = g;
    let a0 = mix(le32(s, n - 4));
    let a1 = mix(le32(s, n - 8));
    let a2 = mix(le32(s, n - 16));
    let a3 = mix(le32(s, n - 12));
    let a4 = mix(le32(s, n - 20));
    h = step(h ^ a0);
    h = step(h ^ a2);
    g = step(g ^ a1);
    g = step(g ^ a3);
    f = f.wrapping_add(a4).rotate_right(19).wrapping_add(113);
    let mut s = s;
    while s.len() > 20 {
        let (a, b, c, d, e) = (le32(s, 0), le32(s, 4), le32(s, 8), le32(s, 12), le32(s, 16));
        h = h.wrapping_add(a);
        g = g.wrapping_add(b);
        f = f.wrapping_add(c);
        h = mur(d, h).wrapping_add(e);
        g = mur(c, g).wrapping_add(a);
        f = mur(b.wrapping_add(e.wrapping_mul(C1)), f).wrapping_add(d);
        f = f.wrapping_add(g);
        g = g.wrapping_add(f);
        s = &s[20..];
    }
    g = g.rotate_right(11).wrapping_mul(C1);
    g = g.rotate_right(17).wrapping_mul(C1);
    f = f.rotate_right(11).wrapping_mul(C1);
    f = f.rotate_right(17).wrapping_mul(C1);
    h = step(h.wrapping_add(g));
    h = h.rotate_right(17).wrapping_mul(C1);
    h = step(h.wrapping_add(f));
    h.rotate_right(17).wrapping_mul(C1)
}

/// Go's time.MarshalBinary for a UTC time.
fn go_time_binary(ns: Nanos) -> Vec<u8> {
    let secs = ns.div_euclid(SEC) + 62_135_596_800;
    let nsec = ns.rem_euclid(SEC) as i32;
    let mut b = vec![1u8];
    b.extend_from_slice(&secs.to_be_bytes());
    b.extend_from_slice(&nsec.to_be_bytes());
    b.extend_from_slice(&(-1i16).to_be_bytes());
    b
}

// ---------- compiled spec ----------

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct NextTime {
    pub nominal: Nanos,
    /// 0 when there is no further time.
    pub next: Nanos,
    /// The search gave up after [`MAX_SPEC_ITERATIONS`] excluded times (Go's
    /// ErrComputeLimitExceeded): treated as no further time.
    pub limit_hit: bool,
}

/// How many candidate times one next-time search may try before giving up: Go's
/// SchedulerSpecMaxIterations knob. Go leaves it unlimited, but here the search runs under the
/// engine lock, so an over-excluded spec (say every second of every day excluded) must not spin
/// until the year 2100. 200,000 one-second steps cover more than two days of exclusions.
pub const MAX_SPEC_ITERATIONS: usize = 200_000;

#[derive(Clone, Debug)]
pub struct CompiledSpec {
    pub spec: sched_pb::ScheduleSpec,
    tz: Tz,
    calendars: Vec<Calendar>,
    excludes: Vec<Calendar>,
}

impl CompiledSpec {
    /// Go's NewCompiledSpec: canonicalize, load the time zone, compile calendars.
    pub fn new(spec: &sched_pb::ScheduleSpec) -> Result<CompiledSpec, String> {
        let spec = canonicalize(spec)?;
        let tz = Tz::load(&spec.timezone_name, &spec.timezone_data)?;
        Ok(CompiledSpec {
            calendars: spec.structured_calendar.iter().map(Calendar::new).collect(),
            excludes: spec.exclude_structured_calendar.iter().map(Calendar::new).collect(),
            spec,
            tz,
        })
    }

    fn raw_next(&self, after: Nanos) -> Nanos {
        let ts = after.div_euclid(SEC);
        let mut min = i64::MAX;
        for c in &self.calendars {
            if let Some(n) = c.next(&self.tz, ts) {
                min = min.min(n);
            }
        }
        for iv in &self.spec.interval {
            let interval = (dur_ns(&iv.interval) / SEC).max(1);
            let phase = (dur_ns(&iv.phase) / SEC).max(0);
            let n = ((ts - phase) / interval + 1)
                .saturating_mul(interval)
                .saturating_add(phase);
            min = min.min(n);
        }
        if min == i64::MAX { 0 } else { min.saturating_mul(SEC) }
    }

    fn excluded(&self, t: Nanos) -> bool {
        self.excludes.iter().any(|c| c.matches(&self.tz, t.div_euclid(SEC)))
    }

    /// The first time after `after` (Go's GetNextTime), with jitter from `seed`.
    pub fn next_time(&self, seed: &str, after: Nanos) -> NextTime {
        let start = ts_ns(&self.spec.start_time);
        // Saturating: a start time before 1677 (clamped to i64::MIN) means "already started".
        let mut after = after.max(start.saturating_sub(SEC));
        let end = self.spec.end_time.as_ref().map(|t| ts_ns(&Some(*t)));
        let past_end =
            |t: Nanos| end.is_some_and(|e| t > e) || Tz::utc().civil(t.div_euclid(SEC)).y > MAX_CALENDAR_YEAR;
        let mut nominal = 0;
        let mut iterations = 0;
        while nominal == 0 || self.excluded(nominal) {
            if iterations >= MAX_SPEC_ITERATIONS {
                return NextTime {
                    limit_hit: true,
                    ..Default::default()
                };
            }
            iterations += 1;
            nominal = self.raw_next(after);
            after = nominal;
            if nominal == 0 || past_end(nominal) {
                return NextTime::default();
            }
        }
        let mut max_jitter = dur_ns(&self.spec.jitter);
        let following = self.raw_next(nominal);
        if following != 0 {
            max_jitter = max_jitter.min(following.saturating_sub(nominal));
        }
        let max_jitter = max_jitter.max(0);
        let mut bin = go_time_binary(nominal);
        bin.extend_from_slice(seed.as_bytes());
        let fp = fingerprint32(&bin) as u64;
        let ms = ((max_jitter / 1_000_000) as u64).min(u32::MAX as u64);
        let jitter = ((fp * ms) >> 32) as i64 * 1_000_000;
        NextTime {
            nominal,
            next: nominal.saturating_add(jitter),
            limit_hit: false,
        }
    }
}

/// Go's validateScheduleIntervalDurations / validateScheduleTimestamps (proto validity).
pub fn check_proto_validity(spec: &sched_pb::ScheduleSpec) -> Result<(), (bool, String)> {
    let dur_ok = |d: &prost_types::Duration| {
        d.seconds.abs() <= 315_576_000_000
            && d.nanos.abs() < 1_000_000_000
            && !(d.seconds > 0 && d.nanos < 0 || d.seconds < 0 && d.nanos > 0)
    };
    for iv in &spec.interval {
        if let Some(d) = &iv.interval
            && !dur_ok(d)
        {
            return Err((true, format!("interval is not a valid duration: {}", dur_invalid(d))));
        }
        if let Some(d) = &iv.phase
            && !dur_ok(d)
        {
            return Err((true, format!("phase is not a valid duration: {}", dur_invalid(d))));
        }
    }
    for (t, name) in [(&spec.start_time, "start time"), (&spec.end_time, "end time")] {
        if let Some(t) = t
            && let Err(e) = check_timestamp(t)
        {
            return Err((false, format!("{name} is not a valid timestamp: {e}")));
        }
    }
    Ok(())
}

fn dur_invalid(d: &prost_types::Duration) -> String {
    if d.seconds.abs() > 315_576_000_000 {
        format!("{PROTO_ERR}duration ({}) exceeds +-10000 years", go_dur_proto(d))
    } else if d.nanos.abs() >= 1_000_000_000 {
        format!("{PROTO_ERR}duration ({}) has out-of-range nanos", go_dur_proto(d))
    } else {
        format!(
            "{PROTO_ERR}duration ({}) has seconds and nanos with different signs",
            go_dur_proto(d)
        )
    }
}

fn go_dur_proto(d: &prost_types::Duration) -> String {
    format!("seconds:{}  nanos:{}", d.seconds, d.nanos)
}

/// The prefix the Go protobuf library puts on its errors. (It picks a space or a non-breaking
/// space per binary build; the parity check treats both alike.)
const PROTO_ERR: &str = "proto: ";

/// timestamppb CheckValid.
pub fn check_timestamp(t: &prost_types::Timestamp) -> Result<(), String> {
    const MIN: i64 = -62_135_596_800;
    const MAX: i64 = 253_402_300_799;
    let show = || {
        if t.seconds == 0 && t.nanos == 0 {
            String::new()
        } else if t.nanos == 0 {
            format!("seconds:{}", t.seconds)
        } else if t.seconds == 0 {
            format!("nanos:{}", t.nanos)
        } else {
            format!("seconds:{}  nanos:{}", t.seconds, t.nanos)
        }
    };
    if t.seconds < MIN {
        Err(format!("{PROTO_ERR}timestamp ({}) before 0001-01-01", show()))
    } else if t.seconds > MAX {
        Err(format!("{PROTO_ERR}timestamp ({}) after 9999-12-31", show()))
    } else if t.nanos < 0 || t.nanos >= 1_000_000_000 {
        Err(format!("{PROTO_ERR}timestamp ({}) has out-of-range nanos", show()))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(y: i32, mo: i32, d: i32, h: i32, mi: i32, s: i32) -> Nanos {
        Tz::utc().date(y, mo, d, h, mi, s) * SEC
    }

    #[test]
    fn farmhash_matches_go() {
        // Values from go-farm's Fingerprint32.
        assert_eq!(fingerprint32(b""), 0xdc56d17a);
        assert_eq!(fingerprint32(b"a"), 0x3c973d4d);
        assert_eq!(fingerprint32(b"hello world"), 0x19a7581a);
        assert_eq!(fingerprint32(b"0123456789abcdefghij"), 0x52978a55);
        assert_eq!(
            fingerprint32(b"The quick brown fox jumps over the lazy dog"),
            0xec998320
        );
        let mut b = go_time_binary(1_700_000_000 * SEC);
        b.extend_from_slice(b"nsid-sched");
        assert_eq!(fingerprint32(&b), 0xfd2d097e);
    }

    #[test]
    fn cron_and_calendar() {
        let spec = sched_pb::ScheduleSpec {
            cron_string: vec!["*/15 * * * *".into()],
            ..Default::default()
        };
        let c = CompiledSpec::new(&spec).unwrap();
        let n = c.next_time("", at(2024, 1, 1, 0, 7, 0));
        assert_eq!(n.next, at(2024, 1, 1, 0, 15, 0));
        let spec = sched_pb::ScheduleSpec {
            calendar: vec![sched_pb::CalendarSpec {
                hour: "9".into(),
                day_of_week: "mon-fri".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let c = CompiledSpec::new(&spec).unwrap();
        // 2024-01-06 is a Saturday.
        assert_eq!(c.next_time("", at(2024, 1, 6, 0, 0, 0)).next, at(2024, 1, 8, 9, 0, 0));
    }

    #[test]
    fn interval_with_phase() {
        let spec = sched_pb::ScheduleSpec {
            interval: vec![sched_pb::IntervalSpec {
                interval: Some(ns_dur(3600 * SEC)),
                phase: Some(ns_dur(60 * SEC)),
            }],
            ..Default::default()
        };
        let c = CompiledSpec::new(&spec).unwrap();
        assert_eq!(c.next_time("", at(2024, 1, 1, 0, 30, 0)).next, at(2024, 1, 1, 1, 1, 0));
    }

    #[test]
    fn dst_gap_and_repeat() {
        let spec = sched_pb::ScheduleSpec {
            calendar: vec![sched_pb::CalendarSpec {
                hour: "*".into(),
                minute: "30".into(),
                ..Default::default()
            }],
            timezone_name: "America/New_York".into(),
            ..Default::default()
        };
        let c = CompiledSpec::new(&spec).unwrap();
        // 2024-03-10 02:30 doesn't exist in New York: 01:30 EST (06:30Z) then 03:30 EDT (07:30Z).
        assert_eq!(
            c.next_time("", at(2024, 3, 10, 6, 30, 0)).next,
            at(2024, 3, 10, 7, 30, 0)
        );
        // 2024-11-03 01:30 happens twice: 05:30Z (EDT) and 06:30Z (EST).
        assert_eq!(
            c.next_time("", at(2024, 11, 3, 5, 30, 0)).next,
            at(2024, 11, 3, 6, 30, 0)
        );
    }

    #[test]
    fn over_excluded_spec_gives_up() {
        let spec = sched_pb::ScheduleSpec {
            interval: vec![sched_pb::IntervalSpec {
                interval: Some(ns_dur(SEC)),
                phase: None,
            }],
            exclude_calendar: vec![sched_pb::CalendarSpec {
                second: "*".into(),
                minute: "*".into(),
                hour: "*".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let c = CompiledSpec::new(&spec).unwrap();
        let t0 = std::time::Instant::now();
        let n = c.next_time("seed", at(2026, 1, 1, 0, 0, 0));
        assert!(n.limit_hit && n.next == 0, "{n:?}");
        assert!(t0.elapsed() < std::time::Duration::from_secs(5), "{:?}", t0.elapsed());
        // Weekend exclusions on a 1s interval still resolve within the budget.
        let spec = sched_pb::ScheduleSpec {
            exclude_calendar: vec![sched_pb::CalendarSpec {
                second: "*".into(),
                minute: "*".into(),
                hour: "*".into(),
                day_of_week: "sat,sun".into(),
                ..Default::default()
            }],
            ..spec
        };
        let c = CompiledSpec::new(&spec).unwrap();
        // 2024-01-06 00:00 is a Saturday: the next time is Monday 00:00.
        assert_eq!(c.next_time("", at(2024, 1, 6, 0, 0, 0)).next, at(2024, 1, 8, 0, 0, 0));
    }

    #[test]
    fn ancient_times_do_not_overflow() {
        let spec = sched_pb::ScheduleSpec {
            interval: vec![sched_pb::IntervalSpec {
                interval: Some(ns_dur(3600 * SEC)),
                phase: None,
            }],
            start_time: Some(prost_types::Timestamp {
                seconds: -30_000_000_000, // year ~1019: already started
                nanos: 0,
            }),
            ..Default::default()
        };
        let c = CompiledSpec::new(&spec).unwrap();
        assert_eq!(c.next_time("", at(2024, 1, 1, 0, 30, 0)).next, at(2024, 1, 1, 1, 0, 0));
        // Searching from the earliest representable time still finds something.
        assert!(c.next_time("", i64::MIN).next != 0);
    }

    #[test]
    fn errors() {
        let bad = |cron: &str| {
            CompiledSpec::new(&sched_pb::ScheduleSpec {
                cron_string: vec![cron.into()],
                ..Default::default()
            })
            .unwrap_err()
        };
        assert_eq!(bad("* * *"), "CronString does not have 5-7 fields");
        assert_eq!(bad("61 * * * *"), "Minute is not in range [0-59]");
        assert_eq!(bad("1/2/3 * * * *"), "Minute has too many slashes");
        assert_eq!(bad("@every 500ms"), "interval is too small");
    }
}
