//! The SQL subset of the Go server's visibility queries, parsed the way its MySQL parser
//! (temporalio/sqlparser) does: the query becomes the WHERE clause of
//! `select * from table1 where <query>`, with the same tokens, precedence and syntax error
//! positions.

/// A parsed expression, named after the Go parser's node types.
#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    Not(Box<Node>),
    Paren(Box<Node>),
    /// Comparison: `=`, `<`, `>`, `<=`, `>=`, `!=`, `<=>`, `in`, `not in`, `like`, `not like`,
    /// `regexp`, `not regexp`, `starts_with`, `not starts_with`.
    Cmp(Box<Node>, &'static str, Box<Node>),
    /// `between` / `not between`.
    Range(Box<Node>, &'static str, Box<Node>, Box<Node>),
    /// `is null`, `is not null`, `is true`, ...
    Is(Box<Node>, &'static str),
    /// A column: its name as written (keywords lowered, backticks removed).
    Col(String),
    Val(ValKind, String),
    Null,
    Bool(bool),
    Tuple(Vec<Node>),
    Func(String, Vec<Node>),
    Binary(Box<Node>, &'static str, Box<Node>),
    Unary(&'static str, Box<Node>),
    Star,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ValKind {
    Str,
    Int,
    Float,
    Hex,
    HexNum,
    Bit,
    Arg,
}

impl Node {
    /// The Go type name of the node (`%T`).
    pub fn go_type(&self) -> &'static str {
        match self {
            Node::And(..) => "*sqlparser.AndExpr",
            Node::Or(..) => "*sqlparser.OrExpr",
            Node::Not(..) => "*sqlparser.NotExpr",
            Node::Paren(..) => "*sqlparser.ParenExpr",
            Node::Cmp(..) => "*sqlparser.ComparisonExpr",
            Node::Range(..) => "*sqlparser.RangeCond",
            Node::Is(..) => "*sqlparser.IsExpr",
            Node::Col(..) => "*sqlparser.ColName",
            Node::Val(..) => "*sqlparser.SQLVal",
            Node::Null => "*sqlparser.NullVal",
            Node::Bool(..) => "sqlparser.BoolVal",
            Node::Tuple(..) => "sqlparser.ValTuple",
            Node::Func(..) => "*sqlparser.FuncExpr",
            Node::Binary(..) => "*sqlparser.BinaryExpr",
            Node::Unary(..) => "*sqlparser.UnaryExpr",
            Node::Star => "*sqlparser.StarExpr",
        }
    }
}

/// `sqlparser.String(node)`: the node printed back as SQL.
pub fn to_sql(n: &Node) -> String {
    match n {
        Node::And(a, b) => format!("{} and {}", to_sql(a), to_sql(b)),
        Node::Or(a, b) => format!("{} or {}", to_sql(a), to_sql(b)),
        Node::Not(a) => format!("not {}", to_sql(a)),
        Node::Paren(a) => format!("({})", to_sql(a)),
        Node::Cmp(a, op, b) => format!("{} {op} {}", to_sql(a), to_sql(b)),
        Node::Range(a, op, f, t) => format!("{} {op} {} and {}", to_sql(a), to_sql(f), to_sql(t)),
        Node::Is(a, op) => format!("{} {op}", to_sql(a)),
        Node::Col(name) => format_id(name),
        Node::Val(ValKind::Str, v) => encode_sql_string(v),
        Node::Val(ValKind::Hex, v) => format!("X'{v}'"),
        Node::Val(ValKind::Bit, v) => format!("B'{v}'"),
        Node::Val(_, v) => v.clone(),
        Node::Null => "null".into(),
        Node::Bool(b) => b.to_string(),
        Node::Tuple(items) => format!("({})", items.iter().map(to_sql).collect::<Vec<_>>().join(", ")),
        Node::Func(name, args) => format!("{name}({})", args.iter().map(to_sql).collect::<Vec<_>>().join(", ")),
        Node::Binary(a, op, b) => format!("{} {op} {}", to_sql(a), to_sql(b)),
        Node::Unary(op, a) => {
            if matches!(**a, Node::Unary(..)) {
                format!("{op} {}", to_sql(a))
            } else {
                format!("{op}{}", to_sql(a))
            }
        }
        Node::Star => "*".into(),
    }
}

fn is_letter(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || c == b'@'
}

/// An identifier as the parser prints it: back-quoted when it isn't a plain word or is a keyword.
fn format_id(name: &str) -> String {
    let plain = name
        .bytes()
        .enumerate()
        .all(|(i, c)| is_letter(c) || (i > 0 && c.is_ascii_digit()));
    if plain && !is_keyword(&name.to_lowercase()) {
        return name.to_string();
    }
    format!("`{}`", name.replace('`', "``"))
}

fn encode_sql_string(v: &str) -> String {
    let mut s = String::from("'");
    for c in v.chars() {
        match c {
            '\0' => s.push_str("\\0"),
            '\'' => s.push_str("\\'"),
            '"' => s.push_str("\\\""),
            '\u{8}' => s.push_str("\\b"),
            '\n' => s.push_str("\\n"),
            '\r' => s.push_str("\\r"),
            '\t' => s.push_str("\\t"),
            '\u{1a}' => s.push_str("\\Z"),
            '\\' => s.push_str("\\\\"),
            c => s.push(c),
        }
    }
    s.push('\'');
    s
}

// ---------- tokens ----------

/// Every keyword of the parser.
const KEYWORDS: &[&str] = &[
    "accessible",
    "add",
    "against",
    "all",
    "alter",
    "analyze",
    "and",
    "as",
    "asc",
    "asensitive",
    "auto_increment",
    "before",
    "begin",
    "between",
    "bigint",
    "binary",
    "_binary",
    "bit",
    "blob",
    "bool",
    "boolean",
    "both",
    "by",
    "call",
    "cascade",
    "case",
    "cast",
    "change",
    "char",
    "character",
    "charset",
    "check",
    "collate",
    "column",
    "comment",
    "committed",
    "commit",
    "condition",
    "constraint",
    "continue",
    "convert",
    "substr",
    "substring",
    "create",
    "cross",
    "current_date",
    "current_time",
    "current_timestamp",
    "current_user",
    "cursor",
    "database",
    "databases",
    "day_hour",
    "day_microsecond",
    "day_minute",
    "day_second",
    "date",
    "datetime",
    "dec",
    "decimal",
    "declare",
    "default",
    "delayed",
    "delete",
    "desc",
    "describe",
    "deterministic",
    "distinct",
    "distinctrow",
    "div",
    "double",
    "drop",
    "duplicate",
    "each",
    "else",
    "elseif",
    "enclosed",
    "end",
    "enum",
    "escape",
    "escaped",
    "exists",
    "exit",
    "explain",
    "expansion",
    "extended",
    "false",
    "fetch",
    "float",
    "float4",
    "float8",
    "for",
    "force",
    "foreign",
    "from",
    "full",
    "fulltext",
    "generated",
    "geometry",
    "geometrycollection",
    "get",
    "global",
    "grant",
    "group",
    "group_concat",
    "having",
    "high_priority",
    "hour_microsecond",
    "hour_minute",
    "hour_second",
    "if",
    "ignore",
    "in",
    "index",
    "infile",
    "inout",
    "inner",
    "insensitive",
    "insert",
    "int",
    "int1",
    "int2",
    "int3",
    "int4",
    "int8",
    "integer",
    "interval",
    "into",
    "io_after_gtids",
    "is",
    "isolation",
    "iterate",
    "join",
    "json",
    "key",
    "keys",
    "key_block_size",
    "kill",
    "language",
    "last_insert_id",
    "leading",
    "leave",
    "left",
    "less",
    "level",
    "like",
    "limit",
    "linear",
    "lines",
    "linestring",
    "load",
    "localtime",
    "localtimestamp",
    "lock",
    "long",
    "longblob",
    "longtext",
    "loop",
    "low_priority",
    "master_bind",
    "match",
    "maxvalue",
    "mediumblob",
    "mediumint",
    "mediumtext",
    "middleint",
    "minute_microsecond",
    "minute_second",
    "mod",
    "mode",
    "modifies",
    "multilinestring",
    "multipoint",
    "multipolygon",
    "names",
    "natural",
    "nchar",
    "next",
    "not",
    "no_write_to_binlog",
    "null",
    "numeric",
    "offset",
    "on",
    "only",
    "optimize",
    "optimizer_costs",
    "option",
    "optionally",
    "or",
    "order",
    "out",
    "outer",
    "outfile",
    "partition",
    "point",
    "polygon",
    "precision",
    "primary",
    "processlist",
    "procedure",
    "query",
    "range",
    "read",
    "reads",
    "read_write",
    "real",
    "references",
    "regexp",
    "release",
    "rename",
    "reorganize",
    "repair",
    "repeat",
    "repeatable",
    "replace",
    "require",
    "resignal",
    "restrict",
    "return",
    "revoke",
    "right",
    "rlike",
    "rollback",
    "schema",
    "schemas",
    "second_microsecond",
    "select",
    "sensitive",
    "separator",
    "serializable",
    "session",
    "set",
    "share",
    "show",
    "signal",
    "signed",
    "smallint",
    "spatial",
    "specific",
    "sql",
    "sqlexception",
    "sqlstate",
    "sqlwarning",
    "sql_big_result",
    "sql_cache",
    "sql_calc_found_rows",
    "sql_no_cache",
    "sql_small_result",
    "ssl",
    "start",
    "starting",
    "starts_with",
    "status",
    "stored",
    "straight_join",
    "stream",
    "table",
    "tables",
    "terminated",
    "text",
    "than",
    "then",
    "time",
    "timestamp",
    "tinyblob",
    "tinyint",
    "tinytext",
    "to",
    "trailing",
    "transaction",
    "trigger",
    "true",
    "truncate",
    "uncommitted",
    "undo",
    "union",
    "unique",
    "unlock",
    "unsigned",
    "update",
    "usage",
    "use",
    "using",
    "utc_date",
    "utc_time",
    "utc_timestamp",
    "values",
    "variables",
    "varbinary",
    "varchar",
    "varcharacter",
    "varying",
    "virtual",
    "vindex",
    "vindexes",
    "view",
    "vitess_keyspaces",
    "vitess_shards",
    "vitess_tablets",
    "vschema_tables",
    "when",
    "where",
    "while",
    "with",
    "write",
    "xor",
    "year",
    "year_month",
    "zerofill",
];

/// Keywords that still work as column names (the parser's `non_reserved_keyword`, which
/// includes every unused keyword).
const NON_RESERVED: &[&str] = &[
    "against",
    "begin",
    "bigint",
    "bit",
    "blob",
    "bool",
    "char",
    "character",
    "charset",
    "comment",
    "commit",
    "committed",
    "date",
    "datetime",
    "decimal",
    "double",
    "duplicate",
    "enum",
    "expansion",
    "float",
    "foreign",
    "fulltext",
    "geometry",
    "geometrycollection",
    "global",
    "int",
    "integer",
    "isolation",
    "json",
    "key_block_size",
    "keys",
    "language",
    "last_insert_id",
    "less",
    "level",
    "linestring",
    "longblob",
    "longtext",
    "mediumblob",
    "mediumint",
    "mediumtext",
    "mode",
    "multilinestring",
    "multipoint",
    "multipolygon",
    "names",
    "nchar",
    "numeric",
    "offset",
    "only",
    "optimize",
    "partition",
    "point",
    "polygon",
    "primary",
    "procedure",
    "query",
    "read",
    "real",
    "reorganize",
    "repair",
    "repeatable",
    "rollback",
    "session",
    "serializable",
    "share",
    "signed",
    "smallint",
    "spatial",
    "start",
    "status",
    "text",
    "than",
    "time",
    "timestamp",
    "tinyblob",
    "tinyint",
    "tinytext",
    "transaction",
    "trigger",
    "truncate",
    "uncommitted",
    "unsigned",
    "varbinary",
    "varchar",
    "variables",
    "view",
    "vindex",
    "vindexes",
    "vitess_keyspaces",
    "vitess_shards",
    "vitess_tablets",
    "vschema_tables",
    "with",
    "write",
    "year",
    "zerofill",
    // unused keywords
    "accessible",
    "asensitive",
    "before",
    "both",
    "call",
    "cascade",
    "change",
    "check",
    "condition",
    "continue",
    "current_user",
    "cursor",
    "day_hour",
    "day_microsecond",
    "day_minute",
    "day_second",
    "dec",
    "declare",
    "delayed",
    "deterministic",
    "distinctrow",
    "each",
    "elseif",
    "enclosed",
    "escaped",
    "exit",
    "fetch",
    "float4",
    "float8",
    "generated",
    "get",
    "grant",
    "high_priority",
    "hour_microsecond",
    "hour_minute",
    "hour_second",
    "infile",
    "inout",
    "insensitive",
    "int1",
    "int2",
    "int3",
    "int4",
    "int8",
    "io_after_gtids",
    "iterate",
    "kill",
    "leading",
    "leave",
    "linear",
    "lines",
    "load",
    "long",
    "loop",
    "low_priority",
    "master_bind",
    "middleint",
    "minute_microsecond",
    "minute_second",
    "modifies",
    "no_write_to_binlog",
    "optimizer_costs",
    "option",
    "optionally",
    "out",
    "outfile",
    "precision",
    "range",
    "reads",
    "read_write",
    "references",
    "release",
    "repeat",
    "require",
    "resignal",
    "restrict",
    "return",
    "revoke",
    "schemas",
    "second_microsecond",
    "sensitive",
    "signal",
    "specific",
    "sql",
    "sqlexception",
    "sqlstate",
    "sqlwarning",
    "sql_big_result",
    "sql_calc_found_rows",
    "sql_small_result",
    "ssl",
    "starting",
    "stored",
    "terminated",
    "trailing",
    "undo",
    "unlock",
    "usage",
    "varcharacter",
    "varying",
    "virtual",
    "while",
    "xor",
    "year_month",
];

/// Reserved keywords the parser also reads as function names when a `(` follows.
const KEYWORD_FUNCS: &[&str] = &[
    "if",
    "left",
    "right",
    "replace",
    "mod",
    "database",
    "schema",
    "values",
    "convert",
    "substr",
    "substring",
    "match",
    "group_concat",
    "cast",
    "utc_date",
    "utc_time",
    "utc_timestamp",
    "current_date",
    "current_time",
    "current_timestamp",
    "localtime",
    "localtimestamp",
];

fn is_keyword(lowered: &str) -> bool {
    KEYWORDS.contains(&lowered)
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    /// An identifier (raw text).
    Id(String),
    /// A keyword (lowered).
    Kw(String),
    Str(String),
    Int(String),
    Float(String),
    Hex(String),
    HexNum(String),
    Bit(String),
    Arg(String),
    /// Punctuation and operators: `=`, `!=` (also `<>`), `<=`, `(`, ...
    Op(&'static str),
    LexError(String),
    Eof,
}

struct Token {
    tok: Tok,
    /// The tokenizer's position once the token is read.
    pos: usize,
}

impl Token {
    /// The token text the parser quotes in syntax errors (`near '...'`), if any.
    fn near(&self) -> Option<String> {
        let s = match &self.tok {
            Tok::Id(s)
            | Tok::Kw(s)
            | Tok::Str(s)
            | Tok::Int(s)
            | Tok::Float(s)
            | Tok::Hex(s)
            | Tok::HexNum(s)
            | Tok::Bit(s)
            | Tok::Arg(s)
            | Tok::LexError(s) => s.clone(),
            Tok::Op(_) | Tok::Eof => return None,
        };
        if s.is_empty() { None } else { Some(s) }
    }
}

struct Lexer<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Lexer<'a> {
    fn peek(&self, k: usize) -> Option<u8> {
        self.b.get(self.i + k).copied()
    }

    fn token(&mut self, tok: Tok) -> Token {
        Token { tok, pos: self.i + 1 }
    }

    fn next(&mut self) -> Token {
        loop {
            while matches!(self.peek(0), Some(b' ' | b'\n' | b'\r' | b'\t')) {
                self.i += 1;
            }
            let Some(c) = self.peek(0) else {
                return self.token(Tok::Eof);
            };
            // Comments are skipped.
            if c == b'#' || (c == b'-' && self.peek(1) == Some(b'-')) || (c == b'/' && self.peek(1) == Some(b'/')) {
                while let Some(c) = self.peek(0) {
                    self.i += 1;
                    if c == b'\n' {
                        break;
                    }
                }
                continue;
            }
            if c == b'/' && self.peek(1) == Some(b'*') {
                self.i += 2;
                loop {
                    match self.peek(0) {
                        None => return self.token(Tok::LexError(String::from_utf8_lossy(&self.b[..0]).into())),
                        Some(b'*') if self.peek(1) == Some(b'/') => {
                            self.i += 2;
                            break;
                        }
                        _ => self.i += 1,
                    }
                }
                continue;
            }
            return self.scan(c);
        }
    }

    fn scan(&mut self, c: u8) -> Token {
        if is_letter(c) {
            if (c == b'x' || c == b'X') && self.peek(1) == Some(b'\'') {
                self.i += 2;
                return self.quoted_digits(16, true);
            }
            if (c == b'b' || c == b'B') && self.peek(1) == Some(b'\'') {
                self.i += 2;
                return self.quoted_digits(2, false);
            }
            let start = self.i;
            self.i += 1;
            while self.peek(0).is_some_and(|c| is_letter(c) || c.is_ascii_digit()) {
                self.i += 1;
            }
            let word = String::from_utf8_lossy(&self.b[start..self.i]).to_string();
            let lowered = word.to_lowercase();
            return if is_keyword(&lowered) {
                self.token(Tok::Kw(if lowered == "rlike" { "regexp".into() } else { lowered }))
            } else if lowered == "dual" {
                self.token(Tok::Id(lowered))
            } else {
                self.token(Tok::Id(word))
            };
        }
        if c.is_ascii_digit() {
            return self.number(false);
        }
        self.i += 1;
        let two = |l: &mut Lexer, tok: &'static str| {
            l.i += 1;
            l.token(Tok::Op(tok))
        };
        match c {
            b'=' => self.token(Tok::Op("=")),
            b',' => self.token(Tok::Op(",")),
            b';' => self.token(Tok::Op(";")),
            b'(' => self.token(Tok::Op("(")),
            b')' => self.token(Tok::Op(")")),
            b'+' => self.token(Tok::Op("+")),
            b'*' => self.token(Tok::Op("*")),
            b'%' => self.token(Tok::Op("%")),
            b'^' => self.token(Tok::Op("^")),
            b'~' => self.token(Tok::Op("~")),
            b'/' => self.token(Tok::Op("/")),
            b'&' if self.peek(0) == Some(b'&') => {
                self.i += 1;
                self.token(Tok::Kw("and".into()))
            }
            b'&' => self.token(Tok::Op("&")),
            b'|' if self.peek(0) == Some(b'|') => {
                self.i += 1;
                self.token(Tok::Kw("or".into()))
            }
            b'|' => self.token(Tok::Op("|")),
            b'?' => self.token(Tok::Arg(":v1".into())),
            b':' => {
                let start = self.i - 1;
                if self.peek(0) == Some(b':') {
                    self.i += 1;
                }
                if !self.peek(0).is_some_and(is_letter) {
                    return self.token(Tok::LexError(String::from_utf8_lossy(&self.b[start..self.i]).into()));
                }
                while self
                    .peek(0)
                    .is_some_and(|c| is_letter(c) || c.is_ascii_digit() || c == b'.')
                {
                    self.i += 1;
                }
                self.token(Tok::Arg(String::from_utf8_lossy(&self.b[start..self.i]).into()))
            }
            b'.' if self.peek(0).is_some_and(|c| c.is_ascii_digit()) => {
                self.i -= 1;
                self.number(true)
            }
            b'.' => self.token(Tok::Op(".")),
            b'-' if self.peek(0) == Some(b'>') => {
                self.i += 1;
                if self.peek(0) == Some(b'>') {
                    return two(self, "->>");
                }
                self.token(Tok::Op("->"))
            }
            b'-' => self.token(Tok::Op("-")),
            b'<' => match self.peek(0) {
                Some(b'>') => two(self, "!="),
                Some(b'<') => two(self, "<<"),
                Some(b'=') => {
                    self.i += 1;
                    if self.peek(0) == Some(b'>') {
                        return two(self, "<=>");
                    }
                    self.token(Tok::Op("<="))
                }
                _ => self.token(Tok::Op("<")),
            },
            b'>' => match self.peek(0) {
                Some(b'=') => two(self, ">="),
                Some(b'>') => two(self, ">>"),
                _ => self.token(Tok::Op(">")),
            },
            b'!' if self.peek(0) == Some(b'=') => two(self, "!="),
            b'!' => self.token(Tok::Op("!")),
            b'\'' | b'"' => self.string(c),
            b'`' => self.backquoted(),
            _ => self.token(Tok::LexError((c as char).to_string())),
        }
    }

    fn quoted_digits(&mut self, base: u32, hex: bool) -> Token {
        let start = self.i;
        while self.peek(0).is_some_and(|c| (c as char).is_digit(base)) {
            self.i += 1;
        }
        let digits = String::from_utf8_lossy(&self.b[start..self.i]).to_string();
        if self.peek(0) != Some(b'\'') {
            return self.token(Tok::LexError(digits));
        }
        self.i += 1;
        if hex && !digits.len().is_multiple_of(2) {
            return self.token(Tok::LexError(digits));
        }
        self.token(if hex { Tok::Hex(digits) } else { Tok::Bit(digits) })
    }

    fn number(&mut self, seen_point: bool) -> Token {
        let start = self.i;
        let mut float = seen_point;
        let digits = |l: &mut Lexer, base: u32| {
            while l.peek(0).is_some_and(|c| (c as char).is_digit(base)) {
                l.i += 1;
            }
        };
        if seen_point {
            self.i += 1;
            digits(self, 10);
        } else {
            if self.peek(0) == Some(b'0') && matches!(self.peek(1), Some(b'x' | b'X')) {
                self.i += 2;
                digits(self, 16);
                let text = String::from_utf8_lossy(&self.b[start..self.i]).to_string();
                if self.peek(0).is_some_and(is_letter) {
                    return self.token(Tok::LexError(text));
                }
                return self.token(Tok::HexNum(text));
            }
            digits(self, 10);
            if self.peek(0) == Some(b'.') {
                float = true;
                self.i += 1;
                digits(self, 10);
            }
        }
        if matches!(self.peek(0), Some(b'e' | b'E')) {
            float = true;
            self.i += 1;
            if matches!(self.peek(0), Some(b'+' | b'-')) {
                self.i += 1;
            }
            digits(self, 10);
        }
        let text = String::from_utf8_lossy(&self.b[start..self.i]).to_string();
        if self.peek(0).is_some_and(is_letter) {
            return self.token(Tok::LexError(text));
        }
        self.token(if float { Tok::Float(text) } else { Tok::Int(text) })
    }

    fn string(&mut self, delim: u8) -> Token {
        let mut out: Vec<u8> = Vec::new();
        loop {
            let Some(c) = self.peek(0) else {
                return self.token(Tok::LexError(String::from_utf8_lossy(&out).into()));
            };
            self.i += 1;
            if c == b'\\' {
                let Some(e) = self.peek(0) else {
                    return self.token(Tok::LexError(String::from_utf8_lossy(&out).into()));
                };
                self.i += 1;
                out.push(match e {
                    b'0' => 0,
                    b'b' => 8,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'Z' => 26,
                    other => other,
                });
            } else if c == delim {
                if self.peek(0) == Some(delim) {
                    self.i += 1;
                    out.push(delim);
                } else {
                    break;
                }
            } else {
                out.push(c);
            }
        }
        self.token(Tok::Str(String::from_utf8_lossy(&out).into()))
    }

    fn backquoted(&mut self) -> Token {
        let mut out: Vec<u8> = Vec::new();
        loop {
            match self.peek(0) {
                None => return self.token(Tok::LexError(String::from_utf8_lossy(&out).into())),
                Some(b'`') if self.peek(1) == Some(b'`') => {
                    out.push(b'`');
                    self.i += 2;
                }
                Some(b'`') => {
                    self.i += 1;
                    break;
                }
                Some(c) => {
                    out.push(c);
                    self.i += 1;
                }
            }
        }
        if out.is_empty() {
            return self.token(Tok::LexError(String::new()));
        }
        // A back-quoted name is an identifier even when it spells a keyword.
        self.token(Tok::Id(String::from_utf8_lossy(&out).into()))
    }
}

// ---------- parser ----------

/// What the visibility query parsed into.
#[derive(Debug, Default)]
pub struct Select {
    pub where_: Option<Node>,
    pub group_by: Vec<Node>,
    pub order_by: Vec<Node>,
    pub limit: bool,
}

/// A syntax error, worded like the Go parser's.
#[derive(Debug, PartialEq)]
pub struct SyntaxError(pub String);

struct Parser<'a> {
    lx: Lexer<'a>,
    cur: Token,
    /// Open parentheses, NOTs and unary operators around the current token (the Go parser stops
    /// at 200, which also bounds this parser's recursion).
    nesting: usize,
}

/// The Go parser's nesting limit.
const MAX_NESTING: usize = 200;
/// The Go parser's limit on the depth of the parsed tree.
const MAX_AST_DEPTH: usize = 1000;

type P<T> = Result<T, SyntaxError>;

impl<'a> Parser<'a> {
    fn bump(&mut self) -> Token {
        let next = self.lx.next();
        std::mem::replace(&mut self.cur, next)
    }

    /// Step over an opening token (`(`, NOT, a unary operator) and count the nesting.
    fn open(&mut self) -> P<()> {
        let at = self.bump();
        self.nesting += 1;
        if self.nesting >= MAX_NESTING {
            return Err(SyntaxError(match at.near() {
                Some(n) => format!("max nesting level reached at position {} near '{n}'", at.pos),
                None => format!("max nesting level reached at position {}", at.pos),
            }));
        }
        Ok(())
    }

    /// The end of a nesting: a `)` (which must come next) or the operand of NOT or a unary operator.
    fn close(&mut self, paren: bool) -> P<()> {
        if paren {
            self.expect_op(")")?;
        }
        self.nesting -= 1;
        Ok(())
    }

    fn err<T>(&self) -> P<T> {
        Err(SyntaxError(match self.cur.near() {
            Some(n) => format!("syntax error at position {} near '{n}'", self.cur.pos),
            None => format!("syntax error at position {}", self.cur.pos),
        }))
    }

    fn is_kw(&self, k: &str) -> bool {
        matches!(&self.cur.tok, Tok::Kw(w) if w == k)
    }

    fn is_op(&self, o: &str) -> bool {
        matches!(&self.cur.tok, Tok::Op(x) if *x == o)
    }

    fn expect_kw(&mut self, k: &str) -> P<()> {
        if self.is_kw(k) {
            self.bump();
            Ok(())
        } else {
            self.err()
        }
    }

    fn expect_op(&mut self, o: &str) -> P<()> {
        if self.is_op(o) {
            self.bump();
            Ok(())
        } else {
            self.err()
        }
    }

    fn statement(&mut self) -> P<Select> {
        // The fixed prefix: select * from table1
        self.expect_kw("select")?;
        self.expect_op("*")?;
        self.expect_kw("from")?;
        if !matches!(self.cur.tok, Tok::Id(_)) {
            return self.err();
        }
        self.bump();
        let mut sel = Select::default();
        if self.is_kw("where") {
            self.bump();
            sel.where_ = Some(self.expression()?);
        }
        if self.is_kw("group") {
            self.bump();
            self.expect_kw("by")?;
            sel.group_by = self.expression_list()?;
        }
        if self.is_kw("having") {
            self.bump();
            self.expression()?;
        }
        if self.is_kw("order") {
            self.bump();
            self.expect_kw("by")?;
            loop {
                sel.order_by.push(self.expression()?);
                if self.is_kw("asc") || self.is_kw("desc") {
                    self.bump();
                }
                if !self.is_op(",") {
                    break;
                }
                self.bump();
            }
        }
        if self.is_kw("limit") {
            self.bump();
            sel.limit = true;
            self.expression()?;
            if self.is_op(",") || self.is_kw("offset") {
                self.bump();
                self.expression()?;
            }
        }
        if self.is_kw("for") {
            self.bump();
            self.expect_kw("update")?;
        } else if self.is_kw("lock") {
            self.bump();
            self.expect_kw("in")?;
            if !matches!(&self.cur.tok, Tok::Kw(w) if w == "share") {
                return self.err();
            }
            self.bump();
            if !matches!(&self.cur.tok, Tok::Kw(w) if w == "mode") {
                return self.err();
            }
            self.bump();
        }
        if self.is_op(";") {
            self.bump();
        }
        if self.cur.tok != Tok::Eof {
            return self.err();
        }
        Ok(sel)
    }

    fn expression_list(&mut self) -> P<Vec<Node>> {
        let mut out = vec![self.expression()?];
        while self.is_op(",") {
            self.bump();
            out.push(self.expression()?);
        }
        Ok(out)
    }

    fn expression(&mut self) -> P<Node> {
        let mut left = self.and_expr()?;
        while self.is_kw("or") {
            self.bump();
            let right = self.and_expr()?;
            left = Node::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn and_expr(&mut self) -> P<Node> {
        let mut left = self.not_expr()?;
        while self.is_kw("and") {
            self.bump();
            let right = self.not_expr()?;
            left = Node::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn not_expr(&mut self) -> P<Node> {
        if self.is_kw("not") {
            self.open()?;
            let e = self.not_expr()?;
            self.close(false)?;
            return Ok(Node::Not(Box::new(e)));
        }
        let mut e = self.condition()?;
        while self.is_kw("is") {
            self.bump();
            let neg = if self.is_kw("not") {
                self.bump();
                true
            } else {
                false
            };
            let op = match (&self.cur.tok, neg) {
                (Tok::Kw(w), false) if w == "null" => "is null",
                (Tok::Kw(w), true) if w == "null" => "is not null",
                (Tok::Kw(w), false) if w == "true" => "is true",
                (Tok::Kw(w), true) if w == "true" => "is not true",
                (Tok::Kw(w), false) if w == "false" => "is false",
                (Tok::Kw(w), true) if w == "false" => "is not false",
                _ => return self.err(),
            };
            self.bump();
            e = Node::Is(Box::new(e), op);
        }
        Ok(e)
    }

    fn condition(&mut self) -> P<Node> {
        let left = self.value_expr(0)?;
        let cmp = match &self.cur.tok {
            Tok::Op(o @ ("=" | "<" | ">" | "<=" | ">=" | "!=" | "<=>")) => Some(*o),
            _ => None,
        };
        if let Some(op) = cmp {
            self.bump();
            let right = self.value_expr(0)?;
            return Ok(Node::Cmp(Box::new(left), op, Box::new(right)));
        }
        let neg = if self.is_kw("not") {
            self.bump();
            true
        } else {
            false
        };
        let word = match &self.cur.tok {
            Tok::Kw(w) => w.clone(),
            _ if neg => return self.err(),
            _ => return Ok(left),
        };
        match word.as_str() {
            "in" => {
                self.bump();
                let t = self.col_tuple()?;
                Ok(Node::Cmp(
                    Box::new(left),
                    if neg { "not in" } else { "in" },
                    Box::new(t),
                ))
            }
            "like" => {
                self.bump();
                let right = self.value_expr(0)?;
                if self.is_kw("escape") {
                    self.bump();
                    self.value_expr(0)?;
                }
                Ok(Node::Cmp(
                    Box::new(left),
                    if neg { "not like" } else { "like" },
                    Box::new(right),
                ))
            }
            "regexp" => {
                self.bump();
                let right = self.value_expr(0)?;
                Ok(Node::Cmp(
                    Box::new(left),
                    if neg { "not regexp" } else { "regexp" },
                    Box::new(right),
                ))
            }
            "starts_with" => {
                self.bump();
                let right = self.value_expr(0)?;
                Ok(Node::Cmp(
                    Box::new(left),
                    if neg { "not starts_with" } else { "starts_with" },
                    Box::new(right),
                ))
            }
            "between" => {
                self.bump();
                let from = self.value_expr(0)?;
                self.expect_kw("and")?;
                let to = self.value_expr(0)?;
                Ok(Node::Range(
                    Box::new(left),
                    if neg { "not between" } else { "between" },
                    Box::new(from),
                    Box::new(to),
                ))
            }
            _ if neg => self.err(),
            _ => Ok(left),
        }
    }

    fn col_tuple(&mut self) -> P<Node> {
        if !self.is_op("(") {
            return self.err();
        }
        self.open()?;
        if self.is_op(")") {
            self.close(true)?;
            return Ok(Node::Tuple(vec![]));
        }
        let items = self.expression_list()?;
        self.close(true)?;
        Ok(Node::Tuple(items))
    }

    /// Binary operators on values, by precedence: `|`, `&`, shifts, `+ -`, `* / div % mod`, `^`.
    fn value_expr(&mut self, level: usize) -> P<Node> {
        const LEVELS: &[&[&str]] = &[
            &["|"],
            &["&"],
            &["<<", ">>"],
            &["+", "-"],
            &["*", "/", "div", "%", "mod"],
            &["^"],
        ];
        if level == LEVELS.len() {
            return self.unary();
        }
        let mut left = self.value_expr(level + 1)?;
        loop {
            let op = match &self.cur.tok {
                Tok::Op(o) => LEVELS[level].iter().find(|x| *x == o).copied(),
                Tok::Kw(w) => LEVELS[level].iter().find(|x| *x == w).copied(),
                _ => None,
            };
            let Some(op) = op else { break };
            self.bump();
            let right = self.value_expr(level + 1)?;
            let op = if op == "mod" { "%" } else { op };
            left = Node::Binary(Box::new(left), op, Box::new(right));
        }
        Ok(left)
    }

    fn unary(&mut self) -> P<Node> {
        let op = match &self.cur.tok {
            Tok::Op(o @ ("+" | "-" | "~" | "!")) => *o,
            Tok::Kw(w) if w == "binary" => "binary ",
            _ => return self.primary(),
        };
        self.open()?;
        let e = self.unary()?;
        self.close(false)?;
        Ok(match (op, &e) {
            ("+", Node::Val(ValKind::Int, _)) => e,
            ("-", Node::Val(ValKind::Int, v)) => match v.strip_prefix('-') {
                Some(pos) => Node::Val(ValKind::Int, pos.to_string()),
                None => Node::Val(ValKind::Int, format!("-{v}")),
            },
            _ => Node::Unary(op, Box::new(e)),
        })
    }

    fn primary(&mut self) -> P<Node> {
        let t = self.cur.tok.clone();
        match t {
            Tok::Str(s) => {
                self.bump();
                Ok(Node::Val(ValKind::Str, s))
            }
            Tok::Int(s) => {
                self.bump();
                Ok(Node::Val(ValKind::Int, s))
            }
            Tok::Float(s) => {
                self.bump();
                Ok(Node::Val(ValKind::Float, s))
            }
            Tok::Hex(s) => {
                self.bump();
                Ok(Node::Val(ValKind::Hex, s))
            }
            Tok::HexNum(s) => {
                self.bump();
                Ok(Node::Val(ValKind::HexNum, s))
            }
            Tok::Bit(s) => {
                self.bump();
                Ok(Node::Val(ValKind::Bit, s))
            }
            Tok::Arg(s) => {
                self.bump();
                Ok(Node::Val(ValKind::Arg, s))
            }
            Tok::Kw(w) if w == "null" => {
                self.bump();
                Ok(Node::Null)
            }
            Tok::Kw(w) if w == "true" || w == "false" => {
                self.bump();
                Ok(Node::Bool(w == "true"))
            }
            Tok::Op("(") => {
                self.open()?;
                let items = self.expression_list()?;
                self.close(true)?;
                Ok(if items.len() == 1 {
                    Node::Paren(Box::new(items.into_iter().next().expect("one item")))
                } else {
                    Node::Tuple(items)
                })
            }
            Tok::Id(name) => {
                self.bump();
                self.after_name(name)
            }
            Tok::Kw(w) if NON_RESERVED.contains(&w.as_str()) => {
                self.bump();
                self.after_name(w)
            }
            Tok::Kw(w) if KEYWORD_FUNCS.contains(&w.as_str()) => {
                self.bump();
                if w.starts_with("utc_") || w.starts_with("current_") || w.starts_with("local") {
                    if self.is_op("(") {
                        self.bump();
                        self.expect_op(")")?;
                    }
                    return Ok(Node::Func(w, vec![]));
                }
                if !self.is_op("(") {
                    return self.err();
                }
                self.func_args(w)
            }
            _ => self.err(),
        }
    }

    fn after_name(&mut self, name: String) -> P<Node> {
        if self.is_op("(") {
            return self.func_args(name);
        }
        if self.is_op(".") {
            self.bump();
            let second = match &self.cur.tok {
                Tok::Id(s) | Tok::Kw(s) => s.clone(),
                _ => return self.err(),
            };
            self.bump();
            if self.is_op(".") {
                self.bump();
                let third = match &self.cur.tok {
                    Tok::Id(s) | Tok::Kw(s) => s.clone(),
                    _ => return self.err(),
                };
                self.bump();
                return Ok(Node::Col(format!("{name}.{second}.{third}")));
            }
            return Ok(Node::Col(format!("{name}.{second}")));
        }
        Ok(Node::Col(name))
    }

    fn func_args(&mut self, name: String) -> P<Node> {
        if !self.is_op("(") {
            return self.err();
        }
        self.open()?;
        let mut args = Vec::new();
        if self.is_kw("distinct") {
            self.bump();
        }
        if !self.is_op(")") {
            loop {
                if self.is_op("*") {
                    self.bump();
                    args.push(Node::Star);
                } else {
                    args.push(self.expression()?);
                }
                if !self.is_op(",") {
                    break;
                }
                self.bump();
            }
        }
        self.close(true)?;
        Ok(Node::Func(name, args))
    }
}

/// Parse `sql` (a whole `select * from table1 ...` statement).
pub fn parse(sql: &str) -> Result<Select, SyntaxError> {
    let mut lx = Lexer {
        b: sql.as_bytes(),
        i: 0,
    };
    let cur = lx.next();
    let mut p = Parser { lx, cur, nesting: 0 };
    let sel = p.statement()?;
    // Long AND/OR or arithmetic chains make deep trees; the Go parser refuses them after parsing.
    let deepest = sel
        .where_
        .iter()
        .map(|w| 2 + extra_depth(w))
        .chain(sel.group_by.iter().map(|g| 2 + extra_depth(g)))
        .chain(sel.order_by.iter().map(|o| 3 + extra_depth(o)))
        .max()
        .unwrap_or(0);
    if deepest >= MAX_AST_DEPTH {
        return Err(SyntaxError("max ast depth reached".into()));
    }
    Ok(sel)
}

/// The children of a node.
fn children(n: &Node) -> Vec<&Node> {
    match n {
        Node::And(a, b) | Node::Or(a, b) | Node::Cmp(a, _, b) | Node::Binary(a, _, b) => vec![a, b],
        Node::Not(a) | Node::Paren(a) | Node::Is(a, _) | Node::Unary(_, a) => vec![a],
        Node::Range(a, _, f, t) => vec![a, f, t],
        Node::Tuple(items) | Node::Func(_, items) => items.iter().collect(),
        Node::Col(_) | Node::Val(..) | Node::Null | Node::Bool(_) | Node::Star => vec![],
    }
}

/// How far the Go parser's tree reaches below this node (its depth check counts the name parts
/// of columns and the argument wrappers of function calls), computed without recursion.
fn extra_depth(root: &Node) -> usize {
    let mut deepest = 0;
    let mut stack = vec![(root, 0usize)];
    while let Some((n, d)) = stack.pop() {
        let below = match n {
            Node::Col(_) => 2,
            Node::Star => 2,
            Node::Func(_, args) if args.is_empty() => 1,
            _ => 0,
        };
        deepest = deepest.max(d + below);
        let step = if matches!(n, Node::Func(..)) { 3 } else { 1 };
        for c in children(n) {
            stack.push((c, d + step));
        }
    }
    deepest
}

impl Drop for Node {
    /// Long chains are dropped with a loop, not recursion.
    fn drop(&mut self) {
        let mut stack: Vec<Node> = Vec::new();
        let take = |n: &mut Node, stack: &mut Vec<Node>| match n {
            Node::And(a, b) | Node::Or(a, b) | Node::Cmp(a, _, b) | Node::Binary(a, _, b) => {
                stack.push(std::mem::replace(&mut **a, Node::Null));
                stack.push(std::mem::replace(&mut **b, Node::Null));
            }
            Node::Not(a) | Node::Paren(a) | Node::Is(a, _) | Node::Unary(_, a) => {
                stack.push(std::mem::replace(&mut **a, Node::Null));
            }
            Node::Range(a, _, f, t) => {
                for x in [a, f, t] {
                    stack.push(std::mem::replace(&mut **x, Node::Null));
                }
            }
            Node::Tuple(items) | Node::Func(_, items) => stack.append(items),
            _ => {}
        };
        take(self, &mut stack);
        while let Some(mut n) = stack.pop() {
            take(&mut n, &mut stack);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn where_of(q: &str) -> Result<Node, String> {
        parse(&format!("select * from table1 where {q}"))
            .map(|s| s.where_.unwrap())
            .map_err(|e| e.0)
    }

    #[test]
    fn precedence() {
        let n = where_of("a = 1 or b = 2 and not c = 3").unwrap();
        assert_eq!(to_sql(&n), "a = 1 or b = 2 and not c = 3");
        assert!(matches!(n, Node::Or(..)));
        let n = where_of("(a = 1 or b = 2) and c between 1 and 2").unwrap();
        assert!(matches!(n, Node::And(..)));
        assert_eq!(to_sql(&where_of("x in ('a', 'b')").unwrap()), "x in ('a', 'b')");
        assert_eq!(where_of("x = -5").unwrap(), where_of("x = - -  -5").unwrap());
        assert_eq!(
            to_sql(&where_of("`Status` is not null").unwrap()),
            "`Status` is not null"
        );
    }

    #[test]
    fn syntax_errors_match_go() {
        // "select * from table1 where " is 27 characters.
        assert_eq!(
            where_of("a = 'x' foo").unwrap_err(),
            "syntax error at position 39 near 'foo'"
        );
        assert_eq!(where_of("a =").unwrap_err(), "syntax error at position 31");
        assert_eq!(where_of("a = 'x").unwrap_err(), "syntax error at position 34 near 'x'");
        assert_eq!(where_of("a = 5b").unwrap_err(), "syntax error at position 33 near '5'");
        assert_eq!(where_of("a == 1").unwrap_err(), "syntax error at position 32");
        assert_eq!(where_of("a = 1 and").unwrap_err(), "syntax error at position 37");
        assert_eq!(
            where_of("order = 1").unwrap_err(),
            "syntax error at position 33 near 'order'"
        );
    }
}
