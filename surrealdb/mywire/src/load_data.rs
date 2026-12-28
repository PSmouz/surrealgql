//! Parsing for MySQL wire-level `LOAD DATA [LOCAL] INFILE` and `KILL [CONNECTION | QUERY] <id>`
//! statements, plus delimited data decoding for `LOAD DATA LOCAL INFILE`.

/// Conflict handling mode for `LOAD DATA`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoadDataMode {
	Default,
	Replace,
	Ignore,
}

/// Parsed `LOAD DATA [LOCAL] INFILE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LoadDataSpec {
	pub local: bool,
	pub filename: String,
	pub mode: LoadDataMode,
	/// The database the target is named in (`INTO TABLE db.tbl`), or `None` for the session's
	/// current database.
	pub database: Option<String>,
	pub table: String,
	/// The character set named by `CHARACTER SET` or `CHARSET`, as written, or `None` when the
	/// statement names none.
	pub charset: Option<String>,
	pub field_terminated_by: String,
	pub field_enclosed_by: Option<u8>,
	pub field_escaped_by: Option<u8>,
	pub line_starting_by: String,
	pub line_terminated_by: String,
	pub ignore_lines: usize,
	pub columns: Vec<String>,
}

/// Parsed `KILL [CONNECTION | QUERY] <thread_id>` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KillOp {
	pub query_only: bool,
	pub thread_id: u32,
}

/// Parse `KILL [CONNECTION | QUERY] <thread_id>`.
pub(crate) fn parse_kill(sql: &str) -> Option<KillOp> {
	let trimmed = sql.trim().trim_end_matches(';').trim();
	let (head, rest) = next_word(trimmed)?;
	if !head.eq_ignore_ascii_case("KILL") {
		return None;
	}
	let rest = rest.trim_start();
	let (query_only, id_part) = if let Some((kw, after)) = next_word(rest) {
		if kw.eq_ignore_ascii_case("QUERY") {
			(true, after.trim())
		} else if kw.eq_ignore_ascii_case("CONNECTION") {
			(false, after.trim())
		} else {
			(false, rest)
		}
	} else {
		(false, rest)
	};
	let thread_id = id_part.parse::<u32>().ok()?;
	Some(KillOp {
		query_only,
		thread_id,
	})
}

/// Parse `LOAD DATA [LOW_PRIORITY | CONCURRENT] [LOCAL] INFILE '...' [REPLACE | IGNORE] INTO TABLE
/// <tbl> [CHARACTER SET ...] [FIELDS|COLUMNS ...] [LINES ...] [IGNORE n LINES|ROWS] [(col, ...)]`.
pub(crate) fn parse_load_data(sql: &str) -> Option<LoadDataSpec> {
	let trimmed = sql.trim().trim_end_matches(';').trim();
	let (w1, rest) = next_word(trimmed)?;
	if !w1.eq_ignore_ascii_case("LOAD") {
		return None;
	}
	let (w2, mut rest) = next_word(rest.trim_start())?;
	if !w2.eq_ignore_ascii_case("DATA") {
		return None;
	}
	let mut local = false;
	loop {
		rest = rest.trim_start();
		let (w, after) = next_word(rest)?;
		if w.eq_ignore_ascii_case("LOW_PRIORITY") || w.eq_ignore_ascii_case("CONCURRENT") {
			rest = after;
		} else if w.eq_ignore_ascii_case("LOCAL") {
			local = true;
			rest = after;
		} else if w.eq_ignore_ascii_case("INFILE") {
			rest = after.trim_start();
			break;
		} else {
			return None;
		}
	}
	let (filename, after_file) = parse_mysql_string(rest)?;
	rest = after_file.trim_start();

	let mut mode = LoadDataMode::Default;
	if let Some((w, after)) = next_word(rest) {
		if w.eq_ignore_ascii_case("REPLACE") {
			mode = LoadDataMode::Replace;
			rest = after.trim_start();
		} else if w.eq_ignore_ascii_case("IGNORE") {
			mode = LoadDataMode::Ignore;
			rest = after.trim_start();
		}
	}
	let (into_kw, after_into) = next_word(rest)?;
	if !into_kw.eq_ignore_ascii_case("INTO") {
		return None;
	}
	let (table_kw, after_table_kw) = next_word(after_into.trim_start())?;
	if !table_kw.eq_ignore_ascii_case("TABLE") {
		return None;
	}
	let (database, table, after_tbl) = parse_mysql_table_ident(after_table_kw.trim_start())?;
	rest = after_tbl.trim_start();

	let mut field_terminated_by = "\t".to_owned();
	let mut field_enclosed_by: Option<u8> = None;
	let mut field_escaped_by: Option<u8> = Some(b'\\');
	let mut line_starting_by = String::new();
	let mut line_terminated_by = "\n".to_owned();
	let mut ignore_lines = 0usize;
	let mut columns = Vec::new();
	let mut charset = None;

	while !rest.is_empty() {
		if rest.starts_with('(') {
			let (cols, after_cols) = parse_column_list(rest)?;
			columns = cols;
			rest = after_cols.trim_start();
			continue;
		}
		let (kw, after) = next_word(rest)?;
		if kw.eq_ignore_ascii_case("CHARACTER") {
			let (set_kw, after2) = next_word(after.trim_start())?;
			if !set_kw.eq_ignore_ascii_case("SET") {
				return None;
			}
			let (name, after3) = parse_charset_name(after2.trim_start())?;
			charset = Some(name);
			rest = after3.trim_start();
		} else if kw.eq_ignore_ascii_case("CHARSET") {
			let (name, after2) = parse_charset_name(after.trim_start())?;
			charset = Some(name);
			rest = after2.trim_start();
		} else if kw.eq_ignore_ascii_case("FIELDS") || kw.eq_ignore_ascii_case("COLUMNS") {
			rest = after.trim_start();
			while let Some((sub, after_sub)) = next_word(rest) {
				if sub.eq_ignore_ascii_case("TERMINATED") {
					let (by_kw, after_by) = next_word(after_sub.trim_start())?;
					if !by_kw.eq_ignore_ascii_case("BY") {
						return None;
					}
					let (val, after_val) = parse_mysql_string(after_by.trim_start())?;
					field_terminated_by = val;
					rest = after_val.trim_start();
				} else if sub.eq_ignore_ascii_case("OPTIONALLY") {
					rest = after_sub.trim_start();
				} else if sub.eq_ignore_ascii_case("ENCLOSED") {
					let (by_kw, after_by) = next_word(after_sub.trim_start())?;
					if !by_kw.eq_ignore_ascii_case("BY") {
						return None;
					}
					let (val, after_val) = parse_mysql_string(after_by.trim_start())?;
					field_enclosed_by = val.as_bytes().first().copied();
					rest = after_val.trim_start();
				} else if sub.eq_ignore_ascii_case("ESCAPED") {
					let (by_kw, after_by) = next_word(after_sub.trim_start())?;
					if !by_kw.eq_ignore_ascii_case("BY") {
						return None;
					}
					let (val, after_val) = parse_mysql_string(after_by.trim_start())?;
					field_escaped_by = val.as_bytes().first().copied();
					rest = after_val.trim_start();
				} else {
					break;
				}
			}
		} else if kw.eq_ignore_ascii_case("LINES") {
			rest = after.trim_start();
			while let Some((sub, after_sub)) = next_word(rest) {
				if sub.eq_ignore_ascii_case("STARTING") {
					let (by_kw, after_by) = next_word(after_sub.trim_start())?;
					if !by_kw.eq_ignore_ascii_case("BY") {
						return None;
					}
					let (val, after_val) = parse_mysql_string(after_by.trim_start())?;
					line_starting_by = val;
					rest = after_val.trim_start();
				} else if sub.eq_ignore_ascii_case("TERMINATED") {
					let (by_kw, after_by) = next_word(after_sub.trim_start())?;
					if !by_kw.eq_ignore_ascii_case("BY") {
						return None;
					}
					let (val, after_val) = parse_mysql_string(after_by.trim_start())?;
					line_terminated_by = val;
					rest = after_val.trim_start();
				} else {
					break;
				}
			}
		} else if kw.eq_ignore_ascii_case("IGNORE") {
			let (num_str, after_num) = next_word(after.trim_start())?;
			ignore_lines = num_str.parse::<usize>().ok()?;
			let (unit, after_unit) = next_word(after_num.trim_start())?;
			if !unit.eq_ignore_ascii_case("LINES") && !unit.eq_ignore_ascii_case("ROWS") {
				return None;
			}
			rest = after_unit.trim_start();
		} else {
			return None;
		}
	}

	Some(LoadDataSpec {
		local,
		filename,
		mode,
		database,
		table,
		charset,
		field_terminated_by,
		field_enclosed_by,
		field_escaped_by,
		line_starting_by,
		line_terminated_by,
		ignore_lines,
		columns,
	})
}

/// How the server reads a file in the character set a `LOAD DATA` statement declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileCharset {
	/// UTF-8: `utf8mb4`, `utf8mb3` or `utf8`, or `DEFAULT` or no clause, which name the database
	/// character set, `utf8mb4`. Every loaded field must be valid UTF-8.
	Utf8,
	/// A MySQL character set the server does not convert from, `binary` among them.
	Unsupported,
	/// A name that is no MySQL character set.
	Unknown,
}

/// The character sets MySQL defines, by name.
const MYSQL_CHARSETS: &[&str] = &[
	"armscii8", "ascii", "big5", "binary", "cp1250", "cp1251", "cp1256", "cp1257", "cp850",
	"cp852", "cp866", "cp932", "dec8", "eucjpms", "euckr", "gb18030", "gb2312", "gbk", "geostd8",
	"greek", "hebrew", "hp8", "keybcs2", "koi8r", "koi8u", "latin1", "latin2", "latin5", "latin7",
	"macce", "macroman", "sjis", "swe7", "tis620", "ucs2", "ujis", "utf16", "utf16le", "utf32",
	"utf8mb3", "utf8mb4",
];

/// How the server reads a file declared in `charset`, the name the statement gives, or `None`
/// when it has no `CHARACTER SET` clause.
pub(crate) fn file_charset(charset: Option<&str>) -> FileCharset {
	let Some(name) = charset else {
		return FileCharset::Utf8;
	};
	if ["utf8mb4", "utf8mb3", "utf8", "default"].iter().any(|cs| name.eq_ignore_ascii_case(cs)) {
		FileCharset::Utf8
	} else if MYSQL_CHARSETS.iter().any(|cs| name.eq_ignore_ascii_case(cs)) {
		FileCharset::Unsupported
	} else {
		FileCharset::Unknown
	}
}

/// A loaded field whose bytes are not valid UTF-8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InvalidField {
	/// The row's 1-based number among the rows the load reads.
	pub row: u64,
	/// The field's 0-based position in its row, which is the position of its column.
	pub field: usize,
	/// The field from its first invalid byte, as MySQL prints an incorrect string value.
	pub value: String,
}

/// The rows of a `LOAD DATA LOCAL INFILE` upload, decoded one line at a time.
///
/// Lines are cut from `raw` on the spec's line terminator (`\n` when it is empty) and decoded
/// only when they are reached, so at most one row is held beyond `raw` itself. A terminator
/// inside an enclosed field, or written after the escape character, belongs to its line, as
/// MySQL reads it. The first
/// `ignore_lines` lines are skipped, a `\r` before a `\n` terminator is dropped, a line without
/// `line_starting_by` is skipped, and an empty text after the last terminator is no row. A row
/// holds at most `fields` fields, the number of columns the statement loads: the fields of a line
/// past those are dropped without being decoded, and a line holding fewer gives a shorter row, so
/// a missing field (absent from the row) stays apart from `\N` (`None`). A field is read as UTF-8
/// once its escapes are resolved, and one that is not valid UTF-8 yields an [`InvalidField`] in
/// place of its row.
pub(crate) struct LoadDataRows<'a> {
	rest: &'a [u8],
	terminator: &'a [u8],
	spec: &'a LoadDataSpec,
	fields: usize,
	line: usize,
	row: u64,
	done: bool,
}

impl<'a> LoadDataRows<'a> {
	pub(crate) fn new(raw: &'a [u8], spec: &'a LoadDataSpec, fields: usize) -> Self {
		let terminator = if spec.line_terminated_by.is_empty() {
			b"\n".as_slice()
		} else {
			spec.line_terminated_by.as_bytes()
		};
		Self {
			rest: raw,
			terminator,
			spec,
			fields,
			line: 0,
			row: 0,
			done: false,
		}
	}

	/// The position of the terminator that ends the line `self.rest` starts with, or `None` when
	/// none does. A terminator written after the escape character, or inside a field the
	/// enclosing character opens, does not end the line: an enclosed field opens where a field
	/// starts (at the line's start, after its `LINES STARTING BY` text, or after a field
	/// terminator) and closes at the next enclosing character that is not doubled, as
	/// [`parse_delimited_line`] reads it. The enclosing and escape characters are each one byte.
	fn line_end(&self) -> Option<usize> {
		let (quote, escape) = (self.spec.field_enclosed_by, self.spec.field_escaped_by);
		if quote.is_none() && escape.is_none() {
			return find(self.rest, self.terminator);
		}
		let bytes = self.rest;
		let sep = self.spec.field_terminated_by.as_bytes();
		let starting_by = self.spec.line_starting_by.as_bytes();
		let mut pos = 0;
		// No field starts before the line's `LINES STARTING BY` text, and a line without it is
		// skipped whole.
		if !starting_by.is_empty() {
			let term = find(bytes, self.terminator);
			match find(bytes, starting_by) {
				Some(start) if term.is_none_or(|term| start < term) => {
					pos = start + starting_by.len();
				}
				_ => return term,
			}
		}
		let mut field_start = true;
		let mut enclosed = false;
		while pos < bytes.len() {
			let b = bytes[pos];
			if enclosed {
				if Some(b) == quote {
					if bytes.get(pos + 1).copied() == quote {
						pos += 2;
					} else {
						enclosed = false;
						pos += 1;
					}
				} else if Some(b) == escape {
					pos += 2;
				} else {
					pos += 1;
				}
				continue;
			}
			if field_start && Some(b) == quote {
				enclosed = true;
				field_start = false;
				pos += 1;
				continue;
			}
			field_start = false;
			if Some(b) == escape {
				pos += 2;
			} else if bytes[pos..].starts_with(self.terminator) {
				return Some(pos);
			} else if !sep.is_empty() && bytes[pos..].starts_with(sep) {
				pos += sep.len();
				field_start = true;
			} else {
				pos += 1;
			}
		}
		None
	}

	/// The next line, without its terminator, or `None` past the last one.
	fn next_line(&mut self) -> Option<&'a [u8]> {
		if self.done {
			return None;
		}
		match self.line_end() {
			Some(pos) => {
				let line = &self.rest[..pos];
				self.rest = &self.rest[pos + self.terminator.len()..];
				Some(line)
			}
			None => {
				self.done = true;
				(!self.rest.is_empty()).then_some(self.rest)
			}
		}
	}
}

impl Iterator for LoadDataRows<'_> {
	type Item = Result<Vec<Option<String>>, InvalidField>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			let mut line = self.next_line()?;
			let idx = self.line;
			self.line += 1;
			if idx < self.spec.ignore_lines {
				continue;
			}
			if self.terminator == b"\n"
				&& let Some(stripped) = line.strip_suffix(b"\r")
			{
				line = stripped;
			}
			let starting_by = self.spec.line_starting_by.as_bytes();
			if !starting_by.is_empty() {
				let Some(pos) = find(line, starting_by) else {
					continue;
				};
				line = &line[pos + starting_by.len()..];
			}
			self.row += 1;
			let row = self.row;
			return Some(parse_delimited_line(line, self.spec, self.fields).map_err(
				|(field, bad)| InvalidField {
					row,
					field,
					value: printable(&bad),
				},
			));
		}
	}
}

/// `bytes` as MySQL prints an incorrect string value: at most six bytes, printable ASCII as
/// itself and any other byte as `\xHH`, then `...` when more follow.
fn printable(bytes: &[u8]) -> String {
	const SHOWN: usize = 6;
	let mut out = String::new();
	for &b in bytes.iter().take(SHOWN) {
		if b.is_ascii_graphic() || b == b' ' {
			out.push(b as char);
		} else {
			out.push_str(&format!("\\x{b:02X}"));
		}
	}
	if bytes.len() > SHOWN {
		out.push_str("...");
	}
	out
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
	if needle.len() == 1 {
		return haystack.iter().position(|&b| b == needle[0]);
	}
	haystack.windows(needle.len()).position(|w| w == needle)
}

/// The first `fields` fields of `line`, cut on the spec's field terminator, with enclosing quotes
/// and escapes resolved and `\N` read as NULL. The text after the `fields`th field is not read, so
/// a line holding more fields than that costs no more than one holding exactly that many.
///
/// A field that is not valid UTF-8 once its escapes are resolved fails the line with the field's
/// position and its bytes from the first invalid one.
fn parse_delimited_line(
	bytes: &[u8],
	spec: &LoadDataSpec,
	fields: usize,
) -> Result<Vec<Option<String>>, (usize, Vec<u8>)> {
	let sep = spec.field_terminated_by.as_bytes();
	let quote = spec.field_enclosed_by;
	let escape = spec.field_escaped_by;
	let mut out = Vec::new();
	let mut pos = 0usize;

	while out.len() < fields {
		let mut enclosed = false;
		if let Some(q) = quote
			&& pos < bytes.len()
			&& bytes[pos] == q
		{
			enclosed = true;
			pos += 1;
		}
		let mut cell = Vec::new();
		let mut is_null = false;
		while pos < bytes.len() {
			if !enclosed && !sep.is_empty() && bytes[pos..].starts_with(sep) {
				break;
			}
			if enclosed && Some(bytes[pos]) == quote {
				if pos + 1 < bytes.len() && Some(bytes[pos + 1]) == quote {
					cell.push(bytes[pos]);
					pos += 2;
					continue;
				}
				pos += 1;
				// Advance until separator or end-of-line.
				while pos < bytes.len() && (sep.is_empty() || !bytes[pos..].starts_with(sep)) {
					pos += 1;
				}
				break;
			}
			if Some(bytes[pos]) == escape && pos + 1 < bytes.len() {
				let next = bytes[pos + 1];
				if !enclosed && next == b'N' && cell.is_empty() {
					let after = pos + 2;
					if after == bytes.len() || (!sep.is_empty() && bytes[after..].starts_with(sep))
					{
						is_null = true;
						pos = after;
						break;
					}
				}
				match next {
					b'n' => cell.push(b'\n'),
					b'r' => cell.push(b'\r'),
					b't' => cell.push(b'\t'),
					b'0' => cell.push(0),
					b'b' => cell.push(0x08),
					other => cell.push(other),
				}
				pos += 2;
				continue;
			}
			cell.push(bytes[pos]);
			pos += 1;
		}
		if is_null {
			out.push(None);
		} else {
			match String::from_utf8(cell) {
				Ok(text) => out.push(Some(text)),
				Err(e) => {
					let valid = e.utf8_error().valid_up_to();
					let mut bad = e.into_bytes();
					bad.drain(..valid);
					return Err((out.len(), bad));
				}
			}
		}
		if !sep.is_empty() && bytes[pos..].starts_with(sep) {
			pos += sep.len();
		} else {
			break;
		}
	}
	Ok(out)
}

/// A character set name, written as an identifier, a quoted identifier or a string.
fn parse_charset_name(s: &str) -> Option<(String, &str)> {
	if s.starts_with('\'') || s.starts_with('"') {
		parse_mysql_string(s)
	} else {
		parse_mysql_ident(s)
	}
}

fn next_word(s: &str) -> Option<(&str, &str)> {
	let end = s.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(s.len());
	if end == 0 {
		return None;
	}
	Some((&s[..end], &s[end..]))
}

fn parse_mysql_ident(s: &str) -> Option<(String, &str)> {
	if let Some(rest) = s.strip_prefix('`') {
		let mut out = String::new();
		let mut chars = rest.char_indices().peekable();
		while let Some((idx, ch)) = chars.next() {
			if ch == '`' {
				if let Some(&(_, '`')) = chars.peek() {
					chars.next();
					out.push('`');
				} else {
					return (!out.is_empty()).then(|| (out, &rest[idx + 1..]));
				}
			} else {
				out.push(ch);
			}
		}
		None
	} else {
		let (w, rest) = next_word(s)?;
		Some((w.to_owned(), rest))
	}
}

/// A table name, `tbl` or `db.tbl`, as its database (when named) and its table.
fn parse_mysql_table_ident(s: &str) -> Option<(Option<String>, String, &str)> {
	let (first, rest) = parse_mysql_ident(s)?;
	if let Some(after_dot) = rest.strip_prefix('.') {
		let (second, rest2) = parse_mysql_ident(after_dot)?;
		Some((Some(first), second, rest2))
	} else {
		Some((None, first, rest))
	}
}

fn parse_column_list(s: &str) -> Option<(Vec<String>, &str)> {
	let mut rest = s.strip_prefix('(')?.trim_start();
	let mut cols = Vec::new();
	if let Some(after) = rest.strip_prefix(')') {
		return Some((cols, after));
	}
	loop {
		let (col, after) = parse_mysql_ident(rest)?;
		cols.push(col);
		rest = after.trim_start();
		if let Some(after_comma) = rest.strip_prefix(',') {
			rest = after_comma.trim_start();
		} else if let Some(after_close) = rest.strip_prefix(')') {
			return Some((cols, after_close));
		} else {
			return None;
		}
	}
}

fn parse_mysql_string(s: &str) -> Option<(String, &str)> {
	let quote = s.chars().next()?;
	if quote != '\'' && quote != '"' {
		return None;
	}
	let rest = &s[1..];
	let mut out = String::new();
	let mut chars = rest.char_indices().peekable();
	while let Some((idx, ch)) = chars.next() {
		if ch == '\\' {
			let (_, esc) = chars.next()?;
			match esc {
				'n' => out.push('\n'),
				'r' => out.push('\r'),
				't' => out.push('\t'),
				'0' => out.push('\0'),
				'\\' => out.push('\\'),
				other => out.push(other),
			}
		} else if ch == quote {
			if let Some(&(_, q2)) = chars.peek()
				&& q2 == quote
			{
				chars.next();
				out.push(quote);
			} else {
				return Some((out, &rest[idx + 1..]));
			}
		} else {
			out.push(ch);
		}
	}
	None
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parses_kill_variants() {
		assert_eq!(
			parse_kill("KILL 42;"),
			Some(KillOp {
				query_only: false,
				thread_id: 42
			})
		);
		assert_eq!(
			parse_kill("KILL CONNECTION 7"),
			Some(KillOp {
				query_only: false,
				thread_id: 7
			})
		);
		assert_eq!(
			parse_kill("KILL QUERY 99"),
			Some(KillOp {
				query_only: true,
				thread_id: 99
			})
		);
	}

	#[test]
	fn parses_load_data_local_and_rows() {
		let spec = parse_load_data(
			"LOAD DATA LOCAL INFILE '/tmp/items.csv' REPLACE INTO TABLE `items` \
			 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' \
			 LINES TERMINATED BY '\\n' IGNORE 1 LINES (id, name)",
		)
		.expect("parsed");
		assert!(spec.local);
		assert_eq!(spec.filename, "/tmp/items.csv");
		assert_eq!(spec.mode, LoadDataMode::Replace);
		assert_eq!(spec.database, None);
		assert_eq!(spec.table, "items");
		assert_eq!(spec.field_terminated_by, ",");
		assert_eq!(spec.field_enclosed_by, Some(b'"'));
		assert_eq!(spec.ignore_lines, 1);
		assert_eq!(spec.columns, vec!["id", "name"]);

		let rows: Vec<_> = LoadDataRows::new(b"id,name\n1,\"alpha, inc\"\n2,\\N\n", &spec, 2)
			.collect::<Result<_, _>>()
			.expect("valid rows");
		assert_eq!(
			rows,
			vec![vec![Some("1".into()), Some("alpha, inc".into())], vec![Some("2".into()), None],]
		);
	}

	fn spec_for(sql: &str) -> LoadDataSpec {
		parse_load_data(sql).expect("parsed")
	}

	#[test]
	fn a_qualified_target_keeps_its_database() {
		let spec = spec_for("LOAD DATA LOCAL INFILE 'f' INTO TABLE other_db.items (a)");
		assert_eq!(spec.database.as_deref(), Some("other_db"));
		assert_eq!(spec.table, "items");
		let spec = spec_for("LOAD DATA LOCAL INFILE 'f' INTO TABLE `my.db`.`it``s`");
		assert_eq!(spec.database.as_deref(), Some("my.db"));
		assert_eq!(spec.table, "it`s");
	}

	#[test]
	fn rows_are_cut_lazily_with_crlf_ignore_and_starting_by() {
		let spec = spec_for("LOAD DATA LOCAL INFILE 'f' INTO TABLE t IGNORE 1 LINES (a)");
		let mut rows = LoadDataRows::new(b"head\r\nx\r\n\r\ny", &spec, 1);
		assert_eq!(rows.next(), Some(Ok(vec![Some("x".into())])));
		assert_eq!(rows.next(), Some(Ok(vec![Some(String::new())])));
		assert_eq!(rows.next(), Some(Ok(vec![Some("y".into())])));
		assert_eq!(rows.next(), None);
		assert_eq!(rows.next(), None);

		let spec = spec_for(
			"LOAD DATA LOCAL INFILE 'f' INTO TABLE t FIELDS TERMINATED BY ',' \
			 LINES STARTING BY '>>' TERMINATED BY '||' (a, b)",
		);
		let rows: Vec<_> = LoadDataRows::new(b"skip||>>1,2||noise>>3,4||", &spec, 2)
			.collect::<Result<_, _>>()
			.expect("valid rows");
		assert_eq!(
			rows,
			vec![
				vec![Some("1".into()), Some("2".into())],
				vec![Some("3".into()), Some("4".into())]
			]
		);

		let spec = spec_for("LOAD DATA LOCAL INFILE 'f' INTO TABLE t (a)");
		assert_eq!(LoadDataRows::new(b"", &spec, 1).count(), 0);
		assert_eq!(LoadDataRows::new(b"\n", &spec, 1).count(), 1);
	}

	#[test]
	fn a_terminator_inside_an_enclosed_field_or_after_the_escape_stays_in_its_line() {
		let spec = spec_for(
			"LOAD DATA LOCAL INFILE 'f' INTO TABLE t FIELDS TERMINATED BY ',' \
			 ENCLOSED BY '\"' (a, b)",
		);
		let rows: Vec<_> = LoadDataRows::new(
			b"1,\"hello\nworld\"\n2,\"say \"\"hi\"\"\nthen, go\"\n3,plain\\\nnext\n\"x\ny\",\"\"\n",
			&spec,
			2,
		)
		.collect::<Result<_, _>>()
		.expect("valid rows");
		assert_eq!(
			rows,
			vec![
				vec![Some("1".into()), Some("hello\nworld".into())],
				vec![Some("2".into()), Some("say \"hi\"\nthen, go".into())],
				vec![Some("3".into()), Some("plain\nnext".into())],
				vec![Some("x\ny".into()), Some(String::new())],
			]
		);

		// An enclosing character that does not open a field is plain text, and a multi-byte
		// terminator inside an enclosed field after `LINES STARTING BY` stays in its line too.
		let spec = spec_for(
			"LOAD DATA LOCAL INFILE 'f' INTO TABLE t FIELDS TERMINATED BY ',' \
			 ENCLOSED BY '\"' LINES STARTING BY '>' TERMINATED BY '||' (a, b)",
		);
		let rows: Vec<_> = LoadDataRows::new(b"no||>a\"b,\"c||d\"||>1,2||", &spec, 2)
			.collect::<Result<_, _>>()
			.expect("valid rows");
		assert_eq!(
			rows,
			vec![
				vec![Some("a\"b".into()), Some("c||d".into())],
				vec![Some("1".into()), Some("2".into())]
			]
		);
	}

	#[test]
	fn a_row_holds_no_more_fields_than_the_columns_it_loads() {
		let spec = spec_for(
			"LOAD DATA LOCAL INFILE 'f' INTO TABLE t FIELDS TERMINATED BY ',' \
			 OPTIONALLY ENCLOSED BY '\"' (a, b)",
		);
		let rows: Vec<_> =
			LoadDataRows::new(b"1,2,3,4,5\n\"a,b\",c,d\n\\N,\"x\"\"y\",z\nonly\n", &spec, 2)
				.collect::<Result<_, _>>()
				.expect("valid rows");
		assert_eq!(
			rows,
			vec![
				vec![Some("1".into()), Some("2".into())],
				vec![Some("a,b".into()), Some("c".into())],
				vec![None, Some("x\"y".into())],
				vec![Some("only".into())],
			]
		);

		// A line of nothing but field terminators decodes no field past the ones loaded.
		let mut wide = b"i".to_vec();
		wide.resize(100_001, b',');
		let row = LoadDataRows::new(&wide, &spec, 2).next().expect("one row").expect("valid row");
		assert_eq!(row, vec![Some("i".into()), Some(String::new())]);
		assert_eq!(parse_delimited_line(b",,,", &spec, 0), Ok(Vec::new()));
	}

	#[test]
	fn the_declared_character_set_is_kept_and_classified() {
		for (sql, name, cs) in [
			("LOAD DATA LOCAL INFILE 'f' INTO TABLE t (a)", None, FileCharset::Utf8),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARACTER SET utf8mb4",
				Some("utf8mb4"),
				FileCharset::Utf8,
			),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARSET UTF8",
				Some("UTF8"),
				FileCharset::Utf8,
			),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARACTER SET 'utf8mb3'",
				Some("utf8mb3"),
				FileCharset::Utf8,
			),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARACTER SET DEFAULT",
				Some("DEFAULT"),
				FileCharset::Utf8,
			),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARACTER SET binary",
				Some("binary"),
				FileCharset::Unsupported,
			),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARACTER SET `latin1` (a)",
				Some("latin1"),
				FileCharset::Unsupported,
			),
			(
				"LOAD DATA LOCAL INFILE 'f' INTO TABLE t CHARSET nope",
				Some("nope"),
				FileCharset::Unknown,
			),
		] {
			let spec = spec_for(sql);
			assert_eq!(spec.charset.as_deref(), name, "{sql}");
			assert_eq!(file_charset(spec.charset.as_deref()), cs, "{sql}");
		}
	}

	#[test]
	fn a_field_that_is_not_utf8_fails_its_row() {
		let spec = spec_for(
			"LOAD DATA LOCAL INFILE 'f' INTO TABLE t FIELDS TERMINATED BY ',' IGNORE 1 LINES (a, b)",
		);
		// The header line and the fields past the loaded ones are not decoded.
		let mut rows = LoadDataRows::new(b"h\xff\n1,\xc3\xa9\n2,a\xffbcdefgh,\xfe\n", &spec, 2);
		assert_eq!(rows.next(), Some(Ok(vec![Some("1".into()), Some("\u{e9}".into())])));
		assert_eq!(
			rows.next(),
			Some(Err(InvalidField {
				row: 2,
				field: 1,
				value: "\\xFFbcdef...".into()
			}))
		);
		// An escaped byte is checked once its escape is resolved.
		assert_eq!(
			LoadDataRows::new(b"x\n\\\xe9,x\n", &spec, 2).next(),
			Some(Err(InvalidField {
				row: 1,
				field: 0,
				value: "\\xE9".into()
			}))
		);
	}
}
