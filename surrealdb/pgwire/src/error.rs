use std::fmt;

use surrealdb_types::{
	AlreadyExistsError, Error as TypesError, ErrorDetails, NotFoundError, QueryError,
	ValidationError,
};

/// Optional structured fields for an ErrorResponse or NoticeResponse.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct PgErrorFields {
	pub(super) severity_override: Option<&'static str>,
	pub(super) detail: Option<String>,
	pub(super) hint: Option<String>,
	pub(super) position: Option<u32>,
	pub(super) internal_position: Option<u32>,
	pub(super) internal_query: Option<String>,
	pub(super) where_ctx: Option<String>,
	pub(super) schema_name: Option<String>,
	pub(super) table_name: Option<String>,
	pub(super) column_name: Option<String>,
	pub(super) data_type_name: Option<String>,
	pub(super) constraint_name: Option<String>,
	pub(super) file: Option<&'static str>,
	pub(super) line: Option<u32>,
	pub(super) routine: Option<&'static str>,
}

/// A wire-level error: a SQLSTATE code plus a human-readable message,
/// rendered to the client as an ErrorResponse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgError {
	pub(super) code: &'static str,
	pub(super) message: String,
	/// FATAL errors terminate the connection (startup/auth failures,
	/// protocol violations); ERROR errors leave the session usable.
	pub(super) fatal: bool,
	pub(super) fields: Option<Box<PgErrorFields>>,
}

impl fmt::Display for PgError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}: {}", self.code, self.message)
	}
}

impl std::error::Error for PgError {}

impl PgError {
	pub(super) fn new(code: &'static str, message: impl Into<String>) -> Self {
		Self {
			code,
			message: message.into(),
			fatal: false,
			fields: None,
		}
	}

	fn fields_mut(&mut self) -> &mut PgErrorFields {
		self.fields.get_or_insert_with(Box::default)
	}

	/// Mark this error as connection-terminating.
	pub(super) fn fatal(mut self) -> Self {
		self.fatal = true;
		self
	}

	pub(super) fn severity(&self) -> &'static str {
		if let Some(fields) = &self.fields
			&& let Some(s) = fields.severity_override
		{
			s
		} else if self.fatal {
			"FATAL"
		} else {
			"ERROR"
		}
	}

	#[allow(dead_code)]
	pub(super) fn with_severity(mut self, severity: &'static str) -> Self {
		self.fields_mut().severity_override = Some(severity);
		self
	}

	pub(super) fn with_detail(mut self, detail: impl Into<String>) -> Self {
		self.fields_mut().detail = Some(detail.into());
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_hint(mut self, hint: impl Into<String>) -> Self {
		self.fields_mut().hint = Some(hint.into());
		self
	}

	pub(super) fn with_position(mut self, position: u32) -> Self {
		self.fields_mut().position = Some(position);
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_internal_position(mut self, pos: u32) -> Self {
		self.fields_mut().internal_position = Some(pos);
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_internal_query(mut self, query: impl Into<String>) -> Self {
		self.fields_mut().internal_query = Some(query.into());
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_where(mut self, where_ctx: impl Into<String>) -> Self {
		self.fields_mut().where_ctx = Some(where_ctx.into());
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_schema(mut self, schema: impl Into<String>) -> Self {
		self.fields_mut().schema_name = Some(schema.into());
		self
	}

	pub(super) fn with_table(mut self, table: impl Into<String>) -> Self {
		self.fields_mut().table_name = Some(table.into());
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_column(mut self, column: impl Into<String>) -> Self {
		self.fields_mut().column_name = Some(column.into());
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_data_type(mut self, data_type: impl Into<String>) -> Self {
		self.fields_mut().data_type_name = Some(data_type.into());
		self
	}

	pub(super) fn with_constraint(mut self, constraint: impl Into<String>) -> Self {
		self.fields_mut().constraint_name = Some(constraint.into());
		self
	}

	#[allow(dead_code)]
	pub(super) fn with_file_line_routine(
		mut self,
		file: &'static str,
		line: u32,
		routine: &'static str,
	) -> Self {
		let fields = self.fields_mut();
		fields.file = Some(file);
		fields.line = Some(line);
		fields.routine = Some(routine);
		self
	}

	pub(super) fn detail(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.detail.as_deref())
	}

	pub(super) fn hint(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.hint.as_deref())
	}

	pub(super) fn position(&self) -> Option<u32> {
		self.fields.as_ref().and_then(|f| f.position)
	}

	pub(super) fn internal_position(&self) -> Option<u32> {
		self.fields.as_ref().and_then(|f| f.internal_position)
	}

	pub(super) fn internal_query(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.internal_query.as_deref())
	}

	pub(super) fn where_ctx(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.where_ctx.as_deref())
	}

	pub(super) fn schema_name(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.schema_name.as_deref())
	}

	pub(super) fn table_name(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.table_name.as_deref())
	}

	pub(super) fn column_name(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.column_name.as_deref())
	}

	pub(super) fn data_type_name(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.data_type_name.as_deref())
	}

	pub(super) fn constraint_name(&self) -> Option<&str> {
		self.fields.as_ref().and_then(|f| f.constraint_name.as_deref())
	}

	pub(super) fn file(&self) -> Option<&'static str> {
		self.fields.as_ref().and_then(|f| f.file)
	}

	pub(super) fn line(&self) -> Option<u32> {
		self.fields.as_ref().and_then(|f| f.line)
	}

	pub(super) fn routine(&self) -> Option<&'static str> {
		self.fields.as_ref().and_then(|f| f.routine)
	}

	/// `53300 too_many_connections`
	#[cfg(feature = "listener")]
	pub(super) fn too_many_connections() -> Self {
		Self::new("53300", "sorry, too many clients already").fatal()
	}

	/// `57P05`-style authentication timeout.
	pub(super) fn auth_timeout() -> Self {
		Self::new("57P05", "terminating connection due to authentication timeout").fatal()
	}

	/// Map an error returned by `Transaction::commit` or `Transaction::run_pre_commit_checks`:
	/// deferred foreign-key checks report `23503` with table and constraint fields, serialization
	/// conflicts report `40001`, and other datastore failures report `XX000`.
	pub(super) fn from_commit_error(err: &anyhow::Error) -> Self {
		let msg = err.to_string();
		if let Some(violation) = foreign_key_violation(&msg) {
			return Self::new("23503", violation.message)
				.with_table(violation.table)
				.with_constraint(violation.constraint);
		}
		let lower = msg.to_ascii_lowercase();
		if lower.contains("transaction conflict")
			|| lower.contains("serialization")
			|| lower.contains("conflict")
		{
			return Self::new("40001", msg);
		}
		Self::internal(msg)
	}

	/// `08P01 protocol_violation`
	pub(super) fn protocol(message: impl Into<String>) -> Self {
		Self::new("08P01", message)
	}

	/// `22P02 invalid_text_representation` — a client-supplied value could not
	/// be parsed as its declared type.
	pub(super) fn invalid_text(message: impl Into<String>) -> Self {
		Self::new("22P02", message)
	}

	/// `0A000 feature_not_supported`
	pub(super) fn feature_not_supported(message: impl Into<String>) -> Self {
		Self::new("0A000", message)
	}

	/// `28P01 invalid_password`
	pub(super) fn invalid_password(message: impl Into<String>) -> Self {
		Self::new("28P01", message)
	}

	/// `42501 insufficient_privilege`
	pub(super) fn insufficient_privilege(message: impl Into<String>) -> Self {
		Self::new("42501", message)
	}

	/// `57P03 cannot_connect_now`
	pub(super) fn cannot_connect_now(message: impl Into<String>) -> Self {
		Self::new("57P03", message)
	}

	/// `42601 syntax_error`
	pub(super) fn syntax(message: impl Into<String>) -> Self {
		Self::new("42601", message)
	}

	/// The refusal of a text the PostgreSQL parser does not read, with the SQLSTATE
	/// [`parse_error_sqlstate`] gives it.
	pub(super) fn parse(err: &surrealdb_pgsql::ParseError) -> Self {
		let message = err.to_string();
		Self::new(parse_error_sqlstate(&message), message)
	}

	/// `25P02 in_failed_sql_transaction`
	pub(super) fn in_failed_transaction(message: impl Into<String>) -> Self {
		Self::new("25P02", message)
	}

	/// `25P01 no_active_sql_transaction`
	pub(super) fn no_active_transaction(message: impl Into<String>) -> Self {
		Self::new("25P01", message)
	}

	/// `3B001 invalid_savepoint_specification`
	pub(super) fn invalid_savepoint(message: impl Into<String>) -> Self {
		Self::new("3B001", message)
	}

	/// `42704 undefined_object` — e.g. an unknown configuration parameter.
	pub(super) fn undefined_object(message: impl Into<String>) -> Self {
		Self::new("42704", message)
	}

	/// `55P02 cant_change_runtime_param`
	pub(super) fn cant_change_runtime_param(message: impl Into<String>) -> Self {
		Self::new("55P02", message)
	}

	/// `22023 invalid_parameter_value`
	pub(super) fn invalid_parameter_value(message: impl Into<String>) -> Self {
		Self::new("22023", message)
	}

	/// `42P01 undefined_table`
	pub(super) fn undefined_table(message: impl Into<String>) -> Self {
		Self::new("42P01", message)
	}

	/// The error of a table name that `resolve_pgsql_table_name` refuses: `42501` for the table
	/// the SQL front end keeps its own rows in, and `42P01` for every other name.
	pub(super) fn unresolved_table(error: &surrealdb_sqlplan::PlanError) -> Self {
		if let surrealdb_sqlplan::PlanError::InsufficientPrivilege(_) = error {
			Self::new("42501", error.to_string())
		} else {
			Self::undefined_table(error.to_string())
		}
	}

	/// `26000 invalid_sql_statement_name`
	pub(super) fn invalid_statement(name: &str) -> Self {
		Self::new("26000", format!("prepared statement \"{name}\" does not exist"))
	}

	/// `42P05 duplicate_prepared_statement`
	pub(super) fn duplicate_statement(name: &str) -> Self {
		Self::new("42P05", format!("prepared statement \"{name}\" already exists"))
	}

	/// `34000 invalid_cursor_name`
	pub(super) fn invalid_cursor(name: &str) -> Self {
		Self::new("34000", format!("portal \"{name}\" does not exist"))
	}

	/// `54000 program_limit_exceeded`
	pub(super) fn too_many_prepared(kind: &str) -> Self {
		Self::new("54000", format!("too many {kind} on this connection"))
	}

	/// `3D000 invalid_catalog_name`
	pub(super) fn invalid_catalog_name(message: impl Into<String>) -> Self {
		Self::new("3D000", message)
	}

	/// `XX000 internal_error`
	pub(super) fn internal(message: impl Into<String>) -> Self {
		Self::new("XX000", message)
	}

	/// `23505 unique_violation`
	/// `23505 unique_violation`
	#[allow(dead_code)]
	pub(super) fn already_exists(message: impl Into<String>) -> Self {
		Self::new("23505", message)
	}

	/// `42P07 duplicate_table`
	#[allow(dead_code)]
	pub(super) fn duplicate_table(message: impl Into<String>) -> Self {
		Self::new("42P07", message)
	}

	/// `57014 query_canceled`
	#[allow(dead_code)]
	pub(super) fn query_canceled(message: impl Into<String>) -> Self {
		Self::new("57014", message)
	}

	/// `40001 serialization_failure`
	#[allow(dead_code)]
	pub(super) fn serialization_failure(message: impl Into<String>) -> Self {
		Self::new("40001", message)
	}

	/// `23502 not_null_violation`
	#[allow(dead_code)]
	pub(super) fn not_null_violation(message: impl Into<String>) -> Self {
		Self::new("23502", message)
	}

	/// `23514 check_violation`
	#[allow(dead_code)]
	pub(super) fn check_violation(message: impl Into<String>) -> Self {
		Self::new("23514", message)
	}

	/// `23503 foreign_key_violation`
	#[allow(dead_code)]
	pub(super) fn foreign_key_violation(message: impl Into<String>) -> Self {
		Self::new("23503", message)
	}

	/// `22012 division_by_zero`
	#[allow(dead_code)]
	pub(super) fn division_by_zero(message: impl Into<String>) -> Self {
		Self::new("22012", message)
	}

	/// `42703 undefined_column`
	#[allow(dead_code)]
	pub(super) fn undefined_column(message: impl Into<String>) -> Self {
		Self::new("42703", message)
	}
}

/// What the message of a statement the PostgreSQL parser refuses starts with.
const PARSE_ERROR_HEAD: &str = "PostgreSQL parse error: ";

/// The SQLSTATE of a text the PostgreSQL parser refuses with `message`, as PostgreSQL's lexer
/// classes it: a `\u` or `\U` escape with too few hex digits is `22025 invalid_escape_sequence`,
/// a zero character, which PostgreSQL refuses as an invalid byte of the encoding, is
/// `22021 character_not_in_repertoire`, and every other refusal is `42601 syntax_error`.
pub(super) fn parse_error_sqlstate(message: &str) -> &'static str {
	if message.contains("invalid unicode escape sequence in string literal") {
		"22025"
	} else if message.contains("null character not permitted in string literal") {
		"22021"
	} else {
		"42601"
	}
}

/// The planner's own message in the text of a planner error.
///
/// The datastore reports a planner failure as a validation error whose message is
/// `<dialect> <statement> lowering error: <the planner's message>`, where the dialect is
/// `PostgreSQL` or `MySQL` and the statement is one upper-case word. A prepared statement that the
/// planner refuses at Parse carries the planner's message alone. Any other text is returned
/// whole, so a message that only holds `lowering error: ` is not read as a planner error.
fn planner_message(message: &str) -> &str {
	match message.split_once(" lowering error: ") {
		Some((head, reason)) if is_lowering_head(head) => reason,
		_ => message,
	}
}

fn is_lowering_head(head: &str) -> bool {
	let mut words = head.split(' ');
	match (words.next(), words.next(), words.next()) {
		(Some("PostgreSQL" | "MySQL"), Some(statement), None) => {
			!statement.is_empty() && statement.bytes().all(|byte| byte.is_ascii_uppercase())
		}
		_ => false,
	}
}

/// How the planner words the errors that name something from the client's statement, with the
/// code it chose for each (`PlanError::pg_sqlstate`): the text before the name, the text after it,
/// and the SQLSTATE. A message is one of these when it starts and ends with that text, so what the
/// name holds does not decide which error it is.
const NAMED_PLANNER_ERRORS: &[(&str, &str, &str)] = &[
	("schema or table \"", "\" does not exist", "42P01"),
	("missing FROM-clause entry for table \"", "\"", "42P01"),
	("relation \"", " clause not found in FROM clause", "42P01"),
	("column \"", "\" does not exist", "42703"),
	("column reference \"", "\" is ambiguous", "42702"),
	("GROUP BY position ", " is not in select list", "42P10"),
	("ORDER BY position ", " is not in select list", "42P10"),
	("for SELECT DISTINCT, ORDER BY expressions must appear in select list", "", "42P10"),
	(
		"in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
		"",
		"42P10",
	),
	(
		"column \"",
		"\" must appear in the GROUP BY clause or be used in an aggregate function",
		"42803",
	),
	("aggregate functions are not allowed in ", "", "42803"),
	("aggregate function calls cannot be nested", "", "42803"),
	("window functions are not allowed in ", "", "42P20"),
	("cannot override PARTITION BY clause of window \"", "\"", "42P20"),
	("cannot override ORDER BY clause of window \"", "\"", "42P20"),
	("cannot copy window \"", "\" because it has a frame clause", "42P20"),
	("function \"", "\" does not exist", "42883"),
	("function \"", " were provided", "42883"),
	("function \"", "\" must be called with an OVER clause", "42809"),
	("ORDER BY specified, but ", " is not an aggregate function", "42809"),
	("\"", "\" is not a table", "42809"),
	("\"", "\" is not a view", "42809"),
	("\"", "\" is not a materialized view", "42809"),
	("\"", "\" is not a table or materialized view", "42809"),
	("cannot change materialized view \"", "\"", "42809"),
	("ALTER action ", "\"", "42809"),
	("\"", "\" is not an index", "42809"),
	("index \"", "\" does not exist", "42704"),
	("schema \"", "\" does not exist", "3F000"),
	("there is no unique constraint matching given keys for referenced table \"", "\"", "42830"),
	("number of referencing and referenced columns for foreign key disagree", "", "42830"),
	("foreign key referenced-columns list must not contain duplicates", "", "42701"),
	("foreign key constraint \"", "\" cannot be implemented", "42804"),
	("cannot drop index ", " requires it", "2BP01"),
	("cannot drop table ", " because other objects depend on it", "2BP01"),
	("cannot drop sequence ", " because other objects depend on it", "2BP01"),
	("unrecognized configuration parameter \"", "\"", "42704"),
	("operator class \"", "\"", "42704"),
	("data type ", "\"", "42704"),
	("extension \"", "\" is not available", "58P01"),
	("permission denied for table ", "", "42501"),
	("permission denied for column ", "", "42501"),
	("permission denied: ", "", "42501"),
	("policy \"", "\" does not exist", "42704"),
	("planning error: policy \"", "\" does not exist", "42704"),
	("policy \"", "\" already exists", "42710"),
	("only WITH CHECK expression allowed for INSERT", "", "42601"),
	("planning error: only WITH CHECK expression allowed for INSERT", "", "42601"),
	("infinite recursion detected in policy for relation \"", "\"", "42P17"),
	("only USING expression allowed for ", "", "42601"),
	("planning error: only USING expression allowed for ", "", "42601"),
	("type \"", "\" does not exist", "42704"),
	("constraint \"", "\" already exists", "42710"),
	("check constraint \"", "\" already exists", "42710"),
	("relation \"", "\" already exists", "42P07"),
	("schema \"", "\" already exists", "42P06"),
	("enum label \"", "\" used more than once", "42710"),
	("column \"", "\" specified more than once", "42701"),
	("WITH query name \"", "\" specified more than once", "42712"),
	("cannot insert a non-DEFAULT value into column \"", "\"", "428C9"),
	("column \"", "\" can only be updated to DEFAULT", "428C9"),
];

/// The SQLSTATE of a refusal of the engine to define a sequence that is already there (`42P07`),
/// to remove or draw from one that is not (`42P01`), or to read `currval`/`lastval` before any
/// value was drawn or set in the session (`55000`). Any other message gives `None`. As for
/// [`engine_sqlstate`], a message is read by the text it starts and ends with, which the client's
/// own names do not choose.
fn sequence_sqlstate(message: &str) -> Option<&'static str> {
	if (message.starts_with("currval of sequence \"")
		|| message == "lastval is not yet defined in this session")
		&& message.ends_with("is not yet defined in this session")
	{
		return Some("55000");
	}
	if !message.starts_with("The sequence '") {
		return None;
	}
	if message.ends_with("' already exists") {
		Some("42P07")
	} else if message.ends_with("' does not exist") {
		Some("42P01")
	} else {
		None
	}
}

/// The SQLSTATE of a refusal of the engine to define, alter or remove a type, which a domain, a
/// composite type and an enum all are:
/// - a type whose name is taken is `42710`, and one that does not exist is `42704`;
/// - a type that a column, a function or another type still names is `2BP01`;
/// - an enum value added that the type already holds is `42710`, one renamed that it does not hold
///   is `22023`, and a value edit of a type that is no enum is `42809`;
/// - `DROP DOMAIN` of a type that is no domain, and `DROP TYPE` of a domain, are `42809`;
/// - an enum past the number of labels a type can hold is `54000`.
///
/// Any other message gives `None`. As for [`engine_sqlstate`], a message is read by the text it
/// starts and ends with, which the client's own names do not choose.
fn user_type_sqlstate(message: &str) -> Option<&'static str> {
	let refusal = message.strip_prefix("Invalid statement: ").unwrap_or(message);
	if refusal.starts_with("Cannot change the type '")
		&& refusal.contains(" holds a value it does not admit: ")
	{
		// NULL or NONE ends the refusal only when it is the whole value held. Refused by the
		// type's body it is a NOT NULL violation; refused by one of the type's checks it is a
		// CHECK violation, as any other value is.
		let absent =
			refusal.ends_with(" but found `NULL`") || refusal.ends_with(" but found `NONE`");
		let checked =
			refusal.contains(" failed)` but found `") || refusal.contains(" failed with: ");
		return Some(if absent && !checked {
			"23502"
		} else {
			"23514"
		});
	}
	if refusal.starts_with("The type '") {
		if refusal.contains("' already has the value '") {
			return Some("42710");
		}
		if refusal.contains("' has no value '") {
			return Some("22023");
		}
		if refusal.ends_with(" is not a union of string labels, so it has no values to alter") {
			return Some("42809");
		}
		if refusal.ends_with("' is not a domain; remove it with DROP TYPE")
			|| refusal.ends_with("' is a domain; remove it with DROP DOMAIN")
		{
			return Some("42809");
		}
		if refusal.contains(" a union holds at most ") {
			return Some("54000");
		}
	}
	if message.starts_with("The type '") && message.ends_with("' already exists") {
		Some("42710")
	} else if message.starts_with("The type '") && message.ends_with("' does not exist") {
		Some("42704")
	} else if message.starts_with("Invalid statement: Cannot remove the type '") {
		Some("2BP01")
	} else {
		None
	}
}

/// The SQLSTATE of a refusal by the SQL planner, which is the code the planner chose for it
/// (`PlanError::pg_sqlstate`). A feature the planner does not lower is `0A000`, a text it cannot
/// read as a value of the type it must have is `22P02`, an operator that has no definition for
/// its operand types is `42883`, a value beyond the range of its type is `22003` and a
/// constraint the table does not have is `42704`; a table, column, function or position the
/// statement names wrongly has the code of that kind of error ([`NAMED_PLANNER_ERRORS`]). Any
/// other message gives `None`.
fn planner_sqlstate(message: &str) -> Option<&'static str> {
	let reason = planner_message(message);
	if unsupported_construct(message).is_some() {
		Some("0A000")
	} else if reason.starts_with("invalid input syntax for type: ") {
		Some("22P02")
	} else if reason.starts_with("operator does not exist: ") {
		Some("42883")
	} else if reason.starts_with("operator is not unique: ") {
		Some("42725")
	} else if is_out_of_range(reason) {
		Some("22003")
	} else if matches!(
		reason,
		"subquery must return only one column"
			| "subquery has too many columns"
			| "subquery has too few columns"
	) {
		Some("42601")
	} else if reason.starts_with("constraint \"") && reason.ends_with("\" does not exist") {
		Some("42704")
	} else if reason.starts_with("invalid parameter value: ") {
		Some("22023")
	} else if is_boolean_operand_mismatch(reason) {
		Some("42804")
	} else if reason.starts_with("data exception: ") {
		Some("22000")
	} else if reason.starts_with("program limit exceeded: ") {
		Some("54000")
	} else {
		NAMED_PLANNER_ERRORS
			.iter()
			.find(|(before, after, _)| {
				reason.strip_prefix(before).is_some_and(|rest| rest.ends_with(after))
			})
			.map(|(_, _, code)| *code)
	}
}

/// Whether `reason` is the planner's refusal of an operand that is no boolean where one is read:
/// `argument of <CHECK, NOT, AND, OR, IS TRUE, ...> must be type boolean, not type <type>`.
fn is_boolean_operand_mismatch(reason: &str) -> bool {
	reason.strip_prefix("argument of ").is_some_and(|rest| {
		rest.split_once(" must be type boolean, not type ")
			.is_some_and(|(operator, found)| !operator.is_empty() && !found.is_empty())
	})
}

/// Whether `reason` is the planner's refusal of a value beyond the range of its type: an integer
/// type's `<type> out of range`, `numeric field overflow`, a float's `value out of range:
/// overflow` or `underflow`, and a text constant's `value "<text>" is out of range for type
/// <type>`.
fn is_out_of_range(reason: &str) -> bool {
	matches!(
		reason,
		"smallint out of range"
			| "integer out of range"
			| "bigint out of range"
			| "numeric field overflow"
			| "value out of range: overflow"
			| "value out of range: underflow"
	) || reason
		.strip_prefix("value \"")
		.and_then(|rest| rest.rsplit_once("\" is out of range for type "))
		.is_some_and(|(_, type_name)| matches!(type_name, "smallint" | "integer" | "bigint"))
}

/// The kind of construct the planner refused as unsupported, from the text of a planner error:
/// `unsupported expression` or `unsupported statement`, and `None` for any other message.
///
/// The planner's message goes on to describe the construct from the client's statement, so the
/// kind alone is what a counter or a log line may carry.
pub(super) fn unsupported_construct(message: &str) -> Option<&'static str> {
	let reason = planner_message(message);
	["unsupported expression", "unsupported statement"]
		.into_iter()
		.find(|kind| reason.strip_prefix(kind).is_some_and(|rest| rest.starts_with(": ")))
}

/// The SQLSTATE of a write the engine refuses for a constraint of the table. The engine words these
/// refusals as text that no kind of `ErrorDetails` tells apart from other failures:
/// - a UNIQUE index that already holds the key, whether the message names the record and value in
///   conflict or withholds them from a caller who may not read them, is `23505`;
/// - a NULL, or no value, for a field that admits neither is `23502`;
/// - any other value that is not of the type of its field is `42804`. The engine refuses a value of
///   another type even when its text would read as the field's type, so the refusal is a datatype
///   mismatch and not an invalid text representation;
/// - a vector function over vectors of different dimensions is `22000`, as `different vector
///   dimensions` is in pgvector.
///
/// Any other message gives `None`.
///
/// A message is read by the text the engine starts or ends it with, never by a word anywhere in
/// it: the rest of a message quotes the client's own values, which must not choose the code.
/// The end of the engine's refusal of a value by the assertion a `NOT NULL` column lowers to.
const NOT_NULL_ASSERTION_TAIL: &str =
	" but field must conform to: $value != NONE AND $value != NULL";

fn engine_sqlstate(message: &str) -> Option<&'static str> {
	if message.starts_with("Database index `") && message.contains("` already contains ") {
		Some("23505")
	} else if message.starts_with("Couldn't coerce value for field `") {
		// NULL or NONE ends the message only when it is the whole value written to the field. An
		// element of an array or an object is followed by where in the field it was found, and is
		// a value of the wrong type for that element.
		if message.ends_with(" but found `NULL`") || message.ends_with(" but found `NONE`") {
			Some("23502")
		} else if message.contains(" failed)` but found `") || message.contains(" failed with: ") {
			// A value of a named type that one of the type's checks refuses: a domain's CHECK.
			Some("23514")
		} else {
			Some("42804")
		}
	} else if (message.starts_with("Found NULL for field `")
		|| message.starts_with("Found NONE for field `"))
		&& message.ends_with(NOT_NULL_ASSERTION_TAIL)
	{
		// A NULL or omitted value a `NOT NULL` column's assertion refuses, over a type that admits
		// NULL.
		Some("23502")
	} else if message.starts_with("Cannot execute INSERT statement where property 'id' is: NULL")
		|| message.starts_with("Cannot execute INSERT statement where property 'id' is: NONE")
	{
		// A NULL written to a record-id primary-key column.
		Some("23502")
	} else if message.starts_with("Cannot generate a record id of type `") {
		// A row written without the value of a key that the engine cannot make up.
		Some("23502")
	} else if message.starts_with("Could not cast into `") {
		// Text written to a typed column that does not read as the column's type.
		Some("42804")
	} else if message.starts_with("Incorrect arguments for function vector::")
		&& message.ends_with("must be of the same dimension.")
	{
		// A distance between vectors of different dimensions.
		Some("22000")
	} else {
		sql_type_sqlstate(message)
	}
}

/// The SQLSTATE of the engine's refusal to change a field under the rows or the index it holds:
/// `0A000`. PostgreSQL makes the change, so the refusal is a feature this listener lacks, not a
/// fault of the statement. The refusal opens the message (a migration the engine will not run, a
/// type change a table that enforces migrations will not make unmigrated), before the client's
/// table and field names, so only its start is read. Any other message gives `None`.
fn migration_refusal_sqlstate(message: &str) -> Option<&'static str> {
	let refusal = message.strip_prefix("Invalid statement: ").unwrap_or(message);
	(refusal.starts_with("Cannot migrate field `") || refusal.starts_with("Cannot change field `"))
		.then_some("0A000")
}

/// The SQLSTATE of a value that does not fit its field's declared SQL type. The reason opens the
/// message (`DocError::FieldSqlType`), before the client's field name and declared type, so only
/// its start is read. Any other message gives `None`.
fn sql_type_sqlstate(message: &str) -> Option<&'static str> {
	if message.starts_with("value too long for type ")
		|| message.starts_with("bit string too long for type ")
	{
		Some("22001")
	} else if message.starts_with("bit string length ") {
		Some("22026")
	} else if message.starts_with("invalid binary digit in a bit string: ") {
		Some("22P02")
	} else if message.starts_with("numeric field overflow ") {
		Some("22003")
	} else if message.starts_with("date/time field value out of range") {
		Some("22008")
	} else if message.starts_with("JSON cannot hold a ") {
		Some("22032")
	} else if message.starts_with("time zone \"") && message.ends_with("\" not recognized") {
		Some("22023")
	} else if message.starts_with("malformed array literal: ") {
		Some("22P02")
	} else {
		None
	}
}

/// Whether `message` is one that the lowering of a `CHECK` constraint throws: a write that makes
/// the condition false, or an existing row that does.
fn is_check_violation(message: &str) -> bool {
	message.contains("violates check constraint") || message.contains("is violated by some row")
}

/// The SQLSTATE of the engine's refusal to define an object whose name is taken, from the
/// lower-cased message:
/// - a field (column) is `42701` (`duplicate_column`);
/// - an event, analyzer, function, parameter, user, access method, sequence, or type is `42710`
///   (`duplicate_object`);
/// - a table, index, or relation is `42P07` (`duplicate_table`);
/// - anything else is a key that is already held, `23505` (`unique_violation`).
fn already_exists_sqlstate(lower: &str) -> &'static str {
	if lower.starts_with("the field ") {
		"42701"
	} else if lower.starts_with("the event ")
		|| lower.starts_with("the analyzer ")
		|| lower.starts_with("the function ")
		|| lower.starts_with("the param ")
		|| lower.starts_with("the user ")
		|| lower.starts_with("the access ")
		|| lower.starts_with("the sequence ")
		|| lower.starts_with("the type ")
	{
		"42710"
	} else if lower.starts_with("the table ")
		|| lower.starts_with("the index ")
		|| lower.contains("table")
		|| lower.contains("relation")
	{
		"42P07"
	} else {
		"23505"
	}
}

/// The SQLSTATE of an error a query raised with `THROW`: the code PostgreSQL gives the error a SQL
/// function lowering throws, from the text after the engine's own prefix, and `P0001`
/// (`raise_exception`) for any other.
fn thrown_sqlstate(message: &str) -> &'static str {
	let Some(thrown) = message.strip_prefix("An error occurred: ") else {
		return "P0001";
	};
	match thrown {
		"negative substring length not allowed" => "22011",
		"division by zero" => "22012",
		"cannot take logarithm of zero" | "cannot take logarithm of a negative number" => "2201E",
		"field position must not be zero" => "22023",
		// `current_setting(name)` when `name` is not registered and `missing_ok` is false.
		param if param.starts_with("unrecognized configuration parameter \"") => "42704",
		// `ALTER COLUMN ... SET NOT NULL` over a column that holds NULL.
		nulls
			if nulls.starts_with("column \"")
				&& nulls.contains("\" of relation \"")
				&& nulls.ends_with("\" contains null values") =>
		{
			"23502"
		}
		unit if unit.starts_with("unit \"") && unit.contains("\" not recognized for type ") => {
			"22023"
		}
		seq if (seq.starts_with("currval of sequence \"")
			|| seq == "lastval is not yet defined in this session")
			&& seq.ends_with("is not yet defined in this session") =>
		{
			"55000"
		}
		rls if rls.starts_with("new row violates row-level security policy") => "42501",
		// A bounded sequence's `nextval` past its MAXVALUE (or, descending, its MINVALUE), and its
		// `setval` out of its bounds.
		seq if seq.starts_with("nextval: reached maximum value of sequence \"")
			|| seq.starts_with("nextval: reached minimum value of sequence \"") =>
		{
			"2200H"
		}
		seq if seq.starts_with("setval: value ")
			&& seq.contains(" is out of bounds for sequence \"") =>
		{
			"22003"
		}
		_ => "P0001",
	}
}

/// The table of a record id written `table:key`, where a table name that needs it is escaped with
/// backticks or angle brackets and may itself contain a colon.
fn record_table(id: &str) -> Option<String> {
	let (table, _) = match id.chars().next()? {
		open @ ('`' | '\u{27e8}') => {
			let close = if open == '`' {
				'`'
			} else {
				'\u{27e9}'
			};
			let (name, after) = id[open.len_utf8()..].split_once(close)?;
			after.strip_prefix(':')?;
			(name, after)
		}
		_ => id.split_once(':')?,
	};
	(!table.is_empty()).then(|| table.to_owned())
}

/// The unique index a write refused, and the table of the record in conflict when the message names
/// it: `Database index `i` already contains <values>, with record `t:k``. The engine ends the
/// message with the record, so the end is read for it, never the values in the middle. A message
/// that withholds the record from a caller who may not read it names the index only.
fn index_conflict(message: &str) -> Option<(String, Option<String>)> {
	let rest = message.strip_prefix("Database index `")?;
	let (index, rest) = rest.split_once("` already contains ")?;
	let table = rest
		.rsplit_once(", with record `")
		.and_then(|(_, record)| record.strip_suffix('`'))
		.and_then(record_table);
	Some((index.to_owned(), table))
}

/// The text a `THROW` raised, which an event's failure carries after its own prefix
/// (`Error while processing event <name>: `), once for each event that ran inside another.
fn thrown_text(message: &str) -> Option<&str> {
	const MARKER: &str = "An error occurred: ";
	if message.starts_with("Error while processing event ") {
		let at = message.find(MARKER)?;
		Some(&message[at + MARKER.len()..])
	} else {
		message.strip_prefix(MARKER)
	}
}

/// A foreign key violation a key's own checks throw, as PostgreSQL words it.
struct ForeignKeyViolation {
	constraint: String,
	/// The table that holds the key.
	table: String,
	message: String,
}

/// The foreign key violation `message` throws: a write that names no row of the target
/// (`insert or update on table "t" violates foreign key constraint "c"`), which the assertion of a
/// record link and the event of any other key throw, or a delete or change of a row that another
/// refers to (`update or delete on table "p" violates foreign key constraint "c" on table "t"`),
/// which the event of the target throws. The engine's prefix of a thrown error, and an event's,
/// come before either.
fn foreign_key_violation(message: &str) -> Option<ForeignKeyViolation> {
	let thrown = thrown_text(message).unwrap_or(message);
	if let Some(rest) = thrown.strip_prefix("insert or update on table \"") {
		let (table, rest) = rest.split_once("\" violates foreign key constraint \"")?;
		let constraint = rest.strip_suffix('"')?;
		return Some(ForeignKeyViolation {
			constraint: constraint.to_owned(),
			table: table.to_owned(),
			message: format!(
				"insert or update on table \"{table}\" violates foreign key constraint \"{constraint}\""
			),
		});
	}
	let rest = thrown.strip_prefix("update or delete on table \"")?;
	let (target, rest) = rest.split_once("\" violates foreign key constraint \"")?;
	let (constraint, table) = rest.split_once("\" on table \"")?;
	let table = table.strip_suffix('"')?;
	Some(ForeignKeyViolation {
		constraint: constraint.to_owned(),
		table: table.to_owned(),
		message: format!(
			"update or delete on table \"{target}\" violates foreign key constraint \"{constraint}\" on table \"{table}\""
		),
	})
}

/// A check constraint violation thrown by the table's check event or `ALTER TABLE ... ADD CHECK`.
struct CheckViolation {
	table: String,
	constraint: String,
	message: String,
}

/// Extract `(table, constraint, message)` from a `CHECK` constraint violation message:
/// - `new row for relation "t" violates check constraint "c"`
/// - `check constraint "c" of relation "t" is violated by some row`
fn check_violation(message: &str) -> Option<CheckViolation> {
	let thrown = thrown_text(message).unwrap_or(message);
	if let Some(rest) = thrown.strip_prefix("new row for relation \"") {
		let (table, rest) = rest.split_once("\" violates check constraint \"")?;
		let constraint = rest.strip_suffix('"')?;
		return Some(CheckViolation {
			table: table.to_owned(),
			constraint: constraint.to_owned(),
			message: format!(
				"new row for relation \"{table}\" violates check constraint \"{constraint}\""
			),
		});
	}
	if let Some(rest) = thrown.strip_prefix("check constraint \"") {
		let (constraint, rest) = rest.split_once("\" of relation \"")?;
		let table = rest.strip_suffix("\" is violated by some row")?;
		return Some(CheckViolation {
			table: table.to_owned(),
			constraint: constraint.to_owned(),
			message: format!(
				"check constraint \"{constraint}\" of relation \"{table}\" is violated by some row"
			),
		});
	}
	None
}

/// Extract `(table, column)` from a field-level engine error (`23502` or `42804`):
/// - `Found NULL for field `col` on record `tbl:id`, but field must conform to: ...`
/// - `Couldn't coerce value for field `col` of `tbl:id`: Expected ...`
/// - `An error occurred: column "col" of relation "tbl" contains null values`
fn field_violation_target(message: &str) -> Option<(Option<String>, String)> {
	if let Some(rest) = message
		.strip_prefix("Found NULL for field `")
		.or_else(|| message.strip_prefix("Found NONE for field `"))
	{
		let (column, rest) =
			rest.split_once("` on record `").or_else(|| rest.split_once("`, with record `"))?;
		let (record, _) = rest.split_once("`, ")?;
		return Some((record_table(record), column.to_owned()));
	}
	if let Some(rest) = message.strip_prefix("Couldn't coerce value for field `") {
		let (column, rest) = rest.split_once("` of `")?;
		let (record, _) = rest.split_once("`: ")?;
		return Some((record_table(record), column.to_owned()));
	}
	let thrown = thrown_text(message).unwrap_or(message);
	if let Some(rest) = thrown.strip_prefix("column \"") {
		let (column, rest) = rest.split_once("\" of relation \"")?;
		let table = rest.strip_suffix("\" contains null values")?;
		return Some((Some(table.to_owned()), column.to_owned()));
	}
	None
}

/// Extract the referenced table name from an engine `ON DELETE REJECT` error:
/// `Cannot delete `parent:1` as it is referenced by ... with an ON DELETE REJECT clause`.
fn delete_rejected_table(message: &str) -> Option<String> {
	let rest = message.strip_prefix("Cannot delete `")?;
	let (record, rest) = rest.split_once("` as it is referenced by ")?;
	if !rest.ends_with(" with an ON DELETE REJECT clause") {
		return None;
	}
	record_table(record)
}

/// Whether `message` is a foreign key violation that an event threw, which the failure of the
/// event carries under its own prefix.
fn is_event_foreign_key_violation(message: &str) -> bool {
	message.starts_with("Error while processing event ") && foreign_key_violation(message).is_some()
}

impl From<&TypesError> for PgError {
	fn from(err: &TypesError) -> Self {
		let msg = err.message();
		let mut table_name: Option<String> = None;
		let mut column_name: Option<String> = None;
		let mut constraint_name: Option<String> = None;
		let mut detail: Option<String> = None;

		let code = match err.details() {
			ErrorDetails::AlreadyExists(opt) => match opt {
				Some(AlreadyExistsError::Table {
					name,
				}) => {
					table_name = Some(name.clone());
					detail = Some(format!("relation \"{name}\" already exists"));
					"42P07"
				}
				Some(AlreadyExistsError::Record {
					id,
				}) => {
					detail = Some(format!("Key (id)=({id}) already exists."));
					table_name = record_table(id);
					constraint_name = table_name.as_ref().map(|table| format!("{table}_pkey"));
					"23505"
				}
				Some(AlreadyExistsError::Index {
					name,
					record,
					..
				}) => {
					table_name = record_table(record);
					constraint_name = Some(name.clone());
					"23505"
				}
				Some(
					AlreadyExistsError::Database {
						..
					}
					| AlreadyExistsError::Namespace {
						..
					},
				) => "42P04",
				_ => already_exists_sqlstate(&msg.to_ascii_lowercase()),
			},
			ErrorDetails::Query(opt) => match opt {
				Some(
					QueryError::TimedOut {
						..
					}
					| QueryError::Cancelled,
				) => "57014",
				Some(QueryError::TransactionConflict) => "40001",
				_ => {
					let lower = msg.to_ascii_lowercase();
					if lower.contains("deadlock detected") {
						"40P01"
					} else if lower.contains("could not obtain lock on row")
						|| lower.contains("lock timeout")
					{
						"55P03"
					} else if lower.contains("timed out")
						|| lower.contains("timeout")
						|| lower.contains("cancel")
					{
						"57014"
					} else if lower.contains("read only transaction")
						|| lower.contains("read-only transaction")
					{
						"25006"
					} else if lower.contains("conflict") || lower.contains("serialization") {
						"40001"
					} else {
						"XX000"
					}
				}
			},
			ErrorDetails::NotFound(opt) => match opt {
				Some(NotFoundError::Table {
					name,
				}) => {
					table_name = Some(name.clone());
					"42P01"
				}
				Some(
					NotFoundError::Database {
						..
					}
					| NotFoundError::Namespace {
						..
					},
				) => "3D000",
				_ => {
					let lower = msg.to_ascii_lowercase();
					if lower.starts_with("the database ")
						|| (lower.contains("database") && lower.contains("does not exist"))
					{
						"3D000"
					} else if lower.contains("table") {
						"42P01"
					} else {
						"42704"
					}
				}
			},
			ErrorDetails::Validation(opt) => {
				let lower = msg.to_ascii_lowercase();
				if let Some(code) = planner_sqlstate(msg) {
					code
				} else if let Some(code) = engine_sqlstate(msg) {
					code
				} else if msg
					.contains("SELECT ... FOR UPDATE requires record ids or tables as targets")
				{
					"0A000"
				} else if msg.starts_with(PARSE_ERROR_HEAD) {
					// The parser refuses a statement PostgreSQL does not read as one; what the
					// refusal says of constraints or keys is not a violation of one.
					parse_error_sqlstate(msg)
				} else if lower.contains("division by zero") || lower.contains("divide by zero") {
					"22012"
				} else if lower.contains("not null")
					|| (lower.contains("couldn't coerce value for field")
						&& lower.ends_with("but found `null`"))
				{
					// A NULL written to a field whose type refuses it.
					"23502"
				} else if lower.contains("check constraint") || lower.contains("violates check") {
					"23514"
				} else if lower.contains("foreign key") {
					"23503"
				} else if let Some(ValidationError::InvalidParameter {
					..
				}) = opt
				{
					"22023"
				} else {
					"42601"
				}
			}
			ErrorDetails::NotAllowed(_) => "42501",
			// A foreign key column's assertion throws the message PostgreSQL words for the
			// violation.
			ErrorDetails::Thrown if msg.contains("violates foreign key constraint") => "23503",
			// The same violation thrown by the event of a key over several columns arrives under
			// the event's own failure, which has no kind.
			ErrorDetails::Internal if is_event_foreign_key_violation(msg) => "23503",
			// A check constraint's event throws the message PostgreSQL words for the violation.
			ErrorDetails::Thrown if is_check_violation(msg) => "23514",
			ErrorDetails::Thrown => thrown_sqlstate(msg),
			ErrorDetails::Configuration(_) => "0A000",
			ErrorDetails::Serialization(_) => "XX000",
			ErrorDetails::Connection(_) | ErrorDetails::Internal | ErrorDetails::Context | _ => {
				let lower = msg.to_ascii_lowercase();
				if let Some(code) = engine_sqlstate(msg) {
					code
				} else if msg
					.contains("SELECT ... FOR UPDATE requires record ids or tables as targets")
				{
					"0A000"
				} else if lower.contains("read only transaction")
					|| lower.contains("read-only transaction")
				{
					"25006"
				} else if lower.contains("division by zero") || lower.contains("divide by zero") {
					"22012"
				} else if lower.contains("not null") {
					"23502"
				} else if lower.contains("check constraint") || lower.contains("violates check") {
					"23514"
				} else if lower.contains("foreign key")
					|| lower.contains("with an on delete reject clause")
				{
					"23503"
				} else if lower.contains("already exists") || lower.contains("duplicate key") {
					already_exists_sqlstate(&lower)
				} else if lower.contains("does not exist")
					&& (lower.contains("column") || lower.starts_with("the field "))
				{
					"42703"
				} else if lower.contains("timed out")
					|| lower.contains("timeout")
					|| lower.contains("canceled")
					|| lower.contains("cancelled")
				{
					"57014"
				} else if lower.contains("transaction conflict")
					|| lower.contains("serialization")
					|| lower.contains("conflict")
				{
					"40001"
				} else if lower.starts_with("the database ") && lower.contains("does not exist") {
					"3D000"
				} else if lower.contains("auth") || lower.contains("password") {
					"28000"
				} else {
					"XX000"
				}
			}
		};

		// The engine words its refusals of a user type as invalid statements, and its refusals
		// to change a field under the rows or the index it holds in its own words, whatever
		// kind of error carries them.
		let code = user_type_sqlstate(msg)
			.or_else(|| sequence_sqlstate(msg))
			.or_else(|| migration_refusal_sqlstate(msg))
			.unwrap_or(code);
		let mut pg_err = Self::new(code, msg);
		if code == "3D000"
			&& let ErrorDetails::NotFound(Some(NotFoundError::Database {
				name,
			})) = err.details()
		{
			pg_err.message = format!("database \"{name}\" does not exist");
		}
		// A refused unique key or foreign key names its constraint and table in the fields a client
		// reads them from, and is worded as PostgreSQL words it. The engine's own wording of a
		// unique key quotes the values in conflict, which PostgreSQL leaves to the detail.
		if code == "23505" {
			if constraint_name.is_none()
				&& let Some((index, table)) = index_conflict(msg)
			{
				constraint_name = Some(index);
				table_name = table_name.or(table);
			}
			if let Some(constraint) = &constraint_name {
				pg_err.message =
					format!("duplicate key value violates unique constraint \"{constraint}\"");
			}
		} else if code == "23503" {
			if let Some(violation) = foreign_key_violation(msg) {
				pg_err.message = violation.message;
				constraint_name = Some(violation.constraint);
				table_name = Some(violation.table);
			} else if table_name.is_none() {
				table_name = delete_rejected_table(msg);
			}
		} else if code == "23514"
			&& let Some(violation) = check_violation(msg)
		{
			pg_err.message = violation.message;
			constraint_name = Some(violation.constraint);
			table_name = Some(violation.table);
		} else if (code == "23502" || code == "42804")
			&& let Some((table, col)) = field_violation_target(msg)
		{
			table_name = table_name.or(table);
			column_name = Some(col);
		}
		if let Some(t) = table_name {
			pg_err = pg_err.with_table(t);
		}
		if let Some(c) = column_name {
			pg_err = pg_err.with_column(c);
		}
		if let Some(n) = constraint_name {
			pg_err = pg_err.with_constraint(n);
		}
		if let Some(d) = detail {
			pg_err = pg_err.with_detail(d);
		}
		pg_err
	}
}

impl From<TypesError> for PgError {
	fn from(err: TypesError) -> Self {
		Self::from(&err)
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;

	#[test]
	fn a_malformed_string_literal_has_the_sqlstate_postgresql_gives_it() {
		for (sql, code) in [
			(r"NOTIFY ch, E'\u12'", "22025"),
			(r"SELECT E'\U0001F6'", "22025"),
			(r"NOTIFY ch, E'\0'", "22021"),
			(r"SELECT pg_notify('ch', E'\x00')", "22021"),
			(r"NOTIFY ch, E'\uD800'", "42601"),
			(r"SELECT E'\U00110000'", "42601"),
			(r"NOTIFY ch, E'open", "42601"),
		] {
			let err = surrealdb_pgsql::parse_statements(sql).expect_err(sql);
			assert_eq!(PgError::parse(&err).code, code, "{sql}: {err}");
			// The same refusal reported by the datastore.
			let reported = TypesError::validation(format!("{PARSE_ERROR_HEAD}{err}"), None);
			assert_eq!(PgError::from(&reported).code, code, "{sql}: {err}");
		}
	}

	#[test]
	fn test_already_exists_table_mapping() {
		let err = TypesError::already_exists(
			"table already exists".to_string(),
			Some(AlreadyExistsError::Table {
				name: "users".to_string(),
			}),
		);
		let pg_err = PgError::from(&err);
		assert_eq!(pg_err.code, "42P07");
		assert_eq!(pg_err.table_name(), Some("users"));
		assert_eq!(pg_err.detail(), Some("relation \"users\" already exists"));
	}

	#[test]
	fn test_already_exists_record_mapping() {
		let err = TypesError::already_exists(
			"record already exists".to_string(),
			Some(AlreadyExistsError::Record {
				id: "users:1".to_string(),
			}),
		);
		let pg_err = PgError::from(&err);
		assert_eq!(pg_err.code, "23505");
		assert_eq!(pg_err.detail(), Some("Key (id)=(users:1) already exists."));
		// The key of a table is the constraint PostgreSQL names `<table>_pkey`.
		assert_eq!(pg_err.table_name(), Some("users"));
		assert_eq!(pg_err.constraint_name(), Some("users_pkey"));
		assert_eq!(pg_err.message, "duplicate key value violates unique constraint \"users_pkey\"");
	}

	#[test]
	fn a_unique_violation_names_the_constraint_by_the_end_of_the_message_not_by_the_values() {
		// The values in conflict are the client's; a value that reads like the engine's own words
		// neither names the constraint nor the table.
		let err = TypesError::internal(
			"Database index `u_a_key` already contains ['x` already contains 1, with record `evil:1`'], with record `real:7`"
				.to_string(),
		);
		let pg = PgError::from(&err);
		assert_eq!(pg.code, "23505");
		assert_eq!(pg.constraint_name(), Some("u_a_key"));
		assert_eq!(pg.table_name(), Some("real"));

		// A record id of a table whose name is escaped.
		let err = TypesError::internal(
			"Database index `i` already contains 1, with record `\u{27e8}my table\u{27e9}:1`"
				.to_string(),
		);
		assert_eq!(PgError::from(&err).table_name(), Some("my table"));
		assert_eq!(record_table("`a:b`:1").as_deref(), Some("a:b"));
		assert_eq!(record_table("\u{27e8}a:b\u{27e9}:`x:y`").as_deref(), Some("a:b"));
		assert_eq!(record_table("a:b:c").as_deref(), Some("a"));
		assert_eq!(record_table("no colon"), None);
		assert_eq!(record_table(":1"), None);

		// A message that is not an index's refusal names no constraint.
		let err = TypesError::already_exists("a record already exists".to_string(), None);
		let pg = PgError::from(&err);
		assert_eq!(pg.code, "23505");
		assert_eq!(pg.constraint_name(), None);
		assert_eq!(pg.message, "a record already exists");
	}

	#[test]
	fn a_foreign_key_violation_names_its_constraint_and_table_as_postgresql_words_it() {
		let thrown = TypesError::thrown(
			"An error occurred: insert or update on table \"Post\" violates foreign key constraint \"Post_authorId_fkey\""
				.to_string(),
		);
		let pg = PgError::from(&thrown);
		assert_eq!(pg.code, "23503");
		assert_eq!(
			pg.message,
			"insert or update on table \"Post\" violates foreign key constraint \"Post_authorId_fkey\""
		);
		assert_eq!(pg.table_name(), Some("Post"));
		assert_eq!(pg.constraint_name(), Some("Post_authorId_fkey"));

		// The event of a key over several columns throws the same refusals, and the delete of a
		// referenced row names the constraint and the table that holds the key.
		let event = TypesError::thrown(
			"Error while processing event FK_a: An error occurred: update or delete on table \"member\" violates foreign key constraint \"FK_a\" on table \"post\""
				.to_string(),
		);
		let pg = PgError::from(&event);
		assert_eq!(pg.code, "23503");
		assert_eq!(
			pg.message,
			"update or delete on table \"member\" violates foreign key constraint \"FK_a\" on table \"post\""
		);
		assert_eq!(pg.table_name(), Some("post"));
		assert_eq!(pg.constraint_name(), Some("FK_a"));
		let event = TypesError::thrown(
			"Error while processing event FK_a: An error occurred: insert or update on table \"post\" violates foreign key constraint \"FK_a\""
				.to_string(),
		);
		assert_eq!(PgError::from(&event).constraint_name(), Some("FK_a"));

		// A delete a reference refuses names no constraint: the engine's message does not say which
		// field of the referencing record holds the link.
		let reject = TypesError::internal(
			"Cannot delete `u:1` as it is referenced by `p:1` with an ON DELETE REJECT clause"
				.to_string(),
		);
		let pg = PgError::from(&reject);
		assert_eq!(pg.code, "23503");
		assert_eq!(pg.constraint_name(), None);
		assert_eq!(pg.message, reject.message());
	}

	#[test]
	fn test_already_exists_index_mapping() {
		// Even when the index name or value contains "table" or "relation",
		// structured Index details map unambiguously to 23505 unique_violation.
		let err = TypesError::already_exists(
			"Database index `user_table_email_uniq` already contains 'relation@x.com', with record `users:1`"
				.to_string(),
			Some(AlreadyExistsError::Index {
				name: "user_table_email_uniq".to_string(),
				value: "'relation@x.com'".to_string(),
				record: "users:1".to_string(),
			}),
		);
		let pg_err = PgError::from(&err);
		assert_eq!(pg_err.code, "23505");
		assert_eq!(pg_err.constraint_name(), Some("user_table_email_uniq"));
		assert_eq!(pg_err.table_name(), Some("users"));
		assert_eq!(pg_err.detail(), None);
	}

	#[test]
	fn test_query_timeout_and_cancel_mapping() {
		let timeout_err = TypesError::query(
			"timed out".to_string(),
			Some(QueryError::TimedOut {
				duration: Duration::from_secs(5),
			}),
		);
		assert_eq!(PgError::from(&timeout_err).code, "57014");

		let cancel_err =
			TypesError::query("query canceled".to_string(), Some(QueryError::Cancelled));
		assert_eq!(PgError::from(&cancel_err).code, "57014");
	}

	#[test]
	fn a_negative_substring_count_is_22011_and_another_throw_is_p0001() {
		let negative = TypesError::thrown(
			"An error occurred: negative substring length not allowed".to_string(),
		);
		assert_eq!(PgError::from(&negative).code, "22011");
		let other = TypesError::thrown("An error occurred: boom".to_string());
		assert_eq!(PgError::from(&other).code, "P0001");
	}

	#[test]
	fn a_not_null_constraint_over_a_column_that_holds_null_is_23502() {
		let nulls = TypesError::thrown(
			"An error occurred: column \"a\" of relation \"t\" contains null values".to_string(),
		);
		assert_eq!(PgError::from(&nulls).code, "23502");
		let lookalike =
			TypesError::thrown("An error occurred: column a contains null values".to_string());
		assert_eq!(PgError::from(&lookalike).code, "P0001");
	}

	#[test]
	fn a_drop_that_a_key_still_needs_is_2bp01() {
		let refused = TypesError::validation(
			"PostgreSQL DDL lowering error: cannot drop table dr_parent because other objects depend on it"
				.to_string(),
			None,
		);
		assert_eq!(PgError::from(&refused).code, "2BP01");
	}

	#[test]
	fn test_transaction_conflict_mapping() {
		let conflict_err = TypesError::query(
			"conflict detected".to_string(),
			Some(QueryError::TransactionConflict),
		);
		assert_eq!(PgError::from(&conflict_err).code, "40001");
	}

	#[test]
	fn test_constraint_and_division_by_zero_mappings() {
		let div_err = TypesError::validation("division by zero occurred".to_string(), None);
		assert_eq!(PgError::from(&div_err).code, "22012");

		let not_null_err =
			TypesError::validation("value violates not null constraint".to_string(), None);
		assert_eq!(PgError::from(&not_null_err).code, "23502");
		let null_to_link = TypesError::validation(
			"Couldn't coerce value for field `dept` of `emp:1`: Expected `record<dept>` but found `NULL`"
				.to_string(),
			None,
		);
		assert_eq!(PgError::from(&null_to_link).code, "23502");

		let check_err = TypesError::validation("violates check constraint".to_string(), None);
		assert_eq!(PgError::from(&check_err).code, "23514");

		let fk_err = TypesError::validation("violates foreign key constraint".to_string(), None);
		assert_eq!(PgError::from(&fk_err).code, "23503");
	}

	#[test]
	fn test_foreign_key_violations_map_to_23503() {
		// The assertion of a foreign key column throws the message PostgreSQL words.
		let thrown = TypesError::thrown(
			"An error occurred: insert or update on table \"p\" violates foreign key constraint \"p_a_fkey\""
				.to_string(),
		);
		assert_eq!(PgError::from(&thrown).code, "23503");
		let other = TypesError::thrown("An error occurred: boom".to_string());
		assert_eq!(PgError::from(&other).code, "P0001");
		// A delete that a reference refuses.
		let reject = TypesError::internal(
			"Cannot delete `u:1` as it is referenced by `p:1` with an ON DELETE REJECT clause"
				.to_string(),
		);
		assert_eq!(PgError::from(&reject).code, "23503");
	}

	#[test]
	fn a_statement_the_parser_refuses_is_a_syntax_error_whatever_it_says_of_constraints() {
		for message in [
			"PostgreSQL parse error: at 44..54: invalid statement syntax: CHECK constraints cannot be marked DEFERRABLE",
			"PostgreSQL parse error: at 5..9: invalid statement syntax: conflicting constraint properties",
			"PostgreSQL parse error: at 1..2: unexpected token: expected foreign key, found keyword \"NOT NULL\"",
		] {
			let refused = TypesError::validation(message.to_string(), None);
			assert_eq!(PgError::from(&refused).code, "42601", "{message}");
		}
	}

	#[test]
	fn test_check_violations_map_to_23514() {
		// The event of a check throws the message PostgreSQL words for a write that violates it.
		let write = TypesError::thrown(
			"An error occurred: new row for relation \"p\" violates check constraint \"p_a_check\""
				.to_string(),
		);
		assert_eq!(PgError::from(&write).code, "23514");
		// The validation of ADD CONSTRAINT throws what PostgreSQL says of a row it finds.
		let existing = TypesError::thrown(
			"An error occurred: check constraint \"c\" of relation \"p\" is violated by some row"
				.to_string(),
		);
		assert_eq!(PgError::from(&existing).code, "23514");
		// A constraint name the table already has.
		let duplicate =
			TypesError::already_exists("The event 'c' already exists".to_string(), None);
		assert_eq!(PgError::from(&duplicate).code, "42710");
	}

	#[test]
	fn test_planner_refusals_keep_the_code_the_planner_chose() {
		use surrealdb_sqlplan::PlanError;

		for plan in [
			PlanError::UnsupportedExpression("the @> containment operator".to_string()),
			PlanError::UnsupportedStatement("MERGE".to_string()),
			PlanError::InvalidTextRepresentation("malformed array literal: \"{a,\"".to_string()),
			PlanError::UndefinedOperator("jsonb -> bigint".to_string()),
			PlanError::NumericValueOutOfRange,
		] {
			for statement in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
				let message = format!("PostgreSQL {statement} lowering error: {plan}");
				let err = TypesError::validation(message.clone(), None);
				assert_eq!(PgError::from(&err).code, plan.pg_sqlstate(), "{message}");
			}
		}
	}

	/// One planner error of every kind that a planner path raises, with the SQLSTATE PostgreSQL
	/// 17 reports for the equivalent error. The `match` has no wildcard, so a new kind does not
	/// compile until it is placed here or among those no planner path raises.
	fn planner_errors_with_postgres_sqlstates() -> Vec<(surrealdb_sqlplan::PlanError, &'static str)>
	{
		use surrealdb_sqlplan::PlanError;

		let name = || "t".to_string();
		let all = vec![
			PlanError::UndefinedTable(name()),
			PlanError::UndefinedColumn(name()),
			PlanError::AmbiguousColumn(name()),
			PlanError::MissingFromClauseEntry(name()),
			PlanError::MissingLockingClauseTable {
				table: name(),
				clause: "FOR UPDATE",
			},
			PlanError::InvalidGroupByPosition(9),
			PlanError::InvalidOrderByPosition(9),
			PlanError::DistinctOrderByNotSelected,
			PlanError::DistinctAggregateOrderByNotArgument,
			PlanError::ColumnNotInGroupBy(name()),
			PlanError::AggregateNotAllowed("WHERE".to_string()),
			PlanError::NestedAggregate,
			PlanError::WindowNotAllowed("WHERE clause".to_string()),
			PlanError::WindowPartitionOverride(name()),
			PlanError::WindowOrderOverride(name()),
			PlanError::WindowFrameCopy(name()),
			PlanError::UndefinedFunction(name()),
			PlanError::UndefinedOperator("boolean + integer".to_string()),
			PlanError::AmbiguousOperator("unknown @> unknown".to_string()),
			PlanError::FunctionArgumentCountMismatch {
				name: name(),
				expected: "at most 1".to_string(),
				got: 2,
			},
			PlanError::WindowFunctionWithoutOver(name()),
			PlanError::OrderByOnNonAggregate(name()),
			PlanError::SubqueryMustHaveAlias,
			PlanError::SubqueryMustReturnOneColumn,
			PlanError::SubqueryHasTooManyColumns,
			PlanError::SubqueryHasTooFewColumns,
			PlanError::DivisionByZero,
			PlanError::NumericValueOutOfRange,
			PlanError::ValueOutOfRange("smallint out of range".to_string()),
			PlanError::ValueOutOfRange("numeric field overflow".to_string()),
			PlanError::ValueOutOfRange("value out of range: overflow".to_string()),
			PlanError::ValueOutOfRange(
				"value \"100000\" is out of range for type smallint".to_string(),
			),
			PlanError::InvalidTextRepresentation("integer: \"a\"".to_string()),
			PlanError::UnsupportedStatement("MERGE".to_string()),
			PlanError::UnsupportedExpression("Row".to_string()),
			PlanError::WrongObjectType("\"v\" is not a table".to_string()),
			PlanError::WrongObjectType("\"v\" is not a view".to_string()),
			PlanError::WrongObjectType("\"v\" is not a materialized view".to_string()),
			PlanError::WrongObjectType("\"v\" is not a table or materialized view".to_string()),
			PlanError::WrongObjectType("cannot change materialized view \"v\"".to_string()),
			PlanError::WrongObjectType(
				"ALTER action ADD COLUMN cannot be performed on relation \"v\"".to_string(),
			),
			PlanError::InsufficientPrivilege("t".to_string()),
			PlanError::UndefinedObject(name()),
			PlanError::UndefinedConstraint {
				constraint: name(),
				table: name(),
			},
			PlanError::InvalidParameterValue("value 1 out of bounds for option \"m\"".to_string()),
			PlanError::DataException("expected 3 dimensions, not 2".to_string()),
			PlanError::ProgramLimitExceeded(
				"column cannot have more than 2000 dimensions for hnsw index".to_string(),
			),
			PlanError::UndefinedOperatorClass {
				name: name(),
				method: "hnsw".to_string(),
			},
			PlanError::NoDefaultOperatorClass {
				type_name: "vector".to_string(),
				method: "hnsw".to_string(),
			},
			PlanError::ExtensionNotAvailable(name()),
			PlanError::UndefinedType(name()),
			PlanError::UndefinedDomainConstraint {
				constraint: name(),
				domain: name(),
			},
			PlanError::DuplicateDomainConstraint {
				constraint: name(),
				domain: name(),
			},
			PlanError::DuplicateEnumLabel(name()),
			PlanError::DuplicateObject(format!(
				"constraint \"{}\" for relation \"{}\" already exists",
				name(),
				name()
			)),
			PlanError::DuplicateObject(format!("check constraint \"{}\" already exists", name())),
			PlanError::DuplicateTable(name()),
			PlanError::DuplicateSchema(name()),
			PlanError::DuplicateColumn(name()),
			PlanError::DuplicateWithQuery(name()),
			PlanError::DatatypeMismatch(
				"argument of CHECK must be type boolean, not type integer".to_string(),
			),
			PlanError::DatatypeMismatch(
				"argument of IS NOT UNKNOWN must be type boolean, not type text".to_string(),
			),
			PlanError::GeneratedColumnWrite(
				"cannot insert a non-DEFAULT value into column \"id\"".to_string(),
			),
			PlanError::Custom("each query must have the same number of columns".to_string()),
		];
		all.into_iter()
			.filter_map(|plan| {
				let code = match &plan {
					PlanError::DistinctAggregateOrderByNotArgument => "42P10",
					PlanError::NestedAggregate => "42803",
					PlanError::OrderByOnNonAggregate(_) => "42809",
					PlanError::UndefinedTable(_)
					| PlanError::MissingFromClauseEntry(_)
					| PlanError::MissingLockingClauseTable {
						..
					} => "42P01",
					PlanError::UndefinedColumn(_) => "42703",
					PlanError::AmbiguousColumn(_) => "42702",
					PlanError::InvalidGroupByPosition(_)
					| PlanError::InvalidOrderByPosition(_)
					| PlanError::DistinctOrderByNotSelected => "42P10",
					PlanError::ColumnNotInGroupBy(_) | PlanError::AggregateNotAllowed(_) => "42803",
					PlanError::WindowNotAllowed(_)
					| PlanError::WindowPartitionOverride(_)
					| PlanError::WindowOrderOverride(_)
					| PlanError::WindowFrameCopy(_) => "42P20",
					PlanError::UndefinedFunction(_)
					| PlanError::UndefinedOperator(_)
					| PlanError::FunctionArgumentCountMismatch {
						..
					} => "42883",
					PlanError::AmbiguousOperator(_) => "42725",
					PlanError::WindowFunctionWithoutOver(_) => "42809",
					PlanError::SubqueryMustHaveAlias
					| PlanError::SubqueryMustReturnOneColumn
					| PlanError::SubqueryHasTooManyColumns
					| PlanError::SubqueryHasTooFewColumns => "42601",
					PlanError::DivisionByZero => "22012",
					PlanError::NumericValueOutOfRange | PlanError::ValueOutOfRange(_) => "22003",
					PlanError::InvalidTextRepresentation(_) => "22P02",
					PlanError::UnsupportedStatement(_) | PlanError::UnsupportedExpression(_) => {
						"0A000"
					}
					PlanError::UndefinedObject(_)
					| PlanError::UndefinedType(_)
					| PlanError::UndefinedDomainConstraint {
						..
					}
					| PlanError::UndefinedConstraint {
						..
					}
					| PlanError::UndefinedOperatorClass {
						..
					}
					| PlanError::NoDefaultOperatorClass {
						..
					} => "42704",
					PlanError::WrongObjectType(_) => "42809",
					PlanError::InsufficientPrivilege(_) => "42501",
					PlanError::InvalidParameterValue(_) => "22023",
					PlanError::DatatypeMismatch(_) => "42804",
					PlanError::DataException(_) => "22000",
					PlanError::ProgramLimitExceeded(_) => "54000",
					PlanError::ExtensionNotAvailable(_) => "58P01",
					PlanError::DuplicateDomainConstraint {
						..
					}
					| PlanError::DuplicateObject(_)
					| PlanError::DuplicateEnumLabel(_) => "42710",
					PlanError::DuplicateTable(_) => "42P07",
					PlanError::DuplicateSchema(_) => "42P06",
					PlanError::DuplicateColumn(_) => "42701",
					PlanError::DuplicateWithQuery(_) => "42712",
					PlanError::GeneratedColumnWrite(_) => "428C9",
					// A planning error of no kind of its own is a syntax error.
					PlanError::Custom(_) => "42601",
					// No PostgreSQL planner path raises these: the connection reports the state
					// itself, and a refusal worded as MySQL words it belongs to the MySQL front
					// end.
					PlanError::Mysql {
						..
					}
					| PlanError::UnknownColumn {
						..
					}
					| PlanError::ParameterOutOfRange(_)
					| PlanError::NoActiveTransaction
					| PlanError::InFailedTransaction
					| PlanError::SavepointDoesNotExist(_)
					| PlanError::ActiveTransactionAlreadyInProgress => return None,
				};
				Some((plan, code))
			})
			.collect()
	}

	#[test]
	fn test_every_planner_error_is_reported_under_the_sqlstate_of_its_kind() {
		for (plan, code) in planner_errors_with_postgres_sqlstates() {
			// `Custom` has no code of its own: the planner reports it as a generic error and the
			// wire, which has nothing more to go by, as a syntax error.
			if !matches!(plan, surrealdb_sqlplan::PlanError::Custom(_)) {
				assert_eq!(plan.pg_sqlstate(), code, "{plan}");
			}
			// A prepared statement is refused with the message alone at Parse, and with the
			// statement it belongs to when it is lowered.
			for head in
				["PostgreSQL SELECT lowering error: ", "PostgreSQL INSERT lowering error: ", ""]
			{
				let message = format!("{head}{plan}");
				let err = TypesError::validation(message.clone(), None);
				assert_eq!(PgError::from(&err).code, code, "{message}");
			}
		}
	}

	#[test]
	fn test_the_refusals_of_drop_index_are_reported_under_the_sqlstate_of_their_kind() {
		use surrealdb_sqlplan::PlanError;

		for (text, code) in [
			("index \"i\" does not exist", "42704"),
			("schema \"s\" does not exist", "3F000"),
			("\"t\" is not an index", "42809"),
			("cannot drop index i because constraint i on table t requires it", "2BP01"),
			("cannot drop table dr_parent because other objects depend on it", "2BP01"),
			("cannot drop sequence ds_s because other objects depend on it", "2BP01"),
			(
				"cannot drop index \"I\" because constraint \"I\" on table \"T\" requires it",
				"2BP01",
			),
		] {
			let plan = PlanError::WrongObjectType(text.to_string());
			assert_eq!(plan.pg_sqlstate(), code, "{plan}");
			for head in ["PostgreSQL DDL lowering error: ", ""] {
				let message = format!("{head}{plan}");
				let err = TypesError::validation(message.clone(), None);
				assert_eq!(PgError::from(&err).code, code, "{message}");
			}
		}
	}

	#[test]
	fn test_a_name_in_a_planner_error_does_not_choose_its_code() {
		for (message, code) in [
			("column \"function \"x\" does not exist\" does not exist", "42703"),
			("function \"column \"x\" does not exist\" does not exist", "42883"),
			("schema or table \"division by zero\" does not exist", "42P01"),
			("function \"not null\" does not exist", "42883"),
			("column \"foreign key\" does not exist", "42703"),
			("column reference \"already contains\" is ambiguous", "42702"),
		] {
			let err = TypesError::validation(
				format!("PostgreSQL SELECT lowering error: {message}"),
				None,
			);
			assert_eq!(PgError::from(&err).code, code, "{message}");
		}
	}

	#[test]
	fn test_a_constraint_the_engine_refuses_has_the_sqlstate_of_its_kind() {
		// A conflict that names the record and value, and one that withholds them from a caller who
		// may not read them, are both unique violations: the word "Database" in the message does
		// not make either a missing database.
		let unique = TypesError::internal(
			"Database index `t_a_pk` already contains [1, 2], with record `t:x`".to_string(),
		);
		let hidden = TypesError::validation(
			"Database index `t_a_uniq` already contains a conflicting value in another record"
				.to_string(),
			ValidationError::InvalidRequest,
		);
		for (err, constraint) in [(&unique, "t_a_pk"), (&hidden, "t_a_uniq")] {
			let pg = PgError::from(err);
			assert_eq!(pg.code, "23505", "{}", err.message());
			// The client is told the constraint, as PostgreSQL words it, and nothing from the row.
			assert_eq!(
				pg.message,
				format!("duplicate key value violates unique constraint \"{constraint}\"")
			);
			assert_eq!(pg.constraint_name(), Some(constraint));
			assert_eq!(pg.detail(), None);
		}
		// The table is named where the message names the record in conflict.
		assert_eq!(PgError::from(&unique).table_name(), Some("t"));
		assert_eq!(PgError::from(&hidden).table_name(), None);

		for (message, code) in [
			// vectors of different dimensions
			(
				"Incorrect arguments for function vector::distance::euclidean(). The two vectors must be of the same dimension.",
				"22000",
			),
			// NULL, or no value, for a field that admits neither
			(
				"Couldn't coerce value for field `name` of `t:1`: Expected `string` but found `NULL`",
				"23502",
			),
			(
				"Couldn't coerce value for field `name` of `t:1`: Expected `string` but found `NONE`",
				"23502",
			),
			// the assertion of a `NOT NULL` column refuses a NULL, over a type that admits NULL
			(
				"Found NULL for field `a`, with record `t:1`, but field must conform to: $value != NONE AND $value != NULL",
				"23502",
			),
			// a row written without the key of the table
			(
				"Cannot generate a record id of type `i32` for the `t` table; specify an explicit record id, or declare the `id` field as `uuid` or `string` to auto-generate one.",
				"23502",
			),
			// a value of another type
			(
				"Couldn't coerce value for field `n` of `t:1`: Expected `none | null | int` but found `'abc'`",
				"42804",
			),
			(
				"Couldn't coerce value for field `flag` of `t:1`: Expected `none | null | bool` but found `5`",
				"42804",
			),
			// a NULL element of a field that is an array: PostgreSQL stores it, the field refuses
			// it as a value of another type
			(
				"Couldn't coerce value for field `tags` of `t:1`: Expected `string` but found `NULL` when coercing element at index 1 of `array<string>`",
				"42804",
			),
		] {
			let err = TypesError::validation(message.to_string(), ValidationError::InvalidRequest);
			let pg = PgError::from(&err);
			assert_eq!(pg.code, code, "{message}");
			assert_eq!(pg.message, message);
			assert_eq!(pg.detail(), None);
		}
	}

	#[test]
	fn test_a_value_in_the_message_does_not_choose_the_sqlstate() {
		// Each message quotes a value the client wrote; the words in it are not the engine's.
		for value in [
			"division by zero",
			"divide by zero",
			"not null",
			"check constraint",
			"foreign key",
			"already exists",
			"already contains",
			"Database index `x` already contains 1",
			"timed out",
			"conflict",
			"database",
			"Couldn't coerce value for field `x` of `y`: Expected `int` but found `NULL`",
			"a but found `NULL`",
		] {
			let message = format!(
				"Couldn't coerce value for field `n` of `t:1`: Expected `none | null | int` but found `'{value}'`"
			);
			for err in [
				TypesError::validation(message.clone(), ValidationError::InvalidRequest),
				TypesError::internal(message.clone()),
			] {
				assert_eq!(PgError::from(&err).code, "42804", "{message}");
			}
		}
	}

	#[test]
	fn test_a_message_that_is_not_a_planner_refusal_is_a_syntax_error() {
		for message in [
			"PostgreSQL parse error: unsupported expression: x",
			"Parse error: invalid input syntax for type: x",
			"the value lowering error: unsupported expression: x",
			"PostgreSQL SELECT lowering error: unsupported-expression: x",
			"postgresql SELECT lowering error: unsupported expression: x",
			"PostgreSQL select lowering error: unsupported expression: x",
			"PostgreSQL SELECT FROM lowering error: unsupported expression: x",
			"table \"PostgreSQL SELECT lowering error: unsupported expression: x\" is wrong",
			"expected unsupported expression: x",
		] {
			let err = TypesError::validation(message.to_string(), None);
			assert_eq!(PgError::from(&err).code, "42601", "{message}");
		}
	}

	#[test]
	fn test_a_planner_refusal_is_read_with_or_without_its_statement_prefix() {
		for message in [
			"unsupported expression: ArrayConstructor { elements: [] }",
			"PostgreSQL SELECT lowering error: unsupported expression: Row { fields: [] }",
			"MySQL REPLACE lowering error: unsupported expression: x",
		] {
			assert_eq!(planner_sqlstate(message), Some("0A000"), "{message}");
			assert_eq!(unsupported_construct(message), Some("unsupported expression"), "{message}");
		}
		assert_eq!(
			unsupported_construct("PostgreSQL DDL lowering error: unsupported statement: MERGE"),
			Some("unsupported statement")
		);
		let malformed = "PostgreSQL SELECT lowering error: invalid input syntax for type: x";
		assert_eq!(planner_sqlstate(malformed), Some("22P02"));
		assert_eq!(unsupported_construct(malformed), None);
		let overflow = "PostgreSQL SELECT lowering error: bigint out of range";
		assert_eq!(planner_sqlstate(overflow), Some("22003"));
		assert_eq!(planner_sqlstate("bigint out of range"), Some("22003"));
		assert_eq!(planner_sqlstate("parameter $1 out of range"), None);
		assert_eq!(unsupported_construct(overflow), None);
	}

	#[test]
	fn test_user_type_refusals_have_postgres_codes() {
		for (message, code) in [
			("The type 'posint' already exists", "42710"),
			("The type 'posint' does not exist", "42704"),
			(
				"Invalid statement: Cannot remove the type 'posint': the field 'n' on the table 't' has a type that names it",
				"2BP01",
			),
			("The type 'mood' already has the value 'sad'", "42710"),
			("The type 'mood' has no value 'meh'; its values are 'sad', 'happy'", "22023"),
			(
				"The type 'posint' is not a union of string labels, so it has no values to alter",
				"42809",
			),
			("The type 'mood' is not a domain; remove it with DROP TYPE", "42809"),
			("The type 'd' is a domain; remove it with DROP DOMAIN", "42809"),
			(
				"Invalid statement: The type 'mood' lists 1024 labels; a union holds at most 1023",
				"54000",
			),
			(
				"The type 'mood' cannot take another value: a union holds at most 1023 values over its life",
				"54000",
			),
			(
				"Invalid statement: Cannot change the type 'amount': the field 'a' on the table 'ledger' holds a value it does not admit: Expected `amount (constraint small failed)` but found `500i32`",
				"23514",
			),
			(
				"Invalid statement: Cannot change the type 'maybe': the field 'm' on the table 'ledger' holds a value it does not admit: Expected `maybe (i32)` but found `NULL`",
				"23502",
			),
			(
				"Invalid statement: Cannot change the type 'jdom': the field 'j' on the table 't' holds a value it does not admit: Expected `jdom (constraint c failed)` but found `NULL`",
				"23514",
			),
		] {
			assert_eq!(user_type_sqlstate(message), Some(code), "{message}");
		}
		assert_eq!(
			engine_sqlstate(
				"Couldn't coerce value for field `n` of `t:1`: Expected `posint (constraint positive failed)` but found `-1`"
			),
			Some("23514")
		);
		assert_eq!(user_type_sqlstate("Invalid statement: something else"), None);
		for (message, code) in [
			("The sequence 'orders_seq' already exists", Some("42P07")),
			("The sequence 'orders_seq' does not exist", Some("42P01")),
			("The sequence 'orders_seq' is exhausted", None),
			("The table 'orders_seq' does not exist", None),
		] {
			assert_eq!(sequence_sqlstate(message), code, "{message}");
		}
		for message in [
			"Cannot migrate field `owner_id` of table `badge`: the index `badge_owner_id_key` reads it: remove the index, migrate, then define it again",
			"Cannot change field `owner_id` of table `badge`: the table is SCHEMAFULL in a database at compatibility level 4 and has rows, and the new definition does not accept every value the old one did: add MIGRATE EXISTING ROWS",
			"Invalid statement: Cannot change field `a` of table `t`: the field's TYPE does not accept NONE",
		] {
			assert_eq!(migration_refusal_sqlstate(message), Some("0A000"), "{message}");
			// The words a table or field name adds to the message do not choose the code.
			assert_eq!(PgError::from(&TypesError::internal(message.to_owned())).code, "0A000");
		}
		assert_eq!(migration_refusal_sqlstate("Cannot migrate table `t`: a reason"), None);
		assert_eq!(
			migration_refusal_sqlstate("Couldn't coerce value for field `Cannot change field `"),
			None
		);
		for (message, code) in [
			("PostgreSQL DDL lowering error: type \"d\" does not exist", "42704"),
			(
				"PostgreSQL DDL lowering error: constraint \"c\" for domain \"d\" already exists",
				"42710",
			),
			(
				"PostgreSQL DDL lowering error: constraint \"c\" of domain \"d\" does not exist",
				"42704",
			),
			("PostgreSQL DDL lowering error: column \"a\" specified more than once", "42701"),
			("PostgreSQL DDL lowering error: check constraint \"c\" already exists", "42710"),
			(
				"PostgreSQL DDL lowering error: constraint \"c\" for relation \"t\" already exists",
				"42710",
			),
			("PostgreSQL DDL lowering error: relation \"c\" already exists", "42P07"),
			(
				"PostgreSQL DDL lowering error: argument of CHECK must be type boolean, not type text",
				"42804",
			),
			(
				"PostgreSQL DDL lowering error: argument of NOT must be type boolean, not type integer",
				"42804",
			),
			(
				"PostgreSQL DDL lowering error: argument of IS NOT FALSE must be type boolean, not type date",
				"42804",
			),
			(
				"PostgreSQL DDL lowering error: invalid input syntax for type: boolean: \"x\"",
				"22P02",
			),
		] {
			assert_eq!(planner_sqlstate(message), Some(code), "{message}");
		}
	}

	#[test]
	fn test_the_construct_of_a_refusal_carries_none_of_the_statement() {
		for message in [
			"unsupported expression: ArrayConstructor { elements: [Literal { lit: Integer(918273645) }] }",
			"PostgreSQL SELECT lowering error: unsupported expression: Row { 918273645 }",
		] {
			let construct = unsupported_construct(message).expect("a planner refusal");
			assert!(!construct.contains("918273645"), "{construct}");
		}
	}

	#[test]
	fn test_structured_error_fields_for_check_not_null_coercion_and_fk_reject() {
		// CHECK constraint violation thrown from an event unwraps message and populates table +
		// constraint.
		let chk = TypesError::thrown(
			"Error while processing event chk_positive: An error occurred: new row for relation \"orders\" violates check constraint \"chk_positive\""
				.to_string(),
		);
		let pg = PgError::from(&chk);
		assert_eq!(pg.code, "23514");
		assert_eq!(pg.table_name(), Some("orders"));
		assert_eq!(pg.constraint_name(), Some("chk_positive"));
		assert_eq!(
			pg.message,
			"new row for relation \"orders\" violates check constraint \"chk_positive\""
		);

		// CHECK validation failure on existing rows.
		let chk_existing = TypesError::thrown(
			"An error occurred: check constraint \"chk_positive\" of relation \"orders\" is violated by some row"
				.to_string(),
		);
		let pg = PgError::from(&chk_existing);
		assert_eq!(pg.code, "23514");
		assert_eq!(pg.table_name(), Some("orders"));
		assert_eq!(pg.constraint_name(), Some("chk_positive"));

		// NOT NULL assertion failure populates table + column.
		let nn_assert = TypesError::internal(
			"Found NULL for field `email` on record `users:1`, but field must conform to: $value != NONE AND $value != NULL"
				.to_string(),
		);
		let pg = PgError::from(&nn_assert);
		assert_eq!(pg.code, "23502");
		assert_eq!(pg.table_name(), Some("users"));
		assert_eq!(pg.column_name(), Some("email"));

		// NOT NULL coercion failure populates table + column.
		let nn_coerce = TypesError::internal(
			"Couldn't coerce value for field `title` of `posts:42`: Expected `string` but found `NULL`"
				.to_string(),
		);
		let pg = PgError::from(&nn_coerce);
		assert_eq!(pg.code, "23502");
		assert_eq!(pg.table_name(), Some("posts"));
		assert_eq!(pg.column_name(), Some("title"));

		// SET NOT NULL existing nulls error populates table + column.
		let set_nn = TypesError::thrown(
			"An error occurred: column \"bio\" of relation \"profiles\" contains null values"
				.to_string(),
		);
		let pg = PgError::from(&set_nn);
		assert_eq!(pg.code, "23502");
		assert_eq!(pg.table_name(), Some("profiles"));
		assert_eq!(pg.column_name(), Some("bio"));

		// Type mismatch coercion error (42804) populates table + column.
		let mismatch = TypesError::internal(
			"Couldn't coerce value for field `count` of `items:9`: Expected `int` but found `'abc'`"
				.to_string(),
		);
		let pg = PgError::from(&mismatch);
		assert_eq!(pg.code, "42804");
		assert_eq!(pg.table_name(), Some("items"));
		assert_eq!(pg.column_name(), Some("count"));

		// Native SurrealDB ON DELETE REJECT populates table.
		let reject = TypesError::internal(
			"Cannot delete `parents:1` as it is referenced by `children:2` with an ON DELETE REJECT clause"
				.to_string(),
		);
		let pg = PgError::from(&reject);
		assert_eq!(pg.code, "23503");
		assert_eq!(pg.table_name(), Some("parents"));
	}

	#[test]
	fn test_builder_methods() {
		let err = PgError::check_violation("check violation")
			.with_detail("f > 0 violated")
			.with_hint("Check values")
			.with_position(42)
			.with_schema("public")
			.with_table("t")
			.with_column("c")
			.with_data_type("int4")
			.with_constraint("chk_c_positive");

		assert_eq!(err.code, "23514");
		assert_eq!(err.detail(), Some("f > 0 violated"));
		assert_eq!(err.hint(), Some("Check values"));
		assert_eq!(err.position(), Some(42));
		assert_eq!(err.schema_name(), Some("public"));
		assert_eq!(err.table_name(), Some("t"));
		assert_eq!(err.column_name(), Some("c"));
		assert_eq!(err.data_type_name(), Some("int4"));
		assert_eq!(err.constraint_name(), Some("chk_c_positive"));
	}
}
