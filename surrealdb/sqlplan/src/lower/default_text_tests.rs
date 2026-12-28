use surrealdb_types::ToSql;

use super::{
	Held, Moment, Number, Rejection, assign_float, assign_integer, civil_from_days,
	days_from_civil, number_text, read_bool, read_bytea, read_float, read_float_value,
	read_integer, read_numeric, read_uuid,
};
use crate::error::PlanError;
use crate::lower::ddl::lower_pgsql_ddl_definitions;

/// The statements that declare the column `c` of `data_type` with the default `default`, in every
/// form PostgreSQL has for it.
fn pgsql_column_declarations(data_type: &str, default: &str) -> [String; 2] {
	let column = format!("c {data_type} DEFAULT {default}");
	[format!("CREATE TABLE t ({column})"), format!("ALTER TABLE t ADD COLUMN {column}")]
}

/// The `DEFAULT` of the field that the last definition `sql` (a PostgreSQL statement) makes, as
/// SurrealQL, or the error that lowering it raises.
fn pgsql_field_default(sql: &str) -> Result<String, PlanError> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let definitions: Vec<String> =
		lower_pgsql_ddl_definitions(&stmt)?.iter().map(|expr| expr.to_sql()).collect();
	let field = definitions
		.iter()
		.rfind(|def| def.starts_with("DEFINE FIELD "))
		.expect("a field definition");
	let (_, rest) = field.split_once(" DEFAULT ").unwrap_or_else(|| panic!("{sql}: {field}"));
	Ok(rest.split_once(" PERMISSIONS").unwrap_or_else(|| panic!("{sql}: {field}")).0.to_owned())
}

/// The `DEFAULT` of the column `c` of `data_type` written as `default`, in every form PostgreSQL
/// has for a column, which must all lower alike.
fn pgsql_column_default(data_type: &str, default: &str) -> Result<String, PlanError> {
	let [create, alter] = pgsql_column_declarations(data_type, default);
	let created = pgsql_field_default(&create);
	let added = pgsql_field_default(&alter);
	match (&created, &added) {
		(Ok(created), Ok(added)) => assert_eq!(created, added, "{create}"),
		(Err(created), Err(added)) => {
			assert_eq!(created.to_string(), added.to_string(), "{create}")
		}
		(Ok(_), Err(_)) | (Err(_), Ok(_)) => panic!("{create}: {created:?} but {added:?}"),
	}
	created
}

/// Whether `default`, the lowered default of a column, is `expected`: a cast is judged by the
/// cast that it contains, because a cast is lowered inside the guard that answers NULL for a NULL
/// operand, and any other value as it is.
/// The kind that a column of the `numeric` type `data_type` is held as: `numeric` without a
/// precision, or with one above 28 digits, is a `bigdecimal`, and one with a precision of at most
/// 28 digits a `decimal`.
fn numeric_kind(data_type: &str) -> &'static str {
	let precision = data_type
		.split_once('(')
		.and_then(|(_, rest)| rest.split([',', ')']).next()?.trim().parse::<u32>().ok());
	if precision.is_some_and(|precision| precision <= 28) {
		"decimal"
	} else {
		"bigdecimal"
	}
}

/// The kind that a column of the temporal type `data_type` is held as.
fn temporal_kind(data_type: &str) -> &'static str {
	if data_type.starts_with("timestamptz") || data_type.contains("with time zone") {
		"datetime"
	} else if data_type.starts_with("timestamp") {
		"timestamp"
	} else {
		"date"
	}
}

fn is_default(default: &Result<String, PlanError>, expected: &str) -> bool {
	match default {
		Ok(default) if expected.starts_with('<') => default.contains(expected),
		Ok(default) => default == expected,
		Err(_) => false,
	}
}

#[test]
fn a_string_default_of_a_pgsql_column_is_the_value_its_type_reads_from_the_text() {
	for (data_type, text, expected) in [
		("smallint", "7", "7i16"),
		("smallint", " +7 ", "7i16"),
		("smallint", "-32768", "-32768i16"),
		("int2", "0x7F", "127i16"),
		("integer", "007", "7i32"),
		("integer", "1_000", "1000i32"),
		("integer", "0b101", "5i32"),
		("int4", "-0o17", "-15i32"),
		("bigint", "9223372036854775807", "9223372036854775807"),
		("bigint", "-9223372036854775808", "-9223372036854775808"),
		("boolean", "true", "true"),
		("boolean", "t", "true"),
		("boolean", "TRUE", "true"),
		("boolean", "yes", "true"),
		("boolean", "Y", "true"),
		("boolean", "on", "true"),
		("boolean", "1", "true"),
		("boolean", " tr ", "true"),
		("boolean", "f", "false"),
		("boolean", "False", "false"),
		("boolean", "no", "false"),
		("boolean", "OFF", "false"),
		("boolean", "of", "false"),
		("boolean", "0", "false"),
		("bool", "n", "false"),
		("numeric", "100", "<bigdecimal> '100'"),
		("numeric", " 1e2 ", "<bigdecimal> '100'"),
		("numeric", "+5.50", "<bigdecimal> '5.50'"),
		("numeric", ".5", "<bigdecimal> '0.5'"),
		("numeric", "-1.5E-3", "<bigdecimal> '-0.0015'"),
		("numeric", "0x1F", "<bigdecimal> '31'"),
		("numeric", "-0", "<bigdecimal> '0'"),
		("numeric(7, 2)", "100.5", "<decimal> '100.5'"),
		("numeric(40, 2)", "100.5", "<bigdecimal> '100.50'"),
		("decimal(29)", "7", "<bigdecimal> '7'"),
		("decimal", "1_0.5", "<bigdecimal> '10.5'"),
		("real", "1.5", "<f32> '1.5'"),
		("real", " 1e2 ", "<f32> '1e2'"),
		("float4", "-Infinity", "<f32> '-Infinity'"),
		("float(24)", "nan", "<f32> 'NaN'"),
		("double precision", "+.5", "<float> '.5'"),
		("float8", " inf ", "<float> 'Infinity'"),
		("float", "1E-2", "<float> '1E-2'"),
		(
			"uuid",
			"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
			"<uuid> 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
		),
		(
			"uuid",
			"{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}",
			"<uuid> 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
		),
		(
			"uuid",
			"a0eebc999c0b4ef8bb6d6bb9bd380a11",
			"<uuid> 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
		),
		(
			"uuid",
			"a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
			"<uuid> 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
		),
		("timestamptz", "2020-01-02 03:04:05", "<datetime> '2020-01-02T03:04:05Z'"),
		("timestamptz", "2020-01-02T03:04:05.250+02", "<datetime> '2020-01-02T03:04:05.25+02:00'"),
		(
			"timestamp with time zone",
			" 2020-01-02 03:04:05-0830 ",
			"<datetime> '2020-01-02T03:04:05-08:30'",
		),
		("timestamp", "2020-01-02 03:04", "<timestamp> '2020-01-02T03:04:00Z'"),
		("timestamp", "2020-01-02 03:04:05Z", "<timestamp> '2020-01-02T03:04:05Z'"),
		("timestamp without time zone", "2020-01-02", "<timestamp> '2020-01-02T00:00:00Z'"),
		("date", "2020-01-02", "<date> '2020-01-02T00:00:00Z'"),
		("date", "2020-01-02 23:59:59", "<date> '2020-01-02T00:00:00Z'"),
	] {
		let default = pgsql_column_default(data_type, &format!("'{text}'"));
		assert!(is_default(&default, expected), "{data_type} {text:?}: {default:?}");
	}
}

#[test]
fn a_string_default_of_a_bytea_column_is_the_bytes_the_text_spells() {
	for (text, expected) in [
		("\\xDEADBEEF", "b\"DEADBEEF\""),
		("\\xdeadbeef", "b\"DEADBEEF\""),
		("\\x", "b\"\""),
		("\\xDE AD\tBE\nEF\r", "b\"DEADBEEF\""),
		("\\xDEADBEEF ", "b\"DEADBEEF\""),
		("abc", "b\"616263\""),
		("", "b\"\""),
		("a\\000b", "b\"610062\""),
		("a\\\\000b", "b\"615C30303062\""),
		("\\\\xDEADBEEF", "b\"5C784445414442454546\""),
		("\\377\\000", "b\"FF00\""),
		("é", "b\"C3A9\""),
	] {
		let default = pgsql_column_default("bytea", &format!("'{text}'"));
		assert!(is_default(&default, expected), "{text:?}: {default:?}");
	}
}

#[test]
fn a_parenthesised_or_cast_string_default_is_read_as_the_bare_literal_is() {
	for (data_type, text, expected) in [
		("integer", "7", "7i32"),
		("boolean", "yes", "true"),
		("bytea", "\\xDEADBEEF", "b\"DEADBEEF\""),
		("numeric", "1e2", "<bigdecimal> '100'"),
		(
			"uuid",
			"A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
			"<uuid> 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
		),
		("timestamptz", "2020-01-02 03:04:05", "<datetime> '2020-01-02T03:04:05Z'"),
	] {
		let spellings = [
			format!("('{text}')"),
			format!("((('{text}')))"),
			format!("'{text}'::{data_type}"),
			format!("('{text}'::{data_type})"),
			format!("('{text}')::{data_type}"),
			format!("CAST('{text}' AS {data_type})"),
		];
		for default in spellings {
			let lowered = pgsql_column_default(data_type, &default);
			assert!(is_default(&lowered, expected), "{data_type} DEFAULT {default}: {lowered:?}");
		}
	}
}

#[test]
fn a_string_default_that_the_type_of_its_column_does_not_read_is_refused_when_the_table_is_created()
{
	for (data_type, text, sqlstate) in [
		("boolean", "maybe", "22P02"),
		("boolean", "o", "22P02"),
		("boolean", "", "22P02"),
		("boolean", "truee", "22P02"),
		("boolean", "2", "22P02"),
		("smallint", "abc", "22P02"),
		("integer", "", "22P02"),
		("integer", "7.5", "22P02"),
		("integer", "1e2", "22P02"),
		("integer", "7 8", "22P02"),
		("integer", "1__0", "22P02"),
		("integer", "0x", "22P02"),
		("bigint", "- 7", "22P02"),
		("smallint", "32768", "22000"),
		("smallint", "-32769", "22000"),
		("integer", "2147483648", "22000"),
		("bigint", "9223372036854775808", "22000"),
		("bytea", "\\xDEADBEE", "22023"),
		("bytea", "\\xZZ", "22023"),
		("bytea", "\\xDE A D", "22023"),
		("bytea", "a\\b", "22P02"),
		("bytea", "\\777", "22P02"),
		("bytea", " \\xDEADBEEF", "22P02"),
		("bytea", "\\XDEADBEEF", "22P02"),
		("numeric", "abc", "22P02"),
		("numeric", "1.2.3", "22P02"),
		("numeric", "1e", "22P02"),
		("numeric", "1_.5", "22P02"),
		("numeric", "NaN", "0A000"),
		("numeric", "-Infinity", "0A000"),
		("numeric(5,30)", "0.00000000000000000000000000001", "0A000"),
		("numeric", "1e131072", "22000"),
		("numeric", "0.00000000000000000000000000001e-16383", "22000"),
		("real", "abc", "22P02"),
		("real", "1e", "22P02"),
		("real", "1e400", "22000"),
		("real", "3.5e38", "22000"),
		("real", "1e-46", "22000"),
		("double precision", "1e400", "22000"),
		("double precision", "1e-400", "22000"),
		("double precision", "0x1F", "0A000"),
		("uuid", "urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "22P02"),
		("uuid", " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "22P02"),
		("uuid", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1", "22P02"),
		("uuid", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "22P02"),
		("date", "today", "0A000"),
		("date", "January 2, 2020", "0A000"),
		("date", "2020-1-2", "0A000"),
		("date", "2020-02-30", "22000"),
		("date", "2020-01-02 10:11:12+02", "0A000"),
		("timestamp", "2020-01-02 03:04:05+02", "0A000"),
		("timestamp", "2020-01-02 03:04:05.1234567", "0A000"),
		("timestamp", "2020-01-02 24:00:00", "22000"),
		("timestamp", "infinity", "0A000"),
		("timestamptz", "2020-01-02 03:04:05 PST", "0A000"),
		("timestamptz", "2020-01-02 03:04:05+16", "22000"),
		("timestamptz", "now", "0A000"),
		("time", "3:04:05", "0A000"),
		("time", "030405", "0A000"),
		("time", "03:04:05.1234567", "0A000"),
		("time", "2020-01-02 03:04:05", "0A000"),
		("time", "03:04:05 PST", "0A000"),
		("time", "03:04:05 pm", "0A000"),
		("time", "24:00:01", "22000"),
		("time", "25:00:00", "22000"),
		("time", "03:60:00", "22000"),
		("time", "03:04:60", "22000"),
		("timetz", "03:04:05+16", "22000"),
		("time with time zone", "03:04:05+02:60", "22000"),
	] {
		for default in [format!("'{text}'"), format!("('{text}')")] {
			let err = pgsql_column_default(data_type, &default)
				.expect_err(&format!("{data_type} DEFAULT {default} lowered"));
			assert_eq!(err.pg_sqlstate(), sqlstate, "{data_type} DEFAULT {default}: {err}");
		}
	}
}

#[test]
fn the_refusal_of_a_string_default_says_what_the_text_was_read_as() {
	let message = |data_type: &str, default: &str| {
		pgsql_column_default(data_type, default).expect_err("refused").to_string()
	};
	assert_eq!(message("boolean", "'maybe'"), "invalid input syntax for type: boolean: \"maybe\"");
	assert_eq!(
		message("int4", "'2147483648'"),
		"data exception: value \"2147483648\" is out of range for type integer"
	);
	assert_eq!(
		message("bytea", "'\\xDEADBEE'"),
		"invalid parameter value: invalid hexadecimal data: odd number of digits"
	);
	assert_eq!(
		message("bytea", "'\\xDEZ'"),
		"invalid parameter value: invalid hexadecimal digit: \"Z\""
	);
	assert_eq!(
		message("numeric", "'NaN'"),
		"unsupported expression: the default \"NaN\" of a numeric column: the decimal and bigdecimal kinds have no NaN or infinity"
	);
	assert_eq!(
		message("timestamp", "'now'"),
		"unsupported expression: the default \"now\" of a timestamp column: only the ISO 8601 spelling YYYY-MM-DD[ hh:mm[:ss[.ffffff]]][zone] is read"
	);
}

#[test]
fn a_string_default_of_a_column_that_no_reader_covers_is_kept_as_it_is() {
	for data_type in ["text", "varchar(3)", "character varying", "char(3)", "money", "inet", "mood"]
	{
		for default in ["'abc'", "('abc')"] {
			assert_eq!(
				pgsql_column_default(data_type, default).as_deref().ok(),
				Some("'abc'"),
				"{data_type} DEFAULT {default}"
			);
		}
	}
}

#[test]
fn a_default_of_a_pgsql_column_that_is_not_a_string_literal_is_not_read_as_text() {
	for (data_type, default, expected) in [
		("integer", "7", "7"),
		("integer", "(7)", "7"),
		("boolean", "true", "true"),
		("numeric", "1.5", "1.5dec"),
		("integer", "NULL", "NULL"),
		("bytea", "NULL", "NULL"),
		("uuid", "NULL", "NULL"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		assert!(is_default(&lowered, expected), "{data_type} DEFAULT {default}: {lowered:?}");
	}
}

#[test]
fn the_text_of_a_boolean_default_is_read_as_boolin_reads_it() {
	for (text, expected) in [
		("t", true),
		("TRUE", true),
		("tr", true),
		("tru", true),
		("y", true),
		("ye", true),
		("Yes", true),
		("on", true),
		("ON", true),
		("1", true),
		("\t true\n", true),
		("f", false),
		("fa", false),
		("fals", false),
		("n", false),
		("No", false),
		("of", false),
		("off", false),
		("0", false),
		(" \r\nF ", false),
	] {
		assert_eq!(read_bool(text), Ok(expected), "{text:?}");
	}
	for text in [
		"", " ", "o", "ono", "offf", "truee", "yess", "nope", "2", "11", "01", "-1", "+1", "t r",
		"yes no",
	] {
		assert_eq!(read_bool(text), Err(Rejection::Syntax), "{text:?}");
	}
}

#[test]
fn the_text_of_an_integer_default_is_read_as_the_input_functions_read_it() {
	for (text, bits, expected) in [
		("7", 16, 7),
		(" \t-7\n", 32, -7),
		("+0007", 64, 7),
		("0x1F", 16, 31),
		("0X1f", 32, 31),
		("0x_1", 32, 1),
		("0o17", 32, 15),
		("0b101", 32, 5),
		("-0x8000", 16, -32768),
		("1_000_000", 32, 1_000_000),
		("32767", 16, 32767),
		("-32768", 16, -32768),
		("2147483647", 32, 2147483647),
		("-9223372036854775808", 64, i64::MIN),
		("9223372036854775807", 64, i64::MAX),
	] {
		assert_eq!(read_integer(text, bits), Ok(expected), "{text:?} as {bits} bits");
	}
	for text in [
		"", " ", "-", "+", "- 7", "7 8", "7.0", "1e2", "abc", "0x", "0xg", "0b2", "0o8", "_1",
		"1_", "1__0", "0x1F_", "٣",
	] {
		assert_eq!(read_integer(text, 64), Err(Rejection::Syntax), "{text:?}");
	}
	for (text, bits) in [
		("32768", 16),
		("-32769", 16),
		("2147483648", 32),
		("0x80000000", 32),
		("9223372036854775808", 64),
	] {
		assert_eq!(read_integer(text, bits), Err(Rejection::Range), "{text:?} as {bits} bits");
	}
	// A value that cannot fit is out of range before the text after it is looked at; one that
	// can only just not fit is out of range only once the text is known to end there.
	assert_eq!(read_integer("99999999999999999999x", 64), Err(Rejection::Range));
	assert_eq!(read_integer("2147483650x", 32), Err(Rejection::Range));
	assert_eq!(read_integer("2147483648x", 32), Err(Rejection::Syntax));
}

#[test]
fn the_text_of_a_float_default_is_read_as_the_input_functions_read_it() {
	for (text, single, expected) in [
		("1.5", false, "1.5"),
		(" +1.5 ", false, "1.5"),
		("-.5", true, "-.5"),
		("5.", false, "5."),
		("1E+2", true, "1E+2"),
		("1e-310", false, "1e-310"),
		("4.9e-324", false, "4.9e-324"),
		("1e-40", true, "1e-40"),
		("3.4028235e38", true, "3.4028235e38"),
		("0e999999999999", false, "0e999999999999"),
		("nan", false, "NaN"),
		("-NaN", true, "NaN"),
		("inf", false, "Infinity"),
		("-Infinity", true, "-Infinity"),
		(" +INF ", false, "Infinity"),
	] {
		assert_eq!(read_float(text, single).as_deref(), Ok(expected), "{text:?}");
	}
	for text in [
		"",
		" ",
		"-",
		".",
		"e5",
		"1e",
		"1e+",
		"1 e5",
		"1e 5",
		"1_000",
		"abc",
		"infinit",
		"infinityx",
		"0x",
	] {
		assert_eq!(read_float(text, false), Err(Rejection::Syntax), "{text:?}");
	}
	for (text, single) in [
		("1e400", false),
		("-1e400", false),
		("1e-400", false),
		("2e-324", false),
		("3.4028236e38", true),
		("1e-46", true),
		("1e999e", false),
	] {
		assert_eq!(read_float(text, single), Err(Rejection::Range), "{text:?}");
	}
	assert!(matches!(read_float("0x1F", false), Err(Rejection::Unsupported(_))));
}

#[test]
fn the_text_of_a_numeric_default_is_read_as_numeric_in_reads_it() {
	for (text, typmod, expected) in [
		("100", None, "100"),
		(" 1e2 ", None, "100"),
		("-0", None, "0"),
		("0e999999", None, "0"),
		("+5.50", None, "5.5"),
		(".5", None, "0.5"),
		("5.", None, "5"),
		("1_0.5", None, "10.5"),
		("0.1e1_0", None, "1000000000"),
		("-1.5E-3", None, "-0.0015"),
		("0x1F", None, "31"),
		("-0x_1F", None, "-31"),
		("0o17", None, "15"),
		("0b101", None, "5"),
		("79228162514264337593543950335", None, "79228162514264337593543950335"),
		("1.2345678901234567890123456789", None, "1.2345678901234567890123456789"),
		("1e28", None, "10000000000000000000000000000"),
		("0.1e-27", None, "0.0000000000000000000000000001"),
		("100.555", Some((7, 2)), "100.56"),
		("-100.555", Some((7, 2)), "-100.56"),
		("100.554", Some((7, 2)), "100.55"),
		("0.000000001", Some((7, 2)), "0"),
		("-5.5", Some((5, 0)), "-6"),
		("99999.4", Some((7, 2)), "99999.4"),
		("0.5", Some((1, 0)), "1"),
		("1234", Some((2, -2)), "1200"),
		("0.001", Some((3, 5)), "0.001"),
	] {
		assert_eq!(
			read_numeric(text, typmod.as_slice(), Held::Decimal).as_deref(),
			Ok(expected),
			"{text:?} {typmod:?}"
		);
	}
	for text in [
		"", " ", "abc", "1.2.3", "1e", "1e 5", ".e2", ".", "1__0", "1_.5", "1._5", "_1", "0x",
		"0x1F.8", "0xg", "infinit", "NaNx", "1 2",
	] {
		assert_eq!(read_numeric(text, &[], Held::Decimal), Err(Rejection::Syntax), "{text:?}");
	}
	for (text, typmod) in [
		("12345678", Some((7, 2))),
		("99999.995", Some((7, 2))),
		("99999.5", Some((5, 0))),
		("100000", Some((5, 0))),
		("1e99999999999", None),
	] {
		assert_eq!(
			read_numeric(text, typmod.as_slice(), Held::Decimal),
			Err(Rejection::Range),
			"{text:?} {typmod:?}"
		);
	}
	for text in [
		"NaN",
		"nan",
		"Infinity",
		"-Infinity",
		"+inf",
		"inf ",
		"1e29",
		"1e-29",
		"79228162514264337593543950336",
		"1.00000000000000000000000000001",
		"123456789012345678901234567890.1",
	] {
		assert!(
			matches!(read_numeric(text, &[], Held::Decimal), Err(Rejection::Unsupported(_))),
			"{text:?}"
		);
	}
}

#[test]
fn the_text_of_a_uuid_default_is_read_as_uuid_in_reads_it() {
	let canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
	for text in [
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
		"a0eebc999c0b4ef8bb6d6bb9bd380a11",
		"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
		"{a0eebc999c0b4ef8bb6d6bb9bd380a11}",
		"a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
		"a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11",
	] {
		assert_eq!(read_uuid(text).as_deref(), Ok(canonical), "{text:?}");
	}
	for text in [
		"",
		"urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		" a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 ",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1g",
		"a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
		"-a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"a0e-ebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
	] {
		assert_eq!(read_uuid(text), Err(Rejection::Syntax), "{text:?}");
	}
}

#[test]
fn the_text_of_a_bytea_default_is_read_as_byteain_reads_it() {
	for (text, expected) in [
		("\\xDEADBEEF", vec![0xDE, 0xAD, 0xBE, 0xEF]),
		("\\x", vec![]),
		("\\x DE\tAD\nBE\rEF ", vec![0xDE, 0xAD, 0xBE, 0xEF]),
		("", vec![]),
		("abc", vec![b'a', b'b', b'c']),
		("a\\000b\\377", vec![b'a', 0, b'b', 0xFF]),
		("\\\\", vec![b'\\']),
		("\\\\xDE", vec![b'\\', b'x', b'D', b'E']),
		("\\\\000", vec![b'\\', b'0', b'0', b'0']),
		("é", vec![0xC3, 0xA9]),
	] {
		assert_eq!(read_bytea(text), Ok(expected), "{text:?}");
	}
	for (text, message) in [
		("\\xDEADBEE", "invalid hexadecimal data: odd number of digits"),
		("\\xD", "invalid hexadecimal data: odd number of digits"),
		("\\xZZ", "invalid hexadecimal digit: \"Z\""),
		("\\xDE A D", "invalid hexadecimal digit: \" \""),
		("\\xDE\\xAD", "invalid hexadecimal digit: \"\\\""),
		("\\xD\nE", "invalid hexadecimal digit: \"\n\""),
		("\\xDÉ", "invalid hexadecimal digit: \"É\""),
	] {
		assert_eq!(read_bytea(text), Err(Rejection::Hex(message.to_owned())), "{text:?}");
	}
	for text in [
		"a\\b",
		"\\",
		"\\7",
		"\\777",
		"\\400",
		"\\0",
		"\\00",
		"\\08",
		"\\XDEADBEEF",
		" \\xDEADBEEF",
		"\\ x",
	] {
		assert_eq!(read_bytea(text), Err(Rejection::Syntax), "{text:?}");
	}
}

#[test]
fn a_cast_string_default_is_assigned_to_the_precision_and_scale_of_its_numeric_column() {
	for (data_type, default, expected) in [
		("numeric(5,2)", "'1.999'", "'2'"),
		("numeric(5,2)", "'1.999'::numeric", "'2'"),
		("numeric(5,2)", "CAST('1.999' AS numeric)", "'2'"),
		("numeric(5,2)", "('1.999'::numeric)", "'2'"),
		("numeric(5,2)", "('1.999')::numeric", "'2'"),
		("numeric(5,2)", "'1.999'::numeric(6,3)", "'2'"),
		("numeric(5,2)", "'1.2449'::numeric(6,3)", "'1.25'"),
		("numeric(5,2)", "'999.994'::numeric", "'999.99'"),
		("numeric(5,2)", "'5'::numeric(3)", "'5'"),
		("numeric(5)", "'-5.5'::numeric", "'-6'"),
		("numeric", "'1.999'::numeric(6,3)", "'1.999'"),
		("numeric(6,3)", "'1.999'::numeric(5,2)", "'2'"),
		("numeric(3,5)", "'0.001'::numeric", "'0.001'"),
		("numeric(5,2)", "'1.00000000000000000000000000001'::numeric", "'1'"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		let kind = numeric_kind(data_type);
		assert!(
			is_default(&lowered, &format!("<{kind}> {expected}")),
			"{data_type} DEFAULT {default}: {lowered:?}"
		);
	}
}

#[test]
fn a_string_default_cast_to_a_number_type_is_converted_to_the_numeric_column_that_holds_it() {
	for (data_type, default, expected) in [
		("numeric(5,2)", "'5'::int", "'5'"),
		("numeric(5,2)", "'5'::integer", "'5'"),
		("numeric(5,2)", "'5'::smallint", "'5'"),
		("numeric(5,2)", "'5'::bigint", "'5'"),
		("numeric(5,2)", "'0x1F'::int", "'31'"),
		("numeric(5,2)", "' 7 '::bigint", "'7'"),
		("numeric(7,2)", "'99999'::int", "'99999'"),
		("numeric", "'7'::bigint", "'7'"),
		("numeric(5,2)", "'1.999'::float8", "'2'"),
		("numeric(5,2)", "'1.999'::real", "'2'"),
		("numeric(5,2)", "'0.005'::float8", "'0.01'"),
		("numeric(5,2)", "'0.015'::float8", "'0.02'"),
		("numeric(5,2)", "'2.675'::float8", "'2.68'"),
		("numeric(5,2)", "'-0'::float8", "'0'"),
		("numeric(3,5)", "'0.001'::float8", "'0.001'"),
		("numeric", "'0.1'::real", "'0.1'"),
		("numeric", "'0.1'::float8", "'0.1'"),
		("numeric", "'16777217'::real", "'16777200'"),
		("numeric", "'123456789.123456789'::float8", "'123456789.123457'"),
		("numeric", "'1e-5'::real", "'0.00001'"),
		("numeric", "'1e20'::float8", "'100000000000000000000'"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		let kind = numeric_kind(data_type);
		assert!(
			is_default(&lowered, &format!("<{kind}> {expected}")),
			"{data_type} DEFAULT {default}: {lowered:?}"
		);
	}
}

#[test]
fn a_cast_string_default_that_overflows_its_numeric_column_is_refused_when_the_table_is_created() {
	for (data_type, default, sqlstate) in [
		("numeric(5,2)", "'12345.678'::numeric", "22000"),
		("numeric(5,2)", "'1000'::numeric", "22000"),
		("numeric(5,2)", "'999.995'::numeric", "22000"),
		("numeric(5,2)", "'12345.678'::numeric(9,3)", "22000"),
		("numeric(5,2)", "'12345.678'::numeric(6,3)", "22000"),
		("numeric(5,2)", "'123456'::int", "22000"),
		("numeric(5,2)", "'99999'::int", "22000"),
		("numeric(7,2)", "'100000'::int", "22000"),
		("numeric(5,2)", "'1e39'::float8", "22000"),
		("numeric(5,2)", "'7.5'::int", "22P02"),
		("numeric(5,2)", "'abc'::int", "22P02"),
		("numeric(5,2)", "'3000000000'::int", "22000"),
		("numeric(5,2)", "'1e'::float8", "22P02"),
		("numeric(5,2)", "'NaN'::float8", "0A000"),
		("numeric(5,2)", "'Infinity'::real", "0A000"),
		("numeric(5,2)", "'NaN'::numeric", "0A000"),
	] {
		let err = pgsql_column_default(data_type, default)
			.expect_err(&format!("{data_type} DEFAULT {default} lowered"));
		assert_eq!(err.pg_sqlstate(), sqlstate, "{data_type} DEFAULT {default}: {err}");
	}
}

#[test]
fn the_text_of_a_numeric_default_is_rounded_by_each_typmod_it_passes_through() {
	for (text, typmods, expected) in [
		("1.2449", &[(6, 3), (5, 2)][..], "1.25"),
		("1.2449", &[(5, 2)], "1.24"),
		("1.999", &[(6, 3), (5, 2)], "2"),
		("999.994", &[(5, 2)], "999.99"),
		("1.00000000000000000000000000001", &[(5, 2)], "1"),
		("-0.005", &[(5, 2)], "-0.01"),
		("1234", &[(5, -2)], "1200"),
		("15", &[(5, -1), (4, 0)], "20"),
	] {
		assert_eq!(
			read_numeric(text, typmods, Held::Decimal).as_deref(),
			Ok(expected),
			"{text:?} {typmods:?}"
		);
	}
	assert_eq!(read_numeric("999.995", &[(6, 3), (5, 2)], Held::Decimal), Err(Rejection::Range));
	assert_eq!(read_numeric("12345.678", &[(6, 3), (5, 2)], Held::Decimal), Err(Rejection::Range));
	assert!(matches!(
		read_numeric("1.00000000000000000000000000001", &[], Held::Decimal),
		Err(Rejection::Unsupported(_))
	));
}

#[test]
fn a_numeric_default_of_the_bigdecimal_kind_has_the_digits_and_the_scale_postgresql_gives_it() {
	let long = "12345678901234567890123456789012345678901234567890.123456789012345678901234567890";
	for (text, typmods, expected) in [
		("1.00000000000000000000000000001", &[][..], "1.00000000000000000000000000001"),
		("1.50", &[], "1.50"),
		("-0.00", &[], "0.00"),
		("-0", &[], "0"),
		("0e5", &[], "0"),
		("1.5e2", &[], "150"),
		("1.50e1", &[], "15.0"),
		("1e-3", &[], "0.001"),
		(long, &[], long),
		("0x1F", &[], "31"),
		("0b101", &[(30, 2)], "5.00"),
		(
			"0x123456789ABCDEF0123456789ABCDEF0123456789ABCDEF",
			&[],
			"27898229935051914142968983831921934135401027036219428335",
		),
		("1.5", &[(10, 3)], "1.500"),
		("1.5", &[(10, 3), (12, 5)], "1.50000"),
		(
			"12345678901234567890123456789012345.555",
			&[(40, 2)],
			"12345678901234567890123456789012345.56",
		),
		("1.00000000000000000000000000001", &[(50, 10)], "1.0000000000"),
		("12345678901234567890123456789.5", &[(30, -5)], "12345678901234567890123500000"),
		("-0.004", &[(40, 2)], "0.00"),
		("0.05", &[(53, 54)], "0.050000000000000000000000000000000000000000000000000000"),
	] {
		assert_eq!(
			read_numeric(text, typmods, Held::BigDecimal).as_deref(),
			Ok(expected),
			"{text:?} {typmods:?}"
		);
	}
	let widest = format!("1{}", "0".repeat(131_071));
	assert_eq!(read_numeric("1e131071", &[], Held::BigDecimal).as_deref(), Ok(widest.as_str()));
	assert_eq!(read_numeric("1e131072", &[], Held::BigDecimal), Err(Rejection::Range));
	let smallest = format!("0.{}1", "0".repeat(16_382));
	assert_eq!(read_numeric("1e-16383", &[], Held::BigDecimal).as_deref(), Ok(smallest.as_str()));
	assert_eq!(read_numeric("1e-16384", &[], Held::BigDecimal), Err(Rejection::Range));
	let overflows_the_scale = format!("0.{}5", "0".repeat(20_000));
	for (text, typmods) in [
		("99999999999999999999999999999999999999999.99999999995", &[(50, 10)][..]),
		("123456789012345678901234567890123456789012.5", &[(40, 2)]),
		("1e99999999999", &[]),
		("0.5e-16383", &[]),
		("5.0e-16383", &[]),
		("0e-16384", &[]),
		(overflows_the_scale.as_str(), &[(10, 2)]),
	] {
		for held in [Held::BigDecimal, Held::Decimal] {
			assert_eq!(
				read_numeric(text, typmods, held),
				Err(Rejection::Range),
				"{:?} {typmods:?} {held:?}",
				&text[..text.len().min(30)]
			);
		}
	}
	assert!(read_numeric("5e-16383", &[], Held::BigDecimal).is_ok());
	for text in ["NaN", "-Infinity", "inf"] {
		assert!(
			matches!(read_numeric(text, &[], Held::BigDecimal), Err(Rejection::Unsupported(_))),
			"{text:?}"
		);
	}
	let radix = format!("0x{}", "f".repeat(4_097));
	assert!(matches!(read_numeric(&radix, &[], Held::BigDecimal), Err(Rejection::Unsupported(_))));
	assert!(read_numeric(&radix[..4_098], &[], Held::BigDecimal).is_ok());
}

#[test]
fn a_numeric_default_of_the_decimal_kind_is_still_refused_beyond_what_the_kind_holds() {
	for (text, typmods) in [
		("1.00000000000000000000000000001", &[][..]),
		("0.00000000000000000000000000001", &[(5, 30)]),
		("1e29", &[]),
	] {
		assert!(
			matches!(read_numeric(text, typmods, Held::Decimal), Err(Rejection::Unsupported(_))),
			"{text:?} {typmods:?}"
		);
	}
	assert_eq!(
		read_numeric("1.00000000000000000000000000001", &[(10, 2)], Held::Decimal).as_deref(),
		Ok("1")
	);
}

#[test]
fn a_string_default_of_a_wide_numeric_column_is_a_bigdecimal_with_the_digits_it_has() {
	for (data_type, default, expected) in [
		(
			"numeric",
			"'1.00000000000000000000000000001'",
			"<bigdecimal> '1.00000000000000000000000000001'",
		),
		("numeric", "'1.50'", "<bigdecimal> '1.50'"),
		("numeric", "'1.5'::numeric(10,3)", "<bigdecimal> '1.500'"),
		("numeric", "'0.1'::float8", "<bigdecimal> '0.1'"),
		("numeric", "'123456789012345678'::int8", "<bigdecimal> '123456789012345678'"),
		(
			"numeric(40,2)",
			"'12345678901234567890123456789012345.555'",
			"<bigdecimal> '12345678901234567890123456789012345.56'",
		),
		("numeric(50,10)", "'1.00000000000000000000000000001'", "<bigdecimal> '1.0000000000'"),
		(
			"numeric(50,10)",
			"'1.00000000000000000000000000001'::numeric",
			"<bigdecimal> '1.0000000000'",
		),
		("numeric(10,2)", "'1.00000000000000000000000000001'::numeric", "<decimal> '1'"),
		("numeric(10,2)", "'1.5'", "<decimal> '1.5'"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		assert!(is_default(&lowered, expected), "{data_type} DEFAULT {default}: {lowered:?}");
	}
	let wide_float = pgsql_column_default("numeric", "'1e300'::float8").expect("a default");
	assert!(wide_float.contains(&format!("<bigdecimal> '1{}'", "0".repeat(300))), "{wide_float}");
	// Uncast numeric defaults exceeding the column precision/scale are accepted at DDL time,
	// matching PostgreSQL's `cookDefault`, while explicit casts enforce typmod at DDL time.
	let uncast_overflow = pgsql_column_default("numeric(1,1)", "'99.9'");
	assert!(
		is_default(&uncast_overflow, "<decimal> '99.9'"),
		"numeric(1,1) DEFAULT '99.9': {uncast_overflow:?}"
	);
	for (data_type, default, sqlstate) in [
		("numeric(40,2)", "'123456789012345678901234567890123456789012.5'::numeric(40,2)", "22000"),
		("numeric", "'1e131072'", "22000"),
		("numeric", "'NaN'", "0A000"),
		("numeric", "'Infinity'", "0A000"),
		("numeric(5,30)", "'0.00000000000000000000000000001'", "0A000"),
	] {
		let err = pgsql_column_default(data_type, default)
			.expect_err(&format!("{data_type} DEFAULT {default} lowered"));
		assert_eq!(err.pg_sqlstate(), sqlstate, "{data_type} DEFAULT {default}: {err}");
	}
}

#[test]
fn a_float_is_converted_to_numeric_with_the_significant_digits_that_postgresql_keeps() {
	for (number, single, expected) in [
		("1.999", false, "1.999e0"),
		("-0", false, "-0e0"),
		("0.1", false, "1e-1"),
		("123456789.123456789", false, "1.23456789123457e8"),
		("0.1", true, "1e-1"),
		("16777217", true, "1.67772e7"),
		("NaN", false, "NaN"),
		("-Infinity", true, "-Infinity"),
	] {
		let float = read_float_value(number, single).expect("a float");
		assert_eq!(number_text(&float), expected, "{number:?}");
	}
}

#[test]
fn the_text_of_a_timestamp_default_is_rounded_to_the_precision_of_its_column() {
	for (data_type, text, expected) in [
		("timestamp(0)", "2020-01-02 03:04:05.9", "2020-01-02T03:04:06Z"),
		("timestamp(0)", "2020-01-02 03:04:05.4", "2020-01-02T03:04:05Z"),
		("timestamp(0)", "2020-01-02 03:04:05.5", "2020-01-02T03:04:06Z"),
		("timestamp(0)", "2020-01-02 03:04:59.5", "2020-01-02T03:05:00Z"),
		("timestamp(0)", "2020-01-02 03:59:59.5", "2020-01-02T04:00:00Z"),
		("timestamp(0)", "2020-01-02 23:59:59.5", "2020-01-03T00:00:00Z"),
		("timestamp(0)", "2020-12-31 23:59:59.5", "2021-01-01T00:00:00Z"),
		("timestamp(0)", "2020-01-02T03:04:05.5", "2020-01-02T03:04:06Z"),
		("timestamp(0)", "2020-01-02 03:04:05.5Z", "2020-01-02T03:04:06Z"),
		("timestamp(1)", "2020-01-02 03:04:05.15", "2020-01-02T03:04:05.2Z"),
		("timestamp(1)", "2020-01-02 03:04:05.95", "2020-01-02T03:04:06Z"),
		("timestamp(3)", "2020-01-02 03:04:05.123456", "2020-01-02T03:04:05.123Z"),
		("timestamp(3)", "2020-01-02 03:04:05.1235", "2020-01-02T03:04:05.124Z"),
		("timestamp(3)", "2020-01-02 03:04:05.9995", "2020-01-02T03:04:06Z"),
		("timestamp(5)", "2020-01-02 03:04:05.123455", "2020-01-02T03:04:05.12346Z"),
		("timestamp(6)", "2020-01-02 03:04:05.123456", "2020-01-02T03:04:05.123456Z"),
		("timestamp(2)", "2020-01-02", "2020-01-02T00:00:00Z"),
		("timestamp(2)", "2020-01-02 03:04", "2020-01-02T03:04:00Z"),
		("timestamp(0) without time zone", "2020-01-02 03:04:05.9", "2020-01-02T03:04:06Z"),
		("timestamp", "2020-01-02 03:04:05.9", "2020-01-02T03:04:05.9Z"),
		("timestamptz(0)", "2020-01-02 03:04:05.9", "2020-01-02T03:04:06Z"),
		("timestamptz(2)", "2020-01-02 03:04:05.125", "2020-01-02T03:04:05.13Z"),
		("timestamp(0) with time zone", "2020-01-02 03:04:05.9", "2020-01-02T03:04:06Z"),
		("timestamptz(0)", "2020-01-02 03:04:05.5+02", "2020-01-02T03:04:06+02:00"),
		("timestamptz(0)", "2020-01-02 03:04:05.5-08:30", "2020-01-02T03:04:06-08:30"),
		// A precision above the maximum is the maximum.
		("timestamp(7)", "2020-01-02 03:04:05.123456", "2020-01-02T03:04:05.123456Z"),
		("timestamp(255)", "2020-01-02 03:04:05.123456", "2020-01-02T03:04:05.123456Z"),
		("timestamptz(9)", "2020-01-02 03:04:05.123456", "2020-01-02T03:04:05.123456Z"),
		("timestamp(06)", "2020-01-02 03:04:05.123456", "2020-01-02T03:04:05.123456Z"),
		// A date keeps its day whatever the time of day does.
		("date", "2020-01-02 23:59:59.9", "2020-01-02T00:00:00Z"),
	] {
		let default = pgsql_column_default(data_type, &format!("'{text}'"));
		let kind = temporal_kind(data_type);
		assert!(
			is_default(&default, &format!("<{kind}> '{expected}'")),
			"{data_type} {text:?}: {default:?}"
		);
	}
}

#[test]
fn an_exact_half_of_a_timestamp_default_rounds_away_from_the_start_of_the_year_2000() {
	for (data_type, text, expected) in [
		("timestamp(0)", "1999-12-31 23:59:59.5", "1999-12-31T23:59:59Z"),
		("timestamp(0)", "1999-12-31 23:59:59.6", "2000-01-01T00:00:00Z"),
		("timestamp(0)", "1999-12-31 23:59:59.4", "1999-12-31T23:59:59Z"),
		("timestamp(0)", "1999-12-31 23:59:58.5", "1999-12-31T23:59:58Z"),
		("timestamp(0)", "2000-01-01 00:00:00.5", "2000-01-01T00:00:01Z"),
		("timestamp(0)", "1970-01-01 00:00:00.5", "1970-01-01T00:00:00Z"),
		("timestamp(0)", "0001-01-01 00:00:00.5", "0001-01-01T00:00:00Z"),
		("timestamp(1)", "1999-12-31 23:59:59.95", "1999-12-31T23:59:59.9Z"),
		("timestamp(1)", "1999-12-31 23:59:59.05", "1999-12-31T23:59:59Z"),
		// The instant, not the wall clock, is what lies before or after the year 2000.
		("timestamptz(0)", "1999-12-31 23:59:59.5+00", "1999-12-31T23:59:59Z"),
		("timestamptz(0)", "1999-12-31 23:59:59.5Z", "1999-12-31T23:59:59Z"),
		("timestamptz(0)", "2000-01-01 01:59:59.5+02", "2000-01-01T01:59:59+02:00"),
		("timestamptz(0)", "2000-01-01 01:59:58.5+02", "2000-01-01T01:59:58+02:00"),
		("timestamptz(0)", "2000-01-01 00:00:00.5+02", "2000-01-01T00:00:00+02:00"),
		("timestamptz(0)", "2000-01-01 00:00:00.5-02", "2000-01-01T00:00:01-02:00"),
		("timestamptz(0)", "1999-12-31 23:59:59.5-02", "2000-01-01T00:00:00-02:00"),
	] {
		let default = pgsql_column_default(data_type, &format!("'{text}'"));
		let kind = temporal_kind(data_type);
		assert!(
			is_default(&default, &format!("<{kind}> '{expected}'")),
			"{data_type} {text:?}: {default:?}"
		);
	}
}

#[test]
fn a_cast_timestamp_default_is_rounded_by_the_cast_and_then_by_the_column() {
	for (data_type, default, expected) in [
		("timestamp(0)", "'2020-01-02 03:04:05.9'::timestamp", "2020-01-02T03:04:06Z"),
		("timestamp(0)", "CAST('2020-01-02 03:04:05.9' AS timestamp)", "2020-01-02T03:04:06Z"),
		("timestamp", "'2020-01-02 03:04:05.9'::timestamp(0)", "2020-01-02T03:04:06Z"),
		("timestamp(3)", "'2020-01-02 03:04:05.12345'::timestamp(1)", "2020-01-02T03:04:05.1Z"),
		("timestamp(1)", "'2020-01-02 03:04:05.12345'::timestamp(3)", "2020-01-02T03:04:05.1Z"),
		("timestamptz", "'2020-01-02 03:04:05.9'::timestamptz(0)", "2020-01-02T03:04:06Z"),
		("timestamptz(1)", "'2020-01-02 03:04:05.15'::timestamptz", "2020-01-02T03:04:05.2Z"),
		("timestamptz(0)", "'2020-01-02 03:04:05.5+02'::timestamptz", "2020-01-02T03:04:06+02:00"),
		(
			"timestamptz(0)",
			"'2020-01-02 03:04:05.5+02'::timestamptz(3)",
			"2020-01-02T03:04:06+02:00",
		),
		("timestamptz", "'2020-01-02 03:04:05.9'::timestamp(0)", "2020-01-02T03:04:06Z"),
		("timestamptz", "'2020-01-02 03:04:05'::timestamp", "2020-01-02T03:04:05Z"),
		("timestamptz", "'2020-01-02'::date", "2020-01-02T00:00:00Z"),
		("timestamp", "'2020-01-02'::date", "2020-01-02T00:00:00Z"),
		("timestamp(0)", "'2020-01-02 03:04:05.9'::date", "2020-01-02T00:00:00Z"),
		// A timestamp with time zone becomes the instant, on a UTC clock, in a column without one.
		("timestamp", "'2020-01-02 03:04:05+02'::timestamptz", "2020-01-02T01:04:05Z"),
		("timestamp", "'2020-01-02 03:04:05.5+02'::timestamptz(0)", "2020-01-02T01:04:06Z"),
		("timestamp(0)", "'2020-01-02 03:04:05.5+02'::timestamptz", "2020-01-02T01:04:06Z"),
		("timestamp(0)", "'2000-01-01 00:00:00.5+02'::timestamptz", "1999-12-31T22:00:00Z"),
		("timestamp(0)", "'2000-01-01 02:00:00.5+02'::timestamptz", "2000-01-01T00:00:01Z"),
		// A date is the day of the value that is cast to it.
		("date", "'2020-01-02 23:59:59.9'::timestamp(0)", "2020-01-03T00:00:00Z"),
		("date", "'2020-01-02 03:04:05.9'::timestamp(0)", "2020-01-02T00:00:00Z"),
		("date", "'2020-01-02 03:04:05'::timestamp", "2020-01-02T00:00:00Z"),
		("date", "'2020-01-02 03:04:05'::date", "2020-01-02T00:00:00Z"),
		("date", "'2020-01-02 23:59:59.9'::timestamptz(0)", "2020-01-03T00:00:00Z"),
		("date", "'2020-01-02 01:00:00+02'::timestamptz", "2020-01-01T00:00:00Z"),
		("date", "'2020-01-02 23:00:00-02'::timestamptz", "2020-01-03T00:00:00Z"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		let kind = temporal_kind(data_type);
		assert!(
			is_default(&lowered, &format!("<{kind}> '{expected}'")),
			"{data_type} DEFAULT {default}: {lowered:?}"
		);
	}
}

#[test]
fn a_timestamp_default_that_the_engine_cannot_hold_as_rounded_is_refused() {
	for (data_type, default) in [
		("timestamp(0)", "'9999-12-31 23:59:59.5'"),
		("timestamptz(0)", "'9999-12-31 23:59:59.5+00'"),
		("timestamp(0)", "'2020-01-02 03:04:05.1234567'"),
		("timestamp", "'0001-01-01 00:00:00+02'::timestamptz"),
	] {
		let err = pgsql_column_default(data_type, default)
			.expect_err(&format!("{data_type} DEFAULT {default} lowered"));
		assert_eq!(err.pg_sqlstate(), "0A000", "{data_type} DEFAULT {default}: {err}");
	}
}

#[test]
fn a_string_default_of_a_time_column_is_the_time_of_day_its_type_reads() {
	for (data_type, default, expected) in [
		("time", "'22:12:12'", "22:12:12"),
		("time", "('22:12:12')", "22:12:12"),
		("time", "'22:12'", "22:12:00"),
		("time", "' 22:12:12 '", "22:12:12"),
		// The engine prints the fraction in groups of three digits.
		("time", "'22:12:12.25'", "22:12:12.250"),
		("time", "'22:12:12.123456'", "22:12:12.123456"),
		("time", "'00:00:00'", "00:00:00"),
		("time", "'24:00:00'", "24:00:00"),
		("time without time zone", "'22:12:12'", "22:12:12"),
		("time", "'22:12:12'::time", "22:12:12"),
		("time", "CAST('22:12:12' AS time)", "22:12:12"),
		// A `time` ignores the zone of its text.
		("time", "'10:20:30+02'", "10:20:30"),
		("time", "'10:20:30 -08:30'", "10:20:30"),
		("time", "'10:20:30Z'", "10:20:30"),
		// A `time with time zone` is held as the UTC time of day, wrapped to the day.
		("timetz", "'10:20:30+02'", "08:20:30"),
		("timetz", "'10:20:30-0230'", "12:50:30"),
		("timetz", "'01:00:00+02'", "23:00:00"),
		("timetz", "'23:00:00-02'", "01:00:00"),
		("timetz", "'10:20:30'", "10:20:30"),
		("timetz", "'10:20:30Z'", "10:20:30"),
		("timetz", "'24:00:00+00'", "24:00:00"),
		("time with time zone", "'10:20:30+02'", "08:20:30"),
		("time with time zone", "'10:20:30'::time", "10:20:30"),
		// The precision of the column rounds half up.
		("time(0)", "'22:12:12.5'", "22:12:13"),
		("time(0)", "'22:12:12.4'", "22:12:12"),
		("time(0)", "'23:59:59.9'", "24:00:00"),
		("time(1)", "'01:02:03.25'", "01:02:03.300"),
		("time(1)", "'01:02:03.24'", "01:02:03.200"),
		("time(6)", "'01:02:03.123456'", "01:02:03.123456"),
		("time(7)", "'01:02:03.123456'", "01:02:03.123456"),
		("timetz(0)", "'10:20:30.5+02'", "08:20:31"),
		("time", "'22:12:12.5'::time(0)", "22:12:13"),
		("time(1)", "'22:12:12.55'::time(0)", "22:12:13"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		let literal =
			lowered.as_ref().map(|sql| sql.trim_start_matches("pt'").trim_end_matches('\''));
		assert_eq!(literal.ok(), Some(expected), "{data_type} DEFAULT {default}: {lowered:?}");
	}
}

#[test]
fn a_time_default_that_the_engine_would_hold_as_another_time_is_refused() {
	for (data_type, default) in [
		// PostgreSQL reads the clock of the text and keeps it; the engine has applied the zone.
		("time", "'10:20:30+02'::timetz"),
		("time", "'10:20:30+02'::time with time zone"),
		// A date or a timestamp assigned to a time of day, and the reverse.
		("time", "'2020-01-02 03:04:05'::timestamp"),
		("timestamp", "'03:04:05'::time"),
		("date", "'03:04:05'::time"),
	] {
		let err = pgsql_column_default(data_type, default)
			.expect_err(&format!("{data_type} DEFAULT {default} lowered"));
		assert_eq!(err.pg_sqlstate(), "0A000", "{data_type} DEFAULT {default}: {err}");
	}
}

#[test]
fn the_days_of_the_calendar_are_counted_from_the_start_of_the_year_2000() {
	assert_eq!(days_from_civil(2000, 1, 1), 0);
	assert_eq!(days_from_civil(1999, 12, 31), -1);
	assert_eq!(days_from_civil(1970, 1, 1), -10_957);
	assert_eq!(days_from_civil(2020, 1, 2), 7_306);
	assert_eq!(days_from_civil(2000, 2, 29), 59);
	assert_eq!(days_from_civil(2100, 3, 1), days_from_civil(2100, 2, 28) + 1);
	assert_eq!(civil_from_days(0), (2000, 1, 1));
	assert_eq!(civil_from_days(-1), (1999, 12, 31));
	assert_eq!(civil_from_days(days_from_civil(1, 1, 1)), (1, 1, 1));
	assert_eq!(civil_from_days(days_from_civil(9999, 12, 31)), (9999, 12, 31));
	for days in (days_from_civil(1, 1, 1)..=days_from_civil(9999, 12, 31)).step_by(7) {
		let (year, month, day) = civil_from_days(days);
		assert_eq!(days_from_civil(year, month, day), days, "{year}-{month}-{day}");
	}
}

#[test]
fn a_moment_is_rounded_by_its_instant_and_keeps_its_offset() {
	let moment = |wall: i64, offset: i64| Moment {
		wall,
		offset,
	};
	// 00:00:00.5 on 2000-01-01 and 1999-12-31 23:59:59.5, at UTC.
	assert_eq!(moment(500_000, 0).rounded(0), moment(1_000_000, 0));
	assert_eq!(moment(-500_000, 0).rounded(0), moment(-1_000_000, 0));
	assert_eq!(moment(-500_001, 0).rounded(0), moment(-1_000_000, 0));
	assert_eq!(moment(-499_999, 0).rounded(0), moment(0, 0));
	assert_eq!(moment(123_456, 0).rounded(6), moment(123_456, 0));
	assert_eq!(moment(123_455, 0).rounded(5), moment(123_460, 0));
	// An offset of two hours east puts the instant two hours before the wall clock.
	let two_hours = 7_200 * 1_000_000;
	assert_eq!(moment(500_000, 7_200).rounded(0), moment(0, 7_200));
	assert_eq!(moment(two_hours + 500_000, 7_200).rounded(0), moment(two_hours + 1_000_000, 7_200));
	assert_eq!(moment(two_hours - 500_000, 7_200).instant(), -500_000);
}

#[test]
fn a_string_default_cast_to_another_number_type_is_converted_to_the_type_of_its_column() {
	for (data_type, default, expected) in [
		// A numeric is rounded half away from zero, after the typmod of its cast.
		("integer", "'1.6'::numeric(2,0)", "2i32"),
		("integer", "CAST('1.6' AS numeric(2,0))", "2i32"),
		("integer", "('1.6'::numeric(2,0))", "2i32"),
		("integer", "'1.5'::numeric", "2i32"),
		("integer", "'2.5'::numeric", "3i32"),
		("integer", "'-1.5'::numeric", "-2i32"),
		("integer", "'-2.5'::numeric", "-3i32"),
		("integer", "'1.4999'::numeric", "1i32"),
		("integer", "'12.345'::numeric(3,1)", "12i32"),
		("integer", "'1e2'::numeric", "100i32"),
		("integer", "'2147483647.4'::numeric", "2147483647i32"),
		("integer", "'-2147483648.4'::numeric", "-2147483648i32"),
		("integer", "'1.00000000000000000000000000001'::numeric", "1i32"),
		("integer", "'0e999999'::numeric", "0i32"),
		("smallint", "'32767.4'::numeric", "32767i16"),
		("smallint", "'-32768.4'::numeric", "-32768i16"),
		("smallint", "'1.5'::numeric(2,1)", "2i16"),
		("bigint", "'9223372036854775807.4'::numeric", "9223372036854775807"),
		("bigint", "'-9223372036854775808.4'::numeric", "-9223372036854775808"),
		("bigint", "'1e18'::numeric", "1000000000000000000"),
		// A float is rounded half to even.
		("integer", "'1.5'::float8", "2i32"),
		("integer", "'2.5'::float8", "2i32"),
		("integer", "'0.5'::float8", "0i32"),
		("integer", "'-0.5'::float8", "0i32"),
		("integer", "'-1.5'::float8", "-2i32"),
		("integer", "'-2.5'::float8", "-2i32"),
		("integer", "'1.4999999'::float8", "1i32"),
		("integer", "'1.5000001'::float8", "2i32"),
		("integer", "'1.5'::real", "2i32"),
		("integer", "'2.5'::real", "2i32"),
		("integer", "'16777217'::real", "16777216i32"),
		("integer", "'0.1'::real", "0i32"),
		("integer", "'2147483647.4'::float8", "2147483647i32"),
		("integer", "'-2147483648.5'::float8", "-2147483648i32"),
		("smallint", "'1.5'::float8", "2i16"),
		("smallint", "'32766.5'::float8", "32766i16"),
		("smallint", "'32767.4'::float8", "32767i16"),
		("smallint", "'-32768.5'::float8", "-32768i16"),
		("bigint", "'1.5'::real", "2"),
		("bigint", "'2.5'::float8", "2"),
		("bigint", "'9.2e18'::float8", "9200000000000000000"),
		("bigint", "'-9223372036854775808'::float8", "-9223372036854775808"),
		// An integer of another width.
		("smallint", "'5'::int", "5i16"),
		("smallint", "'32767'::int", "32767i16"),
		("smallint", "'-32768'::bigint", "-32768i16"),
		("integer", "'5'::bigint", "5i32"),
		("integer", "'7'::smallint", "7i32"),
		("bigint", "'7'::int", "7"),
		("bigint", "'0x1F'::smallint", "31"),
		("integer", "' 0x1F '::bigint", "31i32"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		assert!(is_default(&lowered, expected), "{data_type} DEFAULT {default}: {lowered:?}");
	}
}

#[test]
fn a_string_default_cast_to_another_number_type_is_converted_to_the_float_that_holds_it() {
	for (data_type, default, expected) in [
		("real", "'1.5'::numeric", "<f32> '1.5e0'"),
		("real", "'0.1'::numeric", "<f32> '1e-1'"),
		("real", "'16777217'::numeric", "<f32> '1.6777216e7'"),
		("real", "'1.999'::numeric(5,2)", "<f32> '2e0'"),
		("real", "'1e-40'::numeric", "<f32> '1e-40'"),
		("real", "'3.4028235e38'::numeric", "<f32> '3.4028235e38'"),
		("real", "'-0'::numeric", "<f32> '0e0'"),
		("double precision", "'0.1'::numeric", "<float> '1e-1'"),
		("double precision", "'123456789.123456789'::numeric", "<float> '1.2345678912345679e8'"),
		("double precision", "'1e300'::numeric", "<float> '1e300'"),
		("double precision", "'1.00000000000000000000000000001'::numeric", "<float> '1e0'"),
		("real", "'5'::int", "<f32> '5e0'"),
		("real", "'16777217'::int", "<f32> '1.6777216e7'"),
		("real", "'16777217'::bigint", "<f32> '1.6777216e7'"),
		("real", "'-7'::smallint", "<f32> '-7e0'"),
		("real", "'9223372036854775807'::bigint", "<f32> '9.223372e18'"),
		("double precision", "'5'::int", "<float> '5e0'"),
		("double precision", "'9007199254740993'::bigint", "<float> '9.007199254740992e15'"),
		("double precision", "'9223372036854775807'::bigint", "<float> '9.223372036854776e18'"),
		// A real is widened to the double precision that holds it exactly.
		("double precision", "'0.1'::real", "<float> '1.0000000149011612e-1'"),
		("double precision", "'1.5'::real", "<float> '1.5e0'"),
		("double precision", "'16777217'::real", "<float> '1.6777216e7'"),
		("double precision", "'3.4028235e38'::real", "<float> '3.4028234663852886e38'"),
		("double precision", "'NaN'::real", "<float> 'NaN'"),
		("double precision", "'-Infinity'::real", "<float> '-Infinity'"),
		("real", "'0.1'::double precision", "<f32> '1e-1'"),
		("real", "'1e-45'::double precision", "<f32> '1e-45'"),
		("real", "'3.4028235e38'::double precision", "<f32> '3.4028235e38'"),
		("real", "'NaN'::double precision", "<f32> 'NaN'"),
		("real", "'-Infinity'::double precision", "<f32> '-Infinity'"),
		("real", "'-0'::double precision", "<f32> '-0e0'"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		assert!(is_default(&lowered, expected), "{data_type} DEFAULT {default}: {lowered:?}");
	}
}

#[test]
fn a_string_default_cast_to_another_number_type_that_does_not_fit_its_column_is_refused() {
	for (data_type, default, sqlstate) in [
		("integer", "'2147483647.5'::numeric", "22000"),
		("integer", "'-2147483648.5'::numeric", "22000"),
		("integer", "'2147483647.5'::float8", "22000"),
		("integer", "'2147483648'::float8", "22000"),
		("integer", "'NaN'::float8", "22000"),
		("integer", "'Infinity'::float8", "22000"),
		("integer", "'-Infinity'::real", "22000"),
		("integer", "'2147483648'::bigint", "22000"),
		("integer", "'-2147483649'::bigint", "22000"),
		("integer", "'1e999999'::numeric", "22000"),
		("smallint", "'32767.5'::numeric", "22000"),
		("smallint", "'-32768.5'::numeric", "22000"),
		("smallint", "'32767.5'::float8", "22000"),
		("smallint", "'-32769'::real", "22000"),
		("smallint", "'32768'::int", "22000"),
		("smallint", "'-32769'::bigint", "22000"),
		("bigint", "'9223372036854775807.5'::numeric", "22000"),
		("bigint", "'-9223372036854775808.5'::numeric", "22000"),
		("bigint", "'1e19'::numeric", "22000"),
		("bigint", "'9223372036854775807'::float8", "22000"),
		("bigint", "'9.3e18'::float8", "22000"),
		("real", "'1e39'::numeric", "22000"),
		("real", "'1e-50'::numeric", "22000"),
		("real", "'3.4028236e38'::numeric", "22000"),
		("real", "'1e39'::double precision", "22000"),
		("real", "'1e-50'::double precision", "22000"),
		("real", "'3.5e38'::double precision", "22000"),
		("double precision", "'1e309'::numeric", "22000"),
		("double precision", "'1e-400'::numeric", "22000"),
		("double precision", "'12345.678'::numeric(7,3)", "22000"),
		("integer", "'NaN'::numeric", "0A000"),
		("integer", "'Infinity'::numeric", "0A000"),
		("real", "'NaN'::numeric", "0A000"),
		("double precision", "'NaN'::numeric", "0A000"),
		("integer", "'abc'::numeric", "22P02"),
		("integer", "'x'::float8", "22P02"),
		("bigint", "'1.5'::smallint", "22P02"),
		("real", "'1e'::numeric", "22P02"),
	] {
		let err = pgsql_column_default(data_type, default)
			.expect_err(&format!("{data_type} DEFAULT {default} lowered"));
		assert_eq!(err.pg_sqlstate(), sqlstate, "{data_type} DEFAULT {default}: {err}");
	}
}

#[test]
fn a_string_default_cast_to_a_type_that_is_no_number_is_lowered_as_a_cast_in_a_number_column() {
	for (data_type, default, expected) in [
		("integer", "'5'::text", "<string> '5'"),
		("numeric", "'7'::text", "<string> '7'"),
		("numeric(5,2)", "'5'::text", "<string> '5'"),
		("real", "'5'::varchar", "<string> '5'"),
		("integer", "'t'::boolean", "<bool> 't'"),
		("boolean", "'1'::int", "<i32> '1'"),
		("text", "'5'::int", "<i32> '5'"),
	] {
		let lowered = pgsql_column_default(data_type, default);
		assert!(is_default(&lowered, expected), "{data_type} DEFAULT {default}: {lowered:?}");
	}
}

#[test]
fn a_float_is_rounded_to_an_integer_half_to_even_and_a_decimal_half_away_from_zero() {
	let float = |value: f64| Number::Float {
		value,
		single: false,
	};
	let decimal = |text: &str| {
		let (negative, digits, exponent) = super::read_numeric_digits(text, &[]).expect("decimal");
		Number::Decimal {
			negative,
			digits,
			exponent,
		}
	};
	for (value, expected) in [(0.5, 0), (1.5, 2), (2.5, 2), (-0.5, 0), (-1.5, -2), (-2.5, -2)] {
		assert_eq!(assign_integer(&float(value), 32), Ok(expected), "{value}");
	}
	for (text, expected) in
		[("0.5", 1), ("1.5", 2), ("2.5", 3), ("-0.5", -1), ("-2.5", -3), ("0e999999", 0)]
	{
		assert_eq!(assign_integer(&decimal(text), 32), Ok(expected), "{text}");
	}
	assert_eq!(assign_integer(&float(2147483647.4), 32), Ok(2147483647));
	assert_eq!(assign_integer(&float(2147483647.5), 32), Err(Rejection::Range));
	assert_eq!(assign_integer(&float(f64::NAN), 64), Err(Rejection::Range));
	assert_eq!(assign_integer(&float(2f64.powi(63)), 64), Err(Rejection::Range));
	assert_eq!(assign_integer(&float(-(2f64.powi(63))), 64), Ok(i64::MIN));
	assert_eq!(assign_integer(&decimal("9223372036854775807.4"), 64), Ok(i64::MAX));
	assert_eq!(assign_integer(&decimal("9223372036854775807.5"), 64), Err(Rejection::Range));
	assert_eq!(assign_integer(&decimal("-9223372036854775808.5"), 64), Err(Rejection::Range));
	assert_eq!(assign_integer(&Number::Integer(32768), 16), Err(Rejection::Range));
	assert_eq!(assign_integer(&Number::Integer(-32768), 16), Ok(-32768));
}

#[test]
fn a_number_is_assigned_to_a_float_as_the_nearest_value_unless_it_overflows_or_underflows() {
	let single = |value: f64| Number::Float {
		value,
		single: false,
	};
	assert_eq!(assign_float(&single(0.1), true).as_deref(), Ok("1e-1"));
	assert_eq!(assign_float(&single(0.1), false).as_deref(), Ok("1e-1"));
	assert_eq!(assign_float(&single(3.5e38), true), Err(Rejection::Range));
	assert_eq!(assign_float(&single(1e-50), true), Err(Rejection::Range));
	assert_eq!(assign_float(&single(0.0), true).as_deref(), Ok("0e0"));
	assert_eq!(assign_float(&single(f64::NAN), true).as_deref(), Ok("NaN"));
	assert_eq!(assign_float(&single(f64::INFINITY), true).as_deref(), Ok("Infinity"));
	assert_eq!(assign_float(&Number::Integer(16777217), true).as_deref(), Ok("1.6777216e7"));
	assert_eq!(
		assign_float(&Number::Integer(i64::MIN), false).as_deref(),
		Ok("-9.223372036854776e18")
	);
}

#[test]
fn the_text_of_an_interval_default_is_read_as_the_engine_reads_an_interval() {
	for (text, expected) in [
		("1 mon", "P1M"),
		("10 days", "P10D"),
		("00:00:01", "PT1S"),
		("1 year 2 mons 3 days 04:05:06", "P1Y2M3DT4H5M6S"),
		("P1Y2M3DT4H5M6S", "P1Y2M3DT4H5M6S"),
	] {
		for default in [format!("'{text}'"), format!("('{text}')"), format!("'{text}'::interval")] {
			let lowered = pgsql_column_default("interval", &default);
			assert_eq!(
				lowered.as_deref().ok(),
				Some(format!("ivl'{expected}'").as_str()),
				"interval DEFAULT {default}: {lowered:?}"
			);
		}
	}
}

#[test]
fn the_text_of_an_interval_default_that_is_no_interval_is_refused_when_the_table_is_created() {
	for default in ["'abc'", "'1 fortnight'", "''"] {
		let [create, alter] = pgsql_column_declarations("interval", default);
		for sql in [create, alter] {
			let stmt = surrealdb_pgsql::parse_statement(&sql).expect("parse");
			let err = lower_pgsql_ddl_definitions(&stmt).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), "22P02", "{sql}: {err}");
		}
	}
}

#[test]
fn the_text_of_an_array_default_is_read_element_by_element() {
	for (data_type, text, expected) in [
		("integer[]", "{1,2,3}", "[1i32, 2i32, 3i32]"),
		("integer[]", "{ 1 , 2 }", "[1i32, 2i32]"),
		("integer[]", "{}", "[]"),
		("bigint[]", "{9223372036854775807}", "[9223372036854775807]"),
		("boolean[]", "{t,false}", "[true, false]"),
		("text[]", "{a,b}", "['a', 'b']"),
		("text[]", "{\"a b\",\"c,d\"}", "['a b', 'c,d']"),
		("text[]", "{\"NULL\"}", "['NULL']"),
		("varchar(3)[]", "{x,y}", "['x', 'y']"),
		("mood[]", "{happy,sad}", "['happy', 'sad']"),
	] {
		for default in [format!("'{text}'"), format!("('{text}')")] {
			let lowered = pgsql_column_default(data_type, &default);
			assert_eq!(
				lowered.as_deref().ok(),
				Some(expected),
				"{data_type} DEFAULT {default}: {lowered:?}"
			);
		}
	}
}

#[test]
fn an_array_default_of_a_cast_literal_is_read_as_the_cast_type_reads_it() {
	let lowered = pgsql_column_default("integer[]", "'{1,2}'::int4[]");
	assert_eq!(lowered.as_deref().ok(), Some("[1i32, 2i32]"), "{lowered:?}");
}

#[test]
fn an_array_default_that_is_no_array_is_refused_when_the_table_is_created() {
	for (data_type, text, state) in [
		("integer[]", "abc", "22P02"),
		("integer[]", "{1,2", "22P02"),
		("integer[]", "{1,,2}", "22P02"),
		("integer[]", "{x}", "22P02"),
		("integer[]", "{1,NULL,3}", "0A000"),
		("text[]", "{null}", "0A000"),
		("integer[]", "{1,{2}}", "0A000"),
		("integer[]", "[1:2]={1,2}", "0A000"),
		("integer[][]", "{1}", "0A000"),
		("json[]", "{\"{bad\"}", "22P02"),
		("point[]", "{\"(1,2)\"}", "0A000"),
	] {
		let [create, alter] = pgsql_column_declarations(data_type, &format!("'{text}'"));
		for sql in [create, alter] {
			let stmt = surrealdb_pgsql::parse_statement(&sql).expect("parse");
			let err = lower_pgsql_ddl_definitions(&stmt).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), state, "{sql}: {err}");
		}
	}
	let json_arr = pgsql_column_default("json[]", "'{\"{\\\"a\\\":1}\",\"{}\"}'");
	assert!(
		json_arr.as_deref().is_ok_and(|s| s.contains("a: 1") && s.contains("{  }")),
		"json[] default: {json_arr:?}"
	);
}
