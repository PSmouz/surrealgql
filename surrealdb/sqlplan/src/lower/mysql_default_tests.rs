use surrealdb_types::ToSql;

use super::ddl::lower_mysql_ddl_definitions;

/// The `DEFAULT` of the field that the last definition `sql` (a MySQL statement) makes, as
/// SurrealQL, or the planner error that refuses it.
fn mysql_field_default(sql: &str) -> Result<String, crate::error::PlanError> {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	let definitions: Vec<String> =
		lower_mysql_ddl_definitions(&stmt)?.iter().map(|expr| expr.to_sql()).collect();
	let field = definitions
		.iter()
		.rfind(|def| def.starts_with("DEFINE FIELD "))
		.expect("a field definition");
	let (_, rest) = field.split_once(" DEFAULT ").unwrap_or_else(|| panic!("{sql}: {field}"));
	Ok(rest.split_once(" PERMISSIONS").unwrap_or_else(|| panic!("{sql}: {field}")).0.to_owned())
}

/// The statements that declare the column `c` of `data_type` with the default `default`, in every
/// form MySQL has for it.
fn column_declarations(data_type: &str, default: &str) -> [String; 4] {
	let column = format!("c {data_type} DEFAULT {default}");
	[
		format!("CREATE TABLE t ({column})"),
		format!("ALTER TABLE t ADD COLUMN {column}"),
		format!("ALTER TABLE t MODIFY COLUMN {column}"),
		format!("ALTER TABLE t CHANGE COLUMN c {column}"),
	]
}

#[test]
fn a_string_default_of_a_mysql_boolean_column_is_read_as_a_number() {
	for data_type in ["BOOLEAN", "BOOL", "boolean"] {
		for (text, value) in [
			("1", "true"),
			("0", "false"),
			(" 1 ", "true"),
			("\t0\n", "false"),
			("+1", "true"),
			("-1", "true"),
			("2", "true"),
			("127", "true"),
			("00", "false"),
			("-0", "false"),
			("0001", "true"),
			// The range of the signed TINYINT that holds the column, however many zeros lead it.
			("-128", "true"),
			("+127", "true"),
			("-0128", "true"),
			("000000000000000000000000127", "true"),
			("000000000000000000000000000", "false"),
		] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				assert_eq!(mysql_field_default(&sql).as_deref(), Ok(value), "{sql}");
			}
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_boolean_column_that_is_not_an_integer_is_refused() {
	for text in [
		"abc", "true", "false", "TRUE", "yes", "", " ", "+", "-", "1 2", "1.5", "1.0", "1e0",
		"0x1", "--1", "+-1", "\u{663}",
	] {
		for sql in column_declarations("BOOLEAN", &format!("'{text}'")) {
			let err = mysql_field_default(&sql).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
			let message = err.to_string();
			assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
			assert!(message.contains(&format!("'{text}' is not an integer")), "{sql}: {message}");
		}
	}
}

#[test]
fn a_boolean_keyword_and_the_defaults_of_other_columns_are_read_as_they_were() {
	for sql in column_declarations("BOOLEAN", "TRUE") {
		assert_eq!(mysql_field_default(&sql).as_deref(), Ok("true"), "{sql}");
	}
	for sql in column_declarations("VARCHAR(10)", "'1'") {
		assert_eq!(mysql_field_default(&sql).as_deref(), Ok("'1'"), "{sql}");
	}
	for sql in column_declarations("TINYINT(1)", "'1'") {
		let default = mysql_field_default(&sql).expect(&sql);
		assert!(default.contains("<i8> '1'"), "{sql}: {default}");
	}
}

#[test]
fn a_string_default_of_a_mysql_boolean_column_beyond_a_tinyint_is_refused() {
	// Not compared with a MySQL server: the range is that of the signed `TINYINT(1)` that the
	// MySQL 8.4 manual says `BOOLEAN` is, and strict mode refuses an out-of-range default when the
	// table is created.
	for text in [
		"128",
		"+128",
		"-129",
		"0128",
		"200",
		"255",
		"1000",
		"-1000",
		"99999999999999999999999999",
		"-99999999999999999999999999",
		" 128 ",
	] {
		for sql in column_declarations("BOOLEAN", &format!("'{text}'")) {
			let err = mysql_field_default(&sql).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
			let message = err.to_string();
			assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
			assert!(
				message.contains(&format!(
					"'{text}' is out of range for BOOLEAN, a TINYINT(1) of -128 to 127"
				)),
				"{sql}: {message}"
			);
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_decimal_column_is_converted_to_its_precision_and_scale() {
	// Not compared with a MySQL server: the manual says a number assigned to a `DECIMAL` column is
	// converted to its scale, rounding half away from zero, and that `DECIMAL` is `DECIMAL(10,0)`
	// and `DECIMAL(M)` is `DECIMAL(M,0)`.
	for (data_type, text, value) in [
		("DECIMAL(5,2)", "1.999", "2"),
		("DECIMAL(5,2)", "1.994", "1.99"),
		("DECIMAL(5,2)", "1.995", "2"),
		("DECIMAL(5,2)", "-1.995", "-2"),
		("DECIMAL(5,2)", "-1.005", "-1.01"),
		("DECIMAL(5,2)", "0.001", "0"),
		("DECIMAL(5,2)", "-0.001", "0"),
		("DECIMAL(5,2)", "999.99", "999.99"),
		("DECIMAL(5,2)", "999.994", "999.99"),
		("DECIMAL(5,2)", "-999.99", "-999.99"),
		("DECIMAL(5,2)", "+1.5", "1.5"),
		("DECIMAL(5,2)", " 1.5 ", "1.5"),
		("DECIMAL(5,2)", "\t1.5\n", "1.5"),
		("DECIMAL(5,2)", ".5", "0.5"),
		("DECIMAL(5,2)", "5.", "5"),
		("DECIMAL(5,2)", "007", "7"),
		("DECIMAL(5,2)", "0", "0"),
		("DECIMAL(5, 2)", "1.999", "2"),
		("decimal(5,2)", "1.999", "2"),
		("DECIMAL", "1.5", "2"),
		("DECIMAL", "1.4", "1"),
		("DECIMAL", "0.5", "1"),
		("DECIMAL", "-1.5", "-2"),
		("DECIMAL", "9999999999", "9999999999"),
		("DECIMAL", "9999999999.4", "9999999999"),
		("DECIMAL(5)", "1.5", "2"),
		("DECIMAL(5)", "99999", "99999"),
		("DECIMAL(5,5)", "0.5", "0.5"),
		("DEC(4,1)", "2.25", "2.3"),
		("NUMERIC(4,1)", "2.25", "2.3"),
		("FIXED(4, 1)", "-2.25", "-2.3"),
		("FIXED", "2.5", "3"),
		("DECIMAL(5,2) UNSIGNED", "1.999", "2"),
		("DECIMAL(5,2) UNSIGNED", "+1.5", "1.5"),
		("DECIMAL(65,30)", "1.5", "1.500000000000000000000000000000"),
		("DECIMAL(65,0)", "12345678901234567890123456789", "12345678901234567890123456789"),
		("DECIMAL(30,30)", "0.5", "0.500000000000000000000000000000"),
	] {
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			let default = mysql_field_default(&sql).expect(&sql);
			// A precision above 28 digits is held as a bigdecimal.
			let kind = if data_type.contains("(65") || data_type.contains("(30") {
				"bigdecimal"
			} else {
				"decimal"
			};
			assert_eq!(
				default,
				format!(
					"(IF '{value}' = NULL OR '{value}' = NONE THEN NULL ELSE <{kind}> '{value}' END)"
				),
				"{sql}"
			);
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_decimal_column_that_does_not_fit_it_is_refused() {
	// Not compared with a MySQL server: strict mode refuses a default that does not fit the
	// column, and the manual leaves the rest (an exponent, a number the engine cannot hold) open.
	for (data_type, text, why) in [
		("DECIMAL(5,2)", "1000", "is out of range for DECIMAL(5,2)"),
		("DECIMAL(5,2)", "1000.5", "is out of range for DECIMAL(5,2)"),
		("DECIMAL(5,2)", "999.995", "is out of range for DECIMAL(5,2)"),
		("DECIMAL(5,2)", "-999.995", "is out of range for DECIMAL(5,2)"),
		("DECIMAL(5,2)", "12345.6", "is out of range for DECIMAL(5,2)"),
		("DECIMAL", "10000000000", "is out of range for DECIMAL(10,0)"),
		("DECIMAL", "9999999999.5", "is out of range for DECIMAL(10,0)"),
		("DECIMAL(5)", "100000", "is out of range for DECIMAL(5,0)"),
		("DECIMAL(5,5)", "1", "is out of range for DECIMAL(5,5)"),
		("DECIMAL(5,5)", "0.999999", "is out of range for DECIMAL(5,5)"),
		("NUMERIC(4,1)", "1000", "is out of range for DECIMAL(4,1)"),
		("FIXED(4,1)", "1000", "is out of range for DECIMAL(4,1)"),
		("DEC(4,1)", "1000", "is out of range for DECIMAL(4,1)"),
		("DECIMAL(5,2) UNSIGNED", "1000", "is out of range for DECIMAL(5,2)"),
		("DECIMAL(5,2) UNSIGNED", "-1.5", "is negative, which an UNSIGNED column does not take"),
		("DECIMAL UNSIGNED", "-1", "is negative, which an UNSIGNED column does not take"),
		("DECIMAL(5,2) UNSIGNED", "-0", "is negative, which an UNSIGNED column does not take"),
		("DECIMAL(5,2) UNSIGNED", "-0.001", "is negative, which an UNSIGNED column does not take"),
		(
			"DECIMAL(5,2)",
			"abc",
			"is not a number written as digits with an optional sign and point",
		),
		("DECIMAL(5,2)", "", "is not a number written as digits with an optional sign and point"),
		("DECIMAL(5,2)", " ", "is not a number written as digits with an optional sign and point"),
		("DECIMAL(5,2)", "+", "is not a number written as digits with an optional sign and point"),
		("DECIMAL(5,2)", ".", "is not a number written as digits with an optional sign and point"),
		(
			"DECIMAL(5,2)",
			"1e1",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"1E1",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"0x1",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"1 2",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"1.2.3",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"--1",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"1,5",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"1_0",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"NaN",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(5,2)",
			"\u{663}",
			"is not a number written as digits with an optional sign and point",
		),
		(
			"DECIMAL(40,2)",
			"123456789012345678901234567890123456789.5",
			"is out of range for DECIMAL(40,2)",
		),
		(
			"DECIMAL(65,0)",
			"123456789012345678901234567890123456789012345678901234567890123456",
			"is out of range for DECIMAL(65,0)",
		),
		(
			"DECIMAL(65,30)",
			"123456789012345678901234567890123456.5",
			"is out of range for DECIMAL(65,30)",
		),
	] {
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			let err = mysql_field_default(&sql).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
			let message = err.to_string();
			assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
			assert!(message.contains(&format!("'{text}' {why}")), "{sql}: {message}");
		}
	}
}

#[test]
fn a_string_default_of_a_wide_mysql_decimal_column_is_a_bigdecimal_of_the_digits_it_has() {
	// Not compared with a MySQL server: a `DECIMAL(M,D)` of up to 65 digits holds the number
	// converted to its scale, rounded half away from zero, with at most M - D digits before the
	// point, and a column of more than 28 digits is a `bigdecimal`.
	for (data_type, text, value) in [
		("DECIMAL(65,0)", "12345678901234567890123456789012", "12345678901234567890123456789012"),
		("DECIMAL(65,30)", "0.123456789012345678901234567890", "0.123456789012345678901234567890"),
		("DECIMAL(65,30)", "1", "1.000000000000000000000000000000"),
		(
			"DECIMAL(65,30)",
			"12345678901234567890123456789012345.123456789012345678901234567890",
			"12345678901234567890123456789012345.123456789012345678901234567890",
		),
		(
			"DECIMAL(40,2)",
			"12345678901234567890123456789012345.5",
			"12345678901234567890123456789012345.50",
		),
		(
			"DECIMAL(40,2)",
			"12345678901234567890123456789012345.555",
			"12345678901234567890123456789012345.56",
		),
		(
			"DECIMAL(40,2)",
			"-12345678901234567890123456789012345.555",
			"-12345678901234567890123456789012345.56",
		),
		(
			"DECIMAL(40,2)",
			"123456789012345678901234567890123456.994",
			"123456789012345678901234567890123456.99",
		),
		("DECIMAL(40,2) UNSIGNED", "1.5", "1.50"),
		("DECIMAL(30,10)", "12345678901234567890.1234567891", "12345678901234567890.1234567891"),
		("DECIMAL(30,10)", "12345678901234567890.12345678915", "12345678901234567890.1234567892"),
		("DECIMAL(29,0)", "12345678901234567890123456789", "12345678901234567890123456789"),
		("NUMERIC(50,10)", "1.00000000000000000000000000001", "1.0000000000"),
		("DEC(30,2)", "12345678901234567890123456.78", "12345678901234567890123456.78"),
	] {
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			assert_eq!(
				mysql_field_default(&sql).as_deref(),
				Ok(cast_default("bigdecimal", value).as_str()),
				"{sql}"
			);
		}
	}
	// A column of up to 28 digits is still a `decimal`, which holds what it holds.
	for sql in column_declarations("DECIMAL(28,2)", "'12345678901234567890123456.785'") {
		assert_eq!(
			mysql_field_default(&sql).as_deref(),
			Ok(cast_default("decimal", "12345678901234567890123456.79").as_str()),
			"{sql}"
		);
	}
}

#[test]
fn a_string_default_of_a_mysql_bit_or_serial_column_is_refused_as_not_covered() {
	// Not compared with a MySQL server: the manual gives a `BIT(M)` for M of 1 to 64 and the
	// bit-value literal that is assigned to it, and says `SERIAL` is an alias for `BIGINT UNSIGNED
	// NOT NULL AUTO_INCREMENT UNIQUE`; it does not say how a string is assigned to a `BIT` column,
	// nor what the default of an `AUTO_INCREMENT` column is.
	for data_type in ["BIT", "BIT(1)", "BIT(8)", "BIT(64)", "bit(8)"] {
		for text in ["0", "1", "a", "ab", "255", "", " 1 ", "b1"] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				let err = mysql_field_default(&sql).expect_err(&sql);
				assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
				let message = err.to_string();
				assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
				assert!(
					message.contains(&format!(
						"'{text}' is not covered: the manual does not say how a string is assigned to a BIT column"
					)),
					"{sql}: {message}"
				);
			}
		}
	}
	for text in ["7", "abc"] {
		let [create, ..] = column_declarations("SERIAL", &format!("'{text}'"));
		let err = mysql_field_default(&create).expect_err(&create);
		assert_eq!(err.pg_sqlstate(), "42000", "{create}");
		assert!(err.to_string().contains("SERIAL is an alias for BIGINT UNSIGNED"), "{create}");
	}
}

#[test]
fn a_number_as_the_default_of_a_mysql_bit_column_is_read_as_it_was() {
	for data_type in ["BIT", "BIT(8)", "BIT(64)"] {
		for default in ["5", "0", "1", "NULL"] {
			for sql in column_declarations(data_type, default) {
				assert!(mysql_field_default(&sql).is_ok(), "{sql}");
			}
		}
	}
}

#[test]
fn a_mysql_decimal_column_whose_precision_or_scale_mysql_does_not_accept_is_refused_with_its_default()
 {
	// Not compared with a MySQL server: the manual gives a precision of 1 to 65 and a scale of 0 to
	// 30 that is no larger than the precision.
	for data_type in ["DECIMAL(66,2)", "DECIMAL(5,6)", "DECIMAL(0)", "DECIMAL(5,31)"] {
		for sql in column_declarations(data_type, "'1'") {
			assert!(mysql_field_default(&sql).is_err(), "{sql}");
		}
	}
}

#[test]
fn the_defaults_of_other_mysql_numeric_columns_are_cast_as_they_were() {
	for (data_type, default, cast) in [
		("DOUBLE", "'1.999'", "<float> '1.999'"),
		("FLOAT", "'1.999'", "<f32> '1.999'"),
		("INT", "'7'", "<i32> '7'"),
		("BIGINT", "'7'", "<int> '7'"),
	] {
		for sql in column_declarations(data_type, default) {
			let default = mysql_field_default(&sql).expect(&sql);
			assert!(default.contains(cast), "{sql}: {default}");
		}
	}
}

/// The default that casts `text` to `kind`, as the planner prints it.
fn cast_default(kind: &str, text: &str) -> String {
	format!("(IF '{text}' = NULL OR '{text}' = NONE THEN NULL ELSE <{kind}> '{text}' END)")
}

/// The MySQL integer types, the kind that holds each and its smallest and largest value.
const INTEGER_TYPES: [(&str, &str, &str, &str); 20] = [
	("TINYINT", "i8", "-128", "127"),
	("TINYINT(4)", "i8", "-128", "127"),
	("INT1", "i8", "-128", "127"),
	("TINYINT UNSIGNED", "u8", "0", "255"),
	("SMALLINT", "i16", "-32768", "32767"),
	("INT2", "i16", "-32768", "32767"),
	("SMALLINT UNSIGNED", "u16", "0", "65535"),
	("MEDIUMINT", "i32", "-8388608", "8388607"),
	("MIDDLEINT", "i32", "-8388608", "8388607"),
	("INT3", "i32", "-8388608", "8388607"),
	("MEDIUMINT UNSIGNED", "u32", "0", "16777215"),
	("INT", "i32", "-2147483648", "2147483647"),
	("INT(11)", "i32", "-2147483648", "2147483647"),
	("INTEGER", "i32", "-2147483648", "2147483647"),
	("INT4", "i32", "-2147483648", "2147483647"),
	("INT UNSIGNED", "u32", "0", "4294967295"),
	("BIGINT", "int", "-9223372036854775808", "9223372036854775807"),
	("INT8", "int", "-9223372036854775808", "9223372036854775807"),
	("BIGINT UNSIGNED", "u64", "0", "18446744073709551615"),
	("integer unsigned", "u32", "0", "4294967295"),
];

#[test]
fn a_string_default_of_a_mysql_integer_column_is_read_with_its_whitespace_and_sign() {
	// Not compared with a MySQL server: the text is read as a number from a string, whose
	// whitespace around it is ignored, with an optional sign and digits.
	for (data_type, kind, smallest, _) in INTEGER_TYPES {
		let signed = smallest != "0";
		for (text, value) in [
			("7", "7"),
			(" 7 ", "7"),
			("7 ", "7"),
			(" 7", "7"),
			("\t7\n", "7"),
			("\u{b}\u{c}\r7", "7"),
			("+7", "7"),
			(" +7 ", "7"),
			("007", "7"),
			("0", "0"),
			("+0", "0"),
			("000000000000000000000000007", "7"),
		] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				assert_eq!(mysql_field_default(&sql), Ok(cast_default(kind, value)), "{sql}");
			}
		}
		if signed {
			for (text, value) in [("-7", "-7"), (" -7 ", "-7"), ("-0", "0"), ("-007", "-7")] {
				for sql in column_declarations(data_type, &format!("'{text}'")) {
					assert_eq!(mysql_field_default(&sql), Ok(cast_default(kind, value)), "{sql}");
				}
			}
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_integer_column_holds_the_range_of_its_type() {
	// Not compared with a MySQL server: strict mode refuses an out-of-range default.
	for (data_type, kind, smallest, largest) in INTEGER_TYPES {
		for value in [smallest, largest] {
			for sql in column_declarations(data_type, &format!("' {value} '")) {
				assert_eq!(mysql_field_default(&sql), Ok(cast_default(kind, value)), "{sql}");
			}
		}
	}
	for (data_type, text) in [
		("TINYINT", "128"),
		("TINYINT", "-129"),
		("TINYINT", "200"),
		("TINYINT UNSIGNED", "256"),
		("SMALLINT", "32768"),
		("SMALLINT", "-32769"),
		("SMALLINT UNSIGNED", "65536"),
		("MEDIUMINT", "8388608"),
		("MEDIUMINT", "-8388609"),
		("MEDIUMINT UNSIGNED", "16777216"),
		("INT", "2147483648"),
		("INT", "-2147483649"),
		("INT UNSIGNED", "4294967296"),
		("BIGINT", "9223372036854775808"),
		("BIGINT", "-9223372036854775809"),
		("BIGINT", "99999999999999999999999999"),
		("BIGINT UNSIGNED", "18446744073709551616"),
		("TINYINT", " +128 "),
	] {
		let label = data_type.split('(').next().unwrap();
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			let err = mysql_field_default(&sql).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
			let message = err.to_string();
			assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
			assert!(
				message.contains(&format!("'{text}' is out of range for {label}")),
				"{sql}: {message}"
			);
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_integer_column_that_is_not_an_integer_is_refused() {
	// Not compared with a MySQL server: a decimal, an exponent or a trailing text is not read as
	// the integer it starts with, and no other number is stored in its place.
	for data_type in ["INT", "TINYINT UNSIGNED", "BIGINT", "MEDIUMINT", "SMALLINT UNSIGNED"] {
		for text in [
			"abc", "", " ", "+", "-", "1 2", "7abc", "7 abc", "1.5", "7.", ".5", "1e1", "0x10",
			"--1", "+-7", "+ 7", "- 7", "\u{663}", "\u{a0}7", "7\u{0}",
		] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				let err = mysql_field_default(&sql).expect_err(&sql);
				assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
				let message = err.to_string();
				assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
				assert!(
					message.contains(&format!("'{text}' is not an integer")),
					"{sql}: {message}"
				);
			}
		}
	}
}

#[test]
fn a_negative_string_default_of_an_unsigned_mysql_integer_column_is_refused() {
	// Not compared with a MySQL server: the manual says UNSIGNED disallows negative values.
	for data_type in ["TINYINT UNSIGNED", "INT UNSIGNED", "BIGINT UNSIGNED", "MEDIUMINT UNSIGNED"] {
		for text in ["-1", " -1 ", "-0", "-128"] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				let err = mysql_field_default(&sql).expect_err(&sql);
				let message = err.to_string();
				assert!(
					message.contains(&format!(
						"'{text}' is negative, which an UNSIGNED column does not take"
					)),
					"{sql}: {message}"
				);
			}
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_float_column_is_read_with_its_whitespace_and_sign() {
	// Not compared with a MySQL server: the text is a number written as a numeric literal of
	// MySQL is, with whitespace around it that is ignored.
	for (data_type, kind) in [
		("DOUBLE", "float"),
		("REAL", "float"),
		("FLOAT", "f32"),
		("FLOAT(10)", "f32"),
		("FLOAT(30)", "float"),
		("DOUBLE UNSIGNED", "float"),
		("FLOAT UNSIGNED", "f32"),
	] {
		for (text, value) in [
			("1.5", "1.5"),
			(" 1.5 ", "1.5"),
			("\t1.5\n", "1.5"),
			("+1.5", "1.5"),
			(".5", ".5"),
			("5.", "5."),
			("1e1", "1e1"),
			(" 1E+1 ", "1E+1"),
			("1.5e-3", "1.5e-3"),
			("0", "0"),
			("0e5", "0e5"),
			("0.000", "0.000"),
			("007", "007"),
		] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				assert_eq!(mysql_field_default(&sql), Ok(cast_default(kind, value)), "{sql}");
			}
		}
	}
	for (data_type, kind) in [("DOUBLE", "float"), ("FLOAT", "f32")] {
		for (text, value) in [("-1.5", "-1.5"), (" -1.5e1 ", "-1.5e1"), ("-0", "-0")] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				assert_eq!(mysql_field_default(&sql), Ok(cast_default(kind, value)), "{sql}");
			}
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_float_column_that_is_no_number_it_holds_is_refused() {
	// Not compared with a MySQL server: no other number is stored in the place of the text.
	let not_a_number =
		"is not a number written as digits with an optional sign, point and exponent";
	for data_type in ["DOUBLE", "FLOAT", "REAL"] {
		for (text, why) in [
			("abc", not_a_number),
			("", not_a_number),
			(" ", not_a_number),
			(".", not_a_number),
			("1.5abc", not_a_number),
			("1e", not_a_number),
			("e1", not_a_number),
			("1e+", not_a_number),
			("1e1.5", not_a_number),
			("inf", not_a_number),
			("-inf", not_a_number),
			("Infinity", not_a_number),
			("nan", not_a_number),
			("0x1", not_a_number),
			("1,5", not_a_number),
			("1_0", not_a_number),
			("1 2", not_a_number),
			("--1", not_a_number),
			("\u{663}", not_a_number),
		] {
			for sql in column_declarations(data_type, &format!("'{text}'")) {
				let err = mysql_field_default(&sql).expect_err(&sql);
				assert_eq!(err.pg_sqlstate(), "42000", "{sql}");
				let message = err.to_string();
				assert!(message.contains("Invalid default value for 'c'"), "{sql}: {message}");
				assert!(message.contains(&format!("'{text}' {why}")), "{sql}: {message}");
			}
		}
	}
	for (data_type, text, why) in [
		("FLOAT", "1e40", "is out of range for FLOAT"),
		("FLOAT", "-1e40", "is out of range for FLOAT"),
		("DOUBLE", "1e400", "is out of range for DOUBLE"),
		("REAL", "-1e400", "is out of range for REAL"),
		("FLOAT", "1e-50", "is not covered: the column holds it as zero"),
		("DOUBLE", "1e-400", "is not covered: the column holds it as zero"),
		("DOUBLE UNSIGNED", "-1", "is negative, which an UNSIGNED column does not take"),
		("FLOAT UNSIGNED", "-0", "is negative, which an UNSIGNED column does not take"),
	] {
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			let err = mysql_field_default(&sql).expect_err(&sql);
			let message = err.to_string();
			assert!(message.contains(&format!("'{text}' {why}")), "{sql}: {message}");
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_float_column_with_a_precision_and_scale_is_held_to_them() {
	// Not compared with a MySQL server: the manual says `FLOAT(M,D)` holds M digits of which D are
	// after the point and that MySQL rounds a value to D digits; the rounding of an approximate
	// value is the C library's, so a text that has more digits than D is not covered.
	for (data_type, kind, text) in [
		("FLOAT(10,2)", "f32", " 1.5 "),
		("FLOAT(10, 2)", "f32", "1.50"),
		("FLOAT(10,2)", "f32", "99999999.99"),
		("FLOAT(10,2)", "f32", "-99999999.99"),
		("DOUBLE(10,2)", "float", "1.5e1"),
		("DOUBLE(5,0)", "float", "12345"),
		("REAL(5,2)", "float", "0.25"),
		("FLOAT(10,2) UNSIGNED", "f32", "1.5"),
	] {
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			let default = mysql_field_default(&sql).expect(&sql);
			assert!(default.contains(&format!("<{kind}> '{}'", text.trim())), "{sql}: {default}");
		}
	}
	for (data_type, text, why) in [
		("FLOAT(10,2)", "100000000", "is out of range for FLOAT(10,2)"),
		("FLOAT(10,2)", "-123456789.5", "is out of range for FLOAT(10,2)"),
		("DOUBLE(5,2)", "1000", "is out of range for DOUBLE(5,2)"),
		("DOUBLE(5,0)", "123456", "is out of range for DOUBLE(5,0)"),
		(
			"FLOAT(10,2)",
			"1.999",
			"is not covered: it has more than 2 digits after the point, which FLOAT(10,2) rounds",
		),
		(
			"DOUBLE(10,0)",
			"1.5",
			"is not covered: it has more than 0 digits after the point, which DOUBLE(10,0) rounds",
		),
		(
			"FLOAT(10,2)",
			"1e-3",
			"is not covered: it has more than 2 digits after the point, which FLOAT(10,2) rounds",
		),
		(
			"FLOAT(10,3)",
			"1.5x",
			"is not a number written as digits with an optional sign, point and exponent",
		),
		(
			"FLOAT(10,11)",
			"1",
			"is not covered: the precision and scale of the column are not ones MySQL accepts",
		),
		(
			"FLOAT(256,2)",
			"1",
			"is not covered: the precision and scale of the column are not ones MySQL accepts",
		),
		(
			"DOUBLE(10,31)",
			"1",
			"is not covered: the precision and scale of the column are not ones MySQL accepts",
		),
	] {
		for sql in column_declarations(data_type, &format!("'{text}'")) {
			let err = mysql_field_default(&sql).expect_err(&sql);
			let message = err.to_string();
			assert!(message.contains(&format!("'{text}' {why}")), "{sql}: {message}");
		}
	}
}

#[test]
fn a_current_timestamp_default_with_a_precision_is_the_time_cut_to_that_many_digits() {
	for (digits, step) in [("0", "1s"), ("3", "1ms"), ("6", "1µs")] {
		for default in [format!("CURRENT_TIMESTAMP({digits})"), format!("NOW({digits})")] {
			for sql in column_declarations("DATETIME(3)", &default) {
				let lowered =
					mysql_field_default(&sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
				assert_eq!(lowered, format!("time::floor(time::now(), {step})"), "{sql}");
			}
		}
	}
}

#[test]
fn a_current_timestamp_precision_outside_zero_to_six_is_refused() {
	for sql in column_declarations("DATETIME(6)", "CURRENT_TIMESTAMP(7)") {
		assert!(mysql_field_default(&sql).is_err(), "{sql}");
	}
}
