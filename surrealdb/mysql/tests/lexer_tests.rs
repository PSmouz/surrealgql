//! Lexer tests for surrealdb-mysql.

use surrealdb_mysql::lexer::keyword::Keyword;
use surrealdb_mysql::lexer::token::TokenKind;
use surrealdb_mysql::lexer::tokenize;

#[test]
fn test_keywords_and_case_insensitivity() {
	let tokens = tokenize("SELECT select SeLeCt FROM from WHERE where").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens[1].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens[3].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[4].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[5].kind, TokenKind::Keyword(Keyword::Where));
	assert_eq!(tokens[6].kind, TokenKind::Keyword(Keyword::Where));
}

#[test]
fn test_backtick_identifiers() {
	let tokens = tokenize("`users` `user``name` `table.with.dots`").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Ident("users".to_string()));
	assert_eq!(tokens[1].kind, TokenKind::Ident("user`name".to_string()));
	assert_eq!(tokens[2].kind, TokenKind::Ident("table.with.dots".to_string()));
}

#[test]
fn test_string_literals() {
	let tokens =
		tokenize("'hello world' \"double quoted\" 'escaped \\' quote' 'doubled '' quote'").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::StringLiteral("hello world".to_string()));
	assert_eq!(tokens[1].kind, TokenKind::StringLiteral("double quoted".to_string()));
	assert_eq!(tokens[2].kind, TokenKind::StringLiteral("escaped ' quote".to_string()));
	assert_eq!(tokens[3].kind, TokenKind::StringLiteral("doubled ' quote".to_string()));
}

#[test]
fn test_numbers() {
	let tokens = tokenize("42 3.25 0.5 .75 1e5 2.5e-3").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::IntLiteral(42));
	// A literal with a decimal point and no exponent is exact, as written.
	assert_eq!(tokens[1].kind, TokenKind::DecimalLiteral("3.25".to_string()));
	assert_eq!(tokens[2].kind, TokenKind::DecimalLiteral("0.5".to_string()));
	assert_eq!(tokens[3].kind, TokenKind::DecimalLiteral("0.75".to_string()));
	assert_eq!(tokens[4].kind, TokenKind::FloatLiteral(100000.0));
	assert_eq!(tokens[5].kind, TokenKind::FloatLiteral(0.0025));
}

#[test]
fn test_a_decimal_integer_beyond_64_bits_is_a_decimal() {
	let tokens = tokenize(
		"9223372036854775807 9223372036854775808 9223372036854775809 18446744073709551616 \
		 123456789012345678901234567890 00009223372036854775808",
	)
	.unwrap();
	assert_eq!(tokens[0].kind, TokenKind::IntLiteral(i64::MAX));
	// The magnitude of the int8 minimum stays a double, so a sign can be folded into it.
	assert_eq!(
		tokens[1].kind,
		TokenKind::WideIntLiteral {
			value: 2f64.powi(63),
			int8_minimum_magnitude: true,
		}
	);
	// Every other integer up to `u64::MAX` is exact.
	assert_eq!(tokens[2].kind, TokenKind::UnsignedIntLiteral(9223372036854775809));
	// Beyond 64 bits an integer is an exact decimal.
	for (index, text) in [(3, "18446744073709551616"), (4, "123456789012345678901234567890")] {
		assert_eq!(tokens[index].kind, TokenKind::DecimalLiteral(text.to_string()), "{text}");
	}
	assert_eq!(
		tokens[5].kind,
		TokenKind::WideIntLiteral {
			value: 2f64.powi(63),
			int8_minimum_magnitude: true,
		}
	);
	assert!(tokenize(&"9".repeat(400)).is_err(), "a literal beyond a double has no value");
}

#[test]
fn test_hex_and_bit() {
	let tokens = tokenize("0x12AF x'12af' 0b101 b'101'").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::HexLiteral(vec![0x12, 0xAF]));
	assert_eq!(tokens[1].kind, TokenKind::HexLiteral(vec![0x12, 0xAF]));
	assert_eq!(tokens[2].kind, TokenKind::BitLiteral(vec![1, 0, 1]));
	assert_eq!(tokens[3].kind, TokenKind::BitLiteral(vec![1, 0, 1]));
}

#[test]
fn test_variables() {
	let tokens = tokenize("@user_var @@system_var @@global.system_var @@session.timeout").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::UserVar("user_var".to_string()));
	assert_eq!(
		tokens[1].kind,
		TokenKind::SystemVar {
			name: "system_var".to_string(),
			is_global: false
		}
	);
	assert_eq!(
		tokens[2].kind,
		TokenKind::SystemVar {
			name: "system_var".to_string(),
			is_global: true
		}
	);
	assert_eq!(
		tokens[3].kind,
		TokenKind::SystemVar {
			name: "timeout".to_string(),
			is_global: false
		}
	);
}

#[test]
fn test_operators() {
	let tokens = tokenize(":= <=> != <> <= >= << >> && ||").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::ColonEqual);
	assert_eq!(tokens[1].kind, TokenKind::NullSafeEqual);
	assert_eq!(tokens[2].kind, TokenKind::NotEqual);
	assert_eq!(tokens[3].kind, TokenKind::NotEqual);
	assert_eq!(tokens[4].kind, TokenKind::LessEqual);
	assert_eq!(tokens[5].kind, TokenKind::GreaterEqual);
	assert_eq!(tokens[6].kind, TokenKind::ShiftLeft);
	assert_eq!(tokens[7].kind, TokenKind::ShiftRight);
	assert_eq!(tokens[8].kind, TokenKind::DoubleAmpersand);
	assert_eq!(tokens[9].kind, TokenKind::DoublePipe);
}

#[test]
fn test_comments() {
	let tokens =
		tokenize("SELECT # this is a comment\n1 -- another comment\n/* block comment */ + 2")
			.unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens[1].kind, TokenKind::IntLiteral(1));
	assert_eq!(tokens[2].kind, TokenKind::Plus);
	assert_eq!(tokens[3].kind, TokenKind::IntLiteral(2));
}

#[test]
fn test_sql_mode_ansi_quotes() {
	use surrealdb_mysql::lexer::tokenize_with_settings;
	use surrealdb_mysql::{ParserSettings, SqlMode};

	// Default mode: double quotes are string literals
	let tokens_default = tokenize(r#""hello" "world""#).unwrap();
	assert_eq!(tokens_default[0].kind, TokenKind::StringLiteral("hello".to_string()));
	assert_eq!(tokens_default[1].kind, TokenKind::StringLiteral("world".to_string()));

	// ANSI_QUOTES mode: double quotes are identifiers
	let settings = ParserSettings::default().with_sql_mode(SqlMode::empty().with_ansi_quotes(true));
	let tokens_ansi = tokenize_with_settings(r#""col_name" "table""name""#, settings).unwrap();
	assert_eq!(tokens_ansi[0].kind, TokenKind::Ident("col_name".to_string()));
	assert_eq!(tokens_ansi[1].kind, TokenKind::Ident("table\"name".to_string()));
}

#[test]
fn test_sql_mode_no_backslash_escapes() {
	use surrealdb_mysql::lexer::tokenize_with_settings;
	use surrealdb_mysql::{ParserSettings, SqlMode};

	// Default mode: \n is newline
	let tokens_default = tokenize(r"'hello\nworld'").unwrap();
	assert_eq!(tokens_default[0].kind, TokenKind::StringLiteral("hello\nworld".to_string()));

	// NO_BACKSLASH_ESCAPES mode: backslash is literal
	let settings =
		ParserSettings::default().with_sql_mode(SqlMode::empty().with_no_backslash_escapes(true));
	let tokens_nobackslash = tokenize_with_settings(r"'hello\nworld'", settings).unwrap();
	assert_eq!(tokens_nobackslash[0].kind, TokenKind::StringLiteral(r"hello\nworld".to_string()));
}

#[test]
fn test_executable_comments() {
	use surrealdb_mysql::ParserSettings;
	use surrealdb_mysql::lexer::tokenize_with_settings;

	// Version comment <= server_version (default 80400) executes
	let tokens = tokenize("SELECT /*!50000 1 */ + 1").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens[1].kind, TokenKind::IntLiteral(1));
	assert_eq!(tokens[2].kind, TokenKind::Plus);
	assert_eq!(tokens[3].kind, TokenKind::IntLiteral(1));

	// Version comment without version `/*! ... */` executes
	let tokens_no_ver = tokenize("/*!40101 SET NAMES utf8mb4 */;").unwrap();
	assert_eq!(tokens_no_ver[0].kind, TokenKind::Keyword(Keyword::Set));
	assert_eq!(tokens_no_ver[1].kind, TokenKind::Ident("NAMES".to_string()));
	assert_eq!(tokens_no_ver[2].kind, TokenKind::Ident("utf8mb4".to_string()));

	// Version comment > server_version is skipped as comment
	let settings = ParserSettings::default().with_server_version(50700);
	let tokens_skipped = tokenize_with_settings("SELECT /*!80000 1 + */ 2", settings).unwrap();
	assert_eq!(tokens_skipped[0].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens_skipped[1].kind, TokenKind::IntLiteral(2));
}

#[test]
fn an_ordinary_comment_does_not_nest_and_ends_at_its_first_close() {
	// A `/*!` inside an ordinary, line or hash comment opens nothing: the statement is what
	// follows the comment.
	for sql in [
		"/* x /*! y */ SELECT 1",
		"/* a */ /* /*! */ SELECT 1",
		"-- c /*! d\nSELECT 1",
		"# c /*! d\nSELECT 1",
		"/*!99999 x */ SELECT 1",
		"/*M!100000 x */ SELECT 1",
	] {
		let tokens = tokenize(sql).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
		assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Select), "{sql:?}");
		assert_eq!(tokens[1].kind, TokenKind::IntLiteral(1), "{sql:?}");
		assert_eq!(tokens[2].kind, TokenKind::Eof, "{sql:?}");
	}
	// The comment ends at its first `*/`, so a second one is not part of it, and an unclosed
	// comment is refused.
	let tokens = tokenize("/* x /*! y */ */ SELECT 1").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Star);
	assert_eq!(tokens[1].kind, TokenKind::Slash);
	assert!(tokenize("/* x /*! y").is_err());
}

#[test]
fn executable_comments_are_expanded_where_the_lexer_reads_them() {
	use surrealdb_mysql::lexer::expand_executable_comments;

	let expand = |sql: &str| expand_executable_comments(sql).expect(sql).into_owned();
	// The marks and the version digits become spaces and no other byte moves.
	assert_eq!(
		expand("/*! SET @a = 1 */"),
		format!("{} SET @a = 1 {}", " ".repeat(3), " ".repeat(2))
	);
	assert_eq!(
		expand("/*!80000 SELECT 1 */;"),
		format!("{} SELECT 1 {};", " ".repeat(8), " ".repeat(2))
	);
	assert_eq!(
		expand("SELECT /*!50000 1 */ + 1"),
		format!("SELECT {} 1 {} + 1", " ".repeat(8), " ".repeat(2))
	);
	// Two executable comments, and a nested one, each give up their marks.
	assert_eq!(expand("/*! a */ /*! b */").trim(), format!("a{}b", " ".repeat(8)));
	assert_eq!(
		expand("/*! SELECT /*! 1 */ */").split_whitespace().collect::<Vec<_>>(),
		["SELECT", "1"]
	);
	// An ordinary comment that holds the marks stays as written, and so does what follows it.
	assert_eq!(
		expand("/* a /*! b */ /*! SELECT 1 */").trim(),
		format!("/* a /*! b */{}SELECT 1", " ".repeat(5))
	);
	for sql in [
		"/*!99999 SELECT 1 */",
		"/* x /*! y */ SELECT 1",
		"-- c /*! d\nSELECT 1",
		"# c /*! d\nSELECT 1",
		"SELECT '/*! x */'",
		"SELECT `/*!`",
		"SELECT 1",
		"",
	] {
		let expanded = expand_executable_comments(sql).expect(sql);
		assert!(matches!(expanded, std::borrow::Cow::Borrowed(_)), "{sql:?}");
		assert_eq!(expanded, sql);
	}
	// What the lexer refuses is refused.
	for sql in ["/*! SELECT 1", "/*! SELECT 'x */", "/*! SELECT /*! 1 */"] {
		assert!(expand_executable_comments(sql).is_err(), "{sql:?}");
	}
}

#[test]
fn test_charset_introducers() {
	let tokens = tokenize("_utf8mb4'hello' _binary 0x01AF _latin1'test' _utf8mb4").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::CharsetIntro("utf8mb4".to_string()));
	assert_eq!(tokens[1].kind, TokenKind::StringLiteral("hello".to_string()));
	assert_eq!(tokens[2].kind, TokenKind::CharsetIntro("binary".to_string()));
	assert_eq!(tokens[3].kind, TokenKind::HexLiteral(vec![0x01, 0xAF]));
	assert_eq!(tokens[4].kind, TokenKind::CharsetIntro("latin1".to_string()));
	assert_eq!(tokens[5].kind, TokenKind::StringLiteral("test".to_string()));
	// Non-introduced identifier
	assert_eq!(tokens[6].kind, TokenKind::Ident("_utf8mb4".to_string()));
}

#[test]
fn test_unicode_identifiers() {
	let tokens = tokenize("SELECT ユーザー, café FROM table_ñ").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Select));
	assert_eq!(tokens[1].kind, TokenKind::Ident("ユーザー".to_string()));
	assert_eq!(tokens[2].kind, TokenKind::Comma);
	assert_eq!(tokens[3].kind, TokenKind::Ident("café".to_string()));
	assert_eq!(tokens[4].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[5].kind, TokenKind::Ident("table_ñ".to_string()));
}

#[test]
fn test_an_exact_literal_holds_at_most_65_digits() {
	let digits = |n: usize| "9".repeat(n);
	for text in [digits(65), format!("{}.{}", digits(30), digits(35)), format!("000{}", digits(65))]
	{
		assert!(tokenize(&text).is_ok(), "{text}");
	}
	for text in [digits(66), format!("{}.{}", digits(30), digits(36)), format!(".{}", digits(66))] {
		assert!(tokenize(&text).is_err(), "{text}");
	}
}
