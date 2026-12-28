//! Repeated `MIDDLEWARE` and `PERMISSIONS` clauses in API configurations across
//! `DEFINE API`, `DEFINE CONFIG API`, `ALTER API`, and `ALTER CONFIG API`.

use surrealdb_expr::expr::permission::Permission;
use surrealdb_expr::expr::statements::alter::{AlterApiClause, AlterKind, AlterStatement};
use surrealdb_expr::expr::statements::define::config::ConfigInner;
use surrealdb_expr::expr::statements::define::config::api::ApiConfig;
use surrealdb_expr::expr::statements::define::{DefineApiStatement, DefineStatement};
use surrealdb_expr::expr::{Expr, Literal};
use surrealdb_expr::parser::{self, ParserConfig, ParserSettings};
use surrealdb_types::ToSql;

/// Parses the whole of `text` as a single expression.
fn parse(text: &str) -> Result<Expr, parser::ParseError> {
	parser::expr_with_settings(text, ParserSettings::all_features(&ParserConfig::default()), true)
}

fn mw_summary(cfg: &ApiConfig) -> Vec<(String, Vec<String>)> {
	cfg.middleware
		.iter()
		.map(|m| (m.name.as_str().to_owned(), m.args.iter().map(ToSql::to_sql).collect()))
		.collect()
}

fn define_api(text: &str) -> DefineApiStatement {
	let expr = parse(text).expect(text);
	let rendered = expr.to_sql();
	assert_eq!(parse(&rendered).expect("rendered SQL re-parses"), expr, "{text}");
	let Expr::Define(define) = expr else {
		panic!("not a definition: {expr:?}");
	};
	let DefineStatement::Api(api) = *define else {
		panic!("not an API definition: {define:?}");
	};
	api
}

fn define_config_api(text: &str) -> ApiConfig {
	let expr = parse(text).expect(text);
	let rendered = expr.to_sql();
	assert_eq!(parse(&rendered).expect("rendered SQL re-parses"), expr, "{text}");
	let Expr::Define(define) = expr else {
		panic!("not a definition: {expr:?}");
	};
	let DefineStatement::Config(cfg) = *define else {
		panic!("not a config definition: {define:?}");
	};
	let ConfigInner::Api(api) = cfg.inner else {
		panic!("not an API config: {cfg:?}");
	};
	api
}

#[test]
fn define_api_preserves_repeated_middleware_clauses_in_order() {
	let api = define_api(
		r#"DEFINE API "/example"
			FOR ANY
				MIDDLEWARE api::timeout(5s)
				MIDDLEWARE fn::auth(), fn::rate_limit(100)
			FOR GET, POST
				MIDDLEWARE fn::validate("strict")
				PERMISSIONS WHERE $auth != NONE
				MIDDLEWARE fn::audit::log()
				THEN { RETURN { status: 200 }; }"#,
	);

	assert_eq!(
		mw_summary(&api.config),
		vec![
			("api::timeout".to_owned(), vec!["5s".to_owned()]),
			("fn::auth".to_owned(), vec![]),
			("fn::rate_limit".to_owned(), vec!["100".to_owned()]),
		]
	);
	assert_eq!(api.config.permissions, Permission::Full);

	assert_eq!(api.actions.len(), 1);
	let action = &api.actions[0];
	assert_eq!(
		mw_summary(&action.config),
		vec![
			("fn::validate".to_owned(), vec!["'strict'".to_owned()]),
			("fn::audit::log".to_owned(), vec![]),
		]
	);
	assert!(matches!(action.config.permissions, Permission::Specific(_)));
	assert_eq!(action.config.permissions.to_sql(), "WHERE $auth != NONE");
}

#[test]
fn define_config_api_preserves_repeated_middleware_and_last_permissions() {
	let cfg = define_config_api(
		r#"DEFINE CONFIG API
			PERMISSIONS NONE
			MIDDLEWARE fn::first(), fn::second(1)
			PERMISSIONS WHERE true
			MIDDLEWARE api::req::max_body("1mb")
			MIDDLEWARE fn::last()"#,
	);

	assert_eq!(
		mw_summary(&cfg),
		vec![
			("fn::first".to_owned(), vec![]),
			("fn::second".to_owned(), vec!["1".to_owned()]),
			("api::req::max_body".to_owned(), vec!["'1mb'".to_owned()]),
			("fn::last".to_owned(), vec![]),
		]
	);
	assert_eq!(cfg.permissions, Permission::Specific(Expr::Literal(Literal::Bool(true))));
	assert_eq!(
		cfg.to_sql(),
		" MIDDLEWARE fn::first(), fn::second(1), api::req::max_body('1mb'), fn::last() PERMISSIONS WHERE true"
	);
}

#[test]
fn alter_api_preserves_repeated_middleware_clauses_in_for_any_and_for_methods() {
	let text = r#"ALTER API "/example"
		FOR ANY
			MIDDLEWARE fn::any_first()
			MIDDLEWARE fn::any_second()
		FOR GET
			MIDDLEWARE fn::get_first()
			PERMISSIONS FULL
			MIDDLEWARE fn::get_second(), fn::get_third()
			THEN { RETURN { status: 200 }; }"#;

	let expr = parse(text).expect(text);
	let rendered = expr.to_sql();
	assert_eq!(parse(&rendered).expect("rendered SQL re-parses"), expr);

	let Expr::Alter(alter) = expr else {
		panic!("not an alteration: {expr:?}");
	};
	let AlterStatement::Api(api) = *alter else {
		panic!("not an API alteration: {alter:?}");
	};
	assert_eq!(api.clauses.len(), 2);

	let AlterApiClause::ForAny {
		config: Some(any_cfg),
		fallback: AlterKind::None,
	} = &api.clauses[0]
	else {
		panic!("unexpected first clause: {:?}", api.clauses[0]);
	};
	assert_eq!(
		mw_summary(any_cfg),
		vec![("fn::any_first".to_owned(), vec![]), ("fn::any_second".to_owned(), vec![])]
	);

	let AlterApiClause::SetAction(action) = &api.clauses[1] else {
		panic!("unexpected second clause: {:?}", api.clauses[1]);
	};
	assert_eq!(
		mw_summary(&action.config),
		vec![
			("fn::get_first".to_owned(), vec![]),
			("fn::get_second".to_owned(), vec![]),
			("fn::get_third".to_owned(), vec![]),
		]
	);
	assert_eq!(action.config.permissions, Permission::Full);
}

#[test]
fn alter_config_api_preserves_repeated_middleware_clauses() {
	let text = r#"ALTER CONFIG API
		MIDDLEWARE fn::cfg_a()
		PERMISSIONS NONE
		MIDDLEWARE fn::cfg_b(42)
		COMMENT "updated""#;

	let expr = parse(text).expect(text);
	let rendered = expr.to_sql();
	assert_eq!(parse(&rendered).expect("rendered SQL re-parses"), expr);

	let Expr::Alter(alter) = expr else {
		panic!("not an alteration: {expr:?}");
	};
	let AlterStatement::Config(cfg) = *alter else {
		panic!("not a config alteration: {alter:?}");
	};
	assert_eq!(cfg.comment, AlterKind::Set("updated".to_owned()));
	let ConfigInner::Api(api_cfg) = cfg.inner else {
		panic!("not an API config: {cfg:?}");
	};
	assert_eq!(
		mw_summary(&api_cfg),
		vec![("fn::cfg_a".to_owned(), vec![]), ("fn::cfg_b".to_owned(), vec!["42".to_owned()])]
	);
	assert_eq!(api_cfg.permissions, Permission::None);
}
