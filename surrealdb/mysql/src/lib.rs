#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]
#![deny(clippy::expect_used)]
#![deny(clippy::panic)]

//! MySQL language front end for SurrealDB.

pub mod ast;
pub mod index_names;
pub mod lexer;
pub mod metadata_table;
pub mod mode;
pub mod parser;
pub mod printer;
pub mod show;
pub mod system_vars;

pub use lexer::{Token, TokenKind, tokenize, tokenize_with_settings};
pub use mode::SqlMode;
pub use parser::error::{ErrorKind, ParseError, ParseResult};
pub use parser::{
	ParserSettings, parse_expr, parse_expr_with_settings, parse_statement,
	parse_statement_with_settings, parse_statements, parse_statements_with_settings,
};
pub use printer::ToMySql;
pub use show::{
	ShowColumn, ShowColumnKind, ShowContext, ShowError, show_columns,
	translate_create_table_with_ddl, translate_create_view_with_ddl, translate_describe,
	translate_show,
};
