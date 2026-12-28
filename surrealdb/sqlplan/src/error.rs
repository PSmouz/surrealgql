//! Error types for SQL binding and planning.

use thiserror::Error;

/// Error returned during binding or planning of an SQL query.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PlanError {
	#[error("schema or table \"{0}\" does not exist")]
	UndefinedTable(String),

	#[error("column \"{0}\" does not exist")]
	UndefinedColumn(String),

	/// A column a MySQL statement names that none of the tables it reads has, worded as MySQL
	/// words it (`ER_BAD_FIELD_ERROR`): `column` is the reference as the statement wrote it, with
	/// its qualifier, and `clause` the part of the statement that holds it, named as MySQL names
	/// it ([`Self::in_mysql_clause`]). A reference is raised before the clause that holds it is
	/// known; one that no clause names is in the select list.
	#[error("Unknown column '{column}' in '{}'", clause.unwrap_or(MYSQL_FIELD_LIST))]
	UnknownColumn {
		column: String,
		clause: Option<&'static str>,
	},

	#[error("column reference \"{0}\" is ambiguous")]
	AmbiguousColumn(String),

	#[error("missing FROM-clause entry for table \"{0}\"")]
	MissingFromClauseEntry(String),

	#[error("relation \"{table}\" in {clause} clause not found in FROM clause")]
	MissingLockingClauseTable {
		table: String,
		clause: &'static str,
	},

	#[error("GROUP BY position {0} is not in select list")]
	InvalidGroupByPosition(usize),

	#[error("ORDER BY position {0} is not in select list")]
	InvalidOrderByPosition(usize),

	#[error("for SELECT DISTINCT, ORDER BY expressions must appear in select list")]
	DistinctOrderByNotSelected,

	#[error("in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list")]
	DistinctAggregateOrderByNotArgument,

	#[error(
		"column \"{0}\" must appear in the GROUP BY clause or be used in an aggregate function"
	)]
	ColumnNotInGroupBy(String),

	#[error("aggregate functions are not allowed in {0}")]
	AggregateNotAllowed(String),

	#[error("aggregate function calls cannot be nested")]
	NestedAggregate,

	#[error("window functions are not allowed in {0}")]
	WindowNotAllowed(String),

	#[error("cannot override PARTITION BY clause of window \"{0}\"")]
	WindowPartitionOverride(String),

	#[error("cannot override ORDER BY clause of window \"{0}\"")]
	WindowOrderOverride(String),

	#[error("cannot copy window \"{0}\" because it has a frame clause")]
	WindowFrameCopy(String),

	#[error("function \"{0}\" does not exist")]
	UndefinedFunction(String),

	#[error("operator does not exist: {0}")]
	UndefinedOperator(String),

	#[error("operator is not unique: {0}")]
	AmbiguousOperator(String),

	#[error("function \"{name}\" requires {expected} arguments, but {got} were provided")]
	FunctionArgumentCountMismatch {
		name: String,
		expected: String,
		got: usize,
	},

	#[error("function \"{0}\" must be called with an OVER clause")]
	WindowFunctionWithoutOver(String),

	#[error("ORDER BY specified, but {0} is not an aggregate function")]
	OrderByOnNonAggregate(String),

	#[error("subquery in FROM must have an alias")]
	SubqueryMustHaveAlias,

	/// A subquery used as a value, or as the array of an `ARRAY(...)`, selects no column or
	/// several.
	#[error("subquery must return only one column")]
	SubqueryMustReturnOneColumn,

	/// The subquery of an `IN` selects several columns.
	#[error("subquery has too many columns")]
	SubqueryHasTooManyColumns,

	/// The subquery of an `IN` selects no column.
	#[error("subquery has too few columns")]
	SubqueryHasTooFewColumns,

	#[error("parameter ${0} out of range")]
	ParameterOutOfRange(usize),

	#[error("division by zero")]
	DivisionByZero,

	#[error("bigint out of range")]
	NumericValueOutOfRange,

	/// A constant beyond the range of the type it is assigned to, with PostgreSQL's message for
	/// that type: `smallint out of range`, `numeric field overflow`, `value out of range:
	/// overflow`.
	#[error("{0}")]
	ValueOutOfRange(String),

	#[error("invalid input syntax for type: {0}")]
	InvalidTextRepresentation(String),

	#[error("unsupported statement: {0}")]
	UnsupportedStatement(String),

	#[error("unsupported expression: {0}")]
	UnsupportedExpression(String),

	#[error("there is no transaction in progress")]
	NoActiveTransaction,

	#[error("current transaction is aborted, commands ignored until end of transaction block")]
	InFailedTransaction,

	#[error("savepoint \"{0}\" does not exist")]
	SavepointDoesNotExist(String),

	#[error("there is already a transaction in progress")]
	ActiveTransactionAlreadyInProgress,

	#[error("unrecognized configuration parameter \"{0}\"")]
	UndefinedObject(String),

	#[error("constraint \"{constraint}\" of relation \"{table}\" does not exist")]
	UndefinedConstraint {
		constraint: String,
		table: String,
	},

	#[error("type \"{0}\" does not exist")]
	UndefinedType(String),

	#[error("constraint \"{constraint}\" of domain \"{domain}\" does not exist")]
	UndefinedDomainConstraint {
		constraint: String,
		domain: String,
	},

	#[error("constraint \"{constraint}\" for domain \"{domain}\" already exists")]
	DuplicateDomainConstraint {
		constraint: String,
		domain: String,
	},

	/// An object that is named like another one of its kind, with PostgreSQL's words for the
	/// collision: `constraint "c" for relation "t" already exists`, `check constraint "c"
	/// already exists`.
	#[error("{0}")]
	DuplicateObject(String),

	/// An index that is named like another relation of its schema: `relation "c" already
	/// exists`.
	#[error("relation \"{0}\" already exists")]
	DuplicateTable(String),

	#[error("schema \"{0}\" already exists")]
	DuplicateSchema(String),

	#[error("enum label \"{0}\" used more than once")]
	DuplicateEnumLabel(String),

	#[error("column \"{0}\" specified more than once")]
	DuplicateColumn(String),

	#[error("WITH query name \"{0}\" specified more than once")]
	DuplicateWithQuery(String),

	#[error("invalid parameter value: {0}")]
	InvalidParameterValue(String),

	#[error("{0}")]
	DatatypeMismatch(String),

	#[error("data exception: {0}")]
	DataException(String),

	#[error("program limit exceeded: {0}")]
	ProgramLimitExceeded(String),

	#[error("operator class \"{name}\" does not exist for access method \"{method}\"")]
	UndefinedOperatorClass {
		name: String,
		method: String,
	},

	#[error("data type {type_name} has no default operator class for access method \"{method}\"")]
	NoDefaultOperatorClass {
		type_name: String,
		method: String,
	},

	#[error("extension \"{0}\" is not available")]
	ExtensionNotAvailable(String),

	/// A statement names a relation that is not of the kind the statement works on, worded as
	/// PostgreSQL words it: `"v" is not a materialized view`, `"v" is not a table`. The refusals
	/// of `DROP INDEX` that have no variant of their own are worded the same way, and
	/// [`PlanError::pg_sqlstate`] tells them apart by their text: `index "i" does not exist`,
	/// `schema "s" does not exist` and `cannot drop index i because constraint i on table t
	/// requires it`.
	#[error("{0}")]
	WrongObjectType(String),

	/// A statement names the table the SQL front ends keep their metadata rows in
	/// ([`crate::catalog::metadata::TABLE`]), which no SQL statement may read or change.
	#[error("permission denied for table {0}")]
	InsufficientPrivilege(String),

	/// A statement attempts to write a non-`DEFAULT` value to a generated column or a
	/// `GENERATED ALWAYS AS IDENTITY` column without `OVERRIDING SYSTEM VALUE`.
	#[error("{0}")]
	GeneratedColumnWrite(String),

	#[error("planning error: {0}")]
	Custom(String),

	/// A refusal worded and numbered as MySQL words and numbers it, which a MySQL client is sent
	/// as written: the syntax error of a full-text search string, the missing full-text index of
	/// a `MATCH`, a column a full-text index cannot cover.
	#[error("{message}")]
	Mysql {
		number: u16,
		sqlstate: &'static str,
		message: String,
	},
}

/// The name MySQL gives the select list of a statement in [`PlanError::UnknownColumn`].
pub const MYSQL_FIELD_LIST: &str = "field list";

impl PlanError {
	/// This error, when it is a column MySQL does not find whose clause is not yet known, as one in
	/// `clause`; any other error as it is. The innermost clause that holds a reference names it,
	/// so a clause of a subquery is kept by the clause of the query around it.
	pub fn in_mysql_clause(mut self, clause: &'static str) -> Self {
		if let Self::UnknownColumn {
			clause: held @ None,
			..
		} = &mut self
		{
			*held = Some(clause);
		}
		self
	}

	/// The syntax error MySQL reports for a full-text search string it cannot read
	/// (ER_PARSE_ERROR).
	pub fn search_syntax(message: impl Into<String>) -> Self {
		Self::Mysql {
			number: 1064,
			sqlstate: "42000",
			message: message.into(),
		}
	}

	/// `ER_WRONG_COLUMN_NAME`: a column definition names a column `name` that MySQL refuses, the
	/// empty name among them.
	pub fn incorrect_column_name(name: &str) -> Self {
		Self::Mysql {
			number: 1166,
			sqlstate: "42000",
			message: format!("Incorrect column name '{name}'"),
		}
	}

	/// `ER_FT_MATCHING_KEY_NOT_FOUND`: no full-text index covers the columns of a `MATCH`.
	pub fn fulltext_index_not_found() -> Self {
		Self::Mysql {
			number: 1191,
			sqlstate: "HY000",
			message: "Can't find FULLTEXT index matching the column list".to_owned(),
		}
	}

	/// `ER_WRONG_ARGUMENTS`: the argument of `AGAINST` is not a constant.
	pub fn incorrect_against_arguments() -> Self {
		Self::Mysql {
			number: 1210,
			sqlstate: "HY000",
			message: "Incorrect arguments to AGAINST".to_owned(),
		}
	}

	/// `ER_DBACCESS_DENIED_ERROR`: a statement names the table the SQL front ends keep their
	/// metadata rows in ([`crate::catalog::metadata::TABLE`]).
	pub fn table_access_denied(table: &str) -> Self {
		Self::Mysql {
			number: 1044,
			sqlstate: "42000",
			message: format!("Access denied to the table '{table}'"),
		}
	}

	/// `ER_BAD_FT_COLUMN`: a column that is not text in a full-text index.
	pub fn column_not_fulltext(column: &str) -> Self {
		Self::Mysql {
			number: 1283,
			sqlstate: "HY000",
			message: format!("Column '{column}' cannot be part of FULLTEXT index"),
		}
	}

	/// `ER_WRONG_USAGE`: a full-text index column with an explicit order.
	pub fn fulltext_index_order() -> Self {
		Self::Mysql {
			number: 1221,
			sqlstate: "HY000",
			message: "Incorrect usage of spatial/fulltext/hash index and explicit index order"
				.to_owned(),
		}
	}

	/// `ER_WRONG_USAGE`: `USE INDEX` and `FORCE INDEX` cannot be combined on the same table.
	pub fn incompatible_index_hints() -> Self {
		Self::Mysql {
			number: 1221,
			sqlstate: "HY000",
			message: "Incorrect usage of USE and FORCE INDEX".to_owned(),
		}
	}

	/// `ER_KEY_DOES_NOT_EXITS`: an index hint names a key that does not exist on the table.
	pub fn key_does_not_exist(key: &str, table: &str) -> Self {
		Self::Mysql {
			number: 1176,
			sqlstate: "42000",
			message: format!("Key '{key}' doesn't exist in table '{table}'"),
		}
	}

	/// `ER_SPATIAL_CANT_HAVE_NULL`: a nullable column in a `SPATIAL` index.
	pub fn spatial_cant_have_null() -> Self {
		Self::Mysql {
			number: 1252,
			sqlstate: "42000",
			message: "All parts of a SPATIAL index must be NOT NULL".to_owned(),
		}
	}

	/// `ER_JSON_USED_AS_KEY`: a JSON column in an index.
	pub fn json_column_index(column: &str) -> Self {
		Self::Mysql {
			number: 3152,
			sqlstate: "42000",
			message: format!(
				"JSON column '{column}' supports indexing only via generated columns on a \
				 specified JSON path."
			),
		}
	}

	/// Convenience constructor for unsupported feature errors.
	pub fn unsupported(msg: impl Into<String>) -> Self {
		Self::UnsupportedExpression(msg.into())
	}

	/// Return standard SQLSTATE error code for PostgreSQL.
	pub fn pg_sqlstate(&self) -> &'static str {
		match self {
			// invalid_column_reference, grouping_error and wrong_object_type
			Self::DistinctAggregateOrderByNotArgument => "42P10",
			Self::NestedAggregate => "42803",
			Self::OrderByOnNonAggregate(_) => "42809",
			Self::UndefinedTable(_)
			| Self::MissingFromClauseEntry(_)
			| Self::MissingLockingClauseTable {
				..
			} => "42P01", /* undefined_table */
			Self::UndefinedColumn(_)
			| Self::UnknownColumn {
				..
			} => "42703", /* undefined_column */
			Self::AmbiguousColumn(_) => "42702", /* ambiguous_column */
			Self::InvalidGroupByPosition(_)
			| Self::InvalidOrderByPosition(_)
			| Self::DistinctOrderByNotSelected => "42P10", /* invalid_column_reference */
			Self::ColumnNotInGroupBy(_) => "42803", // grouping_error
			Self::AggregateNotAllowed(_) => "42803", // grouping_error
			Self::WindowNotAllowed(_)
			| Self::WindowPartitionOverride(_)
			| Self::WindowOrderOverride(_)
			| Self::WindowFrameCopy(_) => "42P20", /* windowing_error */
			Self::UndefinedFunction(_)
			| Self::UndefinedOperator(_)
			| Self::FunctionArgumentCountMismatch {
				..
			} => "42883", /* undefined_function */
			Self::AmbiguousOperator(_) => "42725", /* ambiguous_function */
			Self::WindowFunctionWithoutOver(_) => "42809", /* wrong_object_type */
			Self::SubqueryMustHaveAlias
			| Self::SubqueryMustReturnOneColumn
			| Self::SubqueryHasTooManyColumns
			| Self::SubqueryHasTooFewColumns => "42601", // syntax_error
			Self::ParameterOutOfRange(_) => "22023", // invalid_parameter_value
			Self::DivisionByZero => "22012",     // division_by_zero
			Self::NumericValueOutOfRange | Self::ValueOutOfRange(_) => "22003", /* numeric_value_out_of_range */
			Self::InvalidTextRepresentation(_) => "22P02", // invalid_text_representation
			Self::UnsupportedStatement(_) | Self::UnsupportedExpression(_) => "0A000", /* feature_not_supported */
			Self::NoActiveTransaction => "25P01", // no_active_sql_transaction
			Self::InFailedTransaction => "25P02", // in_failed_sql_transaction
			Self::SavepointDoesNotExist(_) => "3B001", // invalid_savepoint_specification
			Self::ActiveTransactionAlreadyInProgress => "25001", // active_sql_transaction
			Self::UndefinedObject(_)
			| Self::UndefinedType(_)
			| Self::UndefinedDomainConstraint {
				..
			}
			| Self::UndefinedConstraint {
				..
			} => "42704", // undefined_object
			Self::DuplicateDomainConstraint {
				..
			}
			| Self::DuplicateObject(_)
			| Self::DuplicateEnumLabel(_) => "42710", // duplicate_object
			Self::DuplicateTable(_) => "42P07",   // duplicate_table
			Self::DuplicateSchema(_) => "42P06",  // duplicate_schema
			Self::DuplicateColumn(_) => "42701",  // duplicate_column
			Self::DuplicateWithQuery(_) => "42712", // duplicate_alias
			Self::InvalidParameterValue(_) => "22023", // invalid_parameter_value
			Self::DatatypeMismatch(_) => "42804", // datatype_mismatch
			Self::DataException(_) => "22000",    // data_exception
			Self::ProgramLimitExceeded(_) => "54000", // program_limit_exceeded
			Self::UndefinedOperatorClass {
				..
			}
			| Self::NoDefaultOperatorClass {
				..
			} => "42704", /* undefined_object */
			Self::ExtensionNotAvailable(_) => "58P01", // undefined_file
			Self::WrongObjectType(message) => wrong_object_sqlstate(message),
			Self::InsufficientPrivilege(_) => "42501", // insufficient_privilege
			Self::GeneratedColumnWrite(_) => "428C9",  // generated_always
			Self::Custom(_) => "42000",
			Self::Mysql {
				..
			} => "42000",
		}
	}

	/// Return standard MySQL error code.
	pub fn mysql_error_code(&self) -> u16 {
		match self {
			// ER_INVALID_GROUP_FUNC_USE, ER_UNKNOWN_ERROR and ER_PARSE_ERROR
			Self::NestedAggregate => 1111,
			Self::DistinctAggregateOrderByNotArgument => 1105,
			Self::OrderByOnNonAggregate(_) => 1064,
			Self::UndefinedTable(_) => 1146, // ER_NO_SUCH_TABLE
			Self::UndefinedColumn(_)
			| Self::UnknownColumn {
				..
			} => 1054, // ER_BAD_FIELD_ERROR
			Self::AmbiguousColumn(_) => 1052, // ER_NON_UNIQ_ERROR
			Self::MissingFromClauseEntry(_)
			| Self::MissingLockingClauseTable {
				..
			} => 1054, // ER_BAD_FIELD_ERROR
			Self::InvalidGroupByPosition(_) | Self::InvalidOrderByPosition(_) => 1054,
			Self::DistinctOrderByNotSelected => 3065, // ER_FIELD_IN_ORDER_NOT_SELECT
			Self::ColumnNotInGroupBy(_) => 1055,      // ER_WRONG_FIELD_WITH_GROUP
			Self::AggregateNotAllowed(_) | Self::WindowNotAllowed(_) => 1111, /* ER_INVALID_GROUP_FUNC_USE */
			Self::WindowPartitionOverride(_) => 3581, // ER_WINDOW_NO_CHILD_PARTITIONING
			Self::WindowFrameCopy(_) => 3582,         // ER_WINDOW_NO_INHERIT_FRAME
			Self::WindowOrderOverride(_) => 3583,     // ER_WINDOW_NO_REDEFINE_ORDER_BY
			Self::UndefinedFunction(_) => 1305,       // ER_SP_DOES_NOT_EXIST
			Self::FunctionArgumentCountMismatch {
				..
			} => 1582, /* ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT */
			Self::WindowFunctionWithoutOver(_) => 3593, // ER_WINDOW_FUNCTION_WITHOUT_OVER
			Self::SubqueryMustHaveAlias => 1248,      // ER_DERIVED_MUST_HAVE_ALIAS
			Self::ParameterOutOfRange(_) => 1210,     // ER_WRONG_ARGUMENTS
			Self::DivisionByZero => 1365,             // ER_DIVISION_BY_ZERO
			Self::NumericValueOutOfRange | Self::ValueOutOfRange(_) => 1690, // ER_DATA_OUT_OF_RANGE
			Self::InvalidTextRepresentation(_) => 1264, // ER_DATA_OUT_OF_RANGE
			Self::UnsupportedStatement(_) | Self::UnsupportedExpression(_) => 1235, /* ER_NOT_SUPPORTED_YET */
			Self::NoActiveTransaction => 1105,                                      /* ER_UNKNOWN_ERROR */
			Self::InFailedTransaction => 1105,                                      /* ER_UNKNOWN_ERROR */
			Self::SavepointDoesNotExist(_) => 1305, // ER_SP_DOES_NOT_EXIST
			Self::ActiveTransactionAlreadyInProgress => 1105, // ER_UNKNOWN_ERROR
			Self::UndefinedObject(_) => 1193,       // ER_UNKNOWN_SYSTEM_VARIABLE
			Self::UndefinedConstraint {
				..
			} => 1091, // ER_CANT_DROP_FIELD_OR_KEY
			Self::InvalidParameterValue(_) => 1210, // ER_WRONG_ARGUMENTS
			Self::DatatypeMismatch(_) => 1366,      // ER_TRUNCATED_WRONG_VALUE_FOR_FIELD
			Self::DuplicateColumn(_) => 1060,       // ER_DUP_FIELDNAME
			Self::DuplicateSchema(_) => 1007,       // ER_DB_CREATE_EXISTS
			// ER_WRONG_OBJECT, the refusal of a base table where `DROP VIEW` or `CREATE OR
			// REPLACE VIEW` needs a view
			Self::WrongObjectType(message) if message.ends_with("' is not VIEW") => 1347,
			// ER_FK_CANNOT_DROP_PARENT, the refusal of the drop of a table a foreign key refers to
			Self::WrongObjectType(message) if message.starts_with("Cannot drop table '") => 3730,
			// ER_FK_CANNOT_OPEN_PARENT and ER_CONSTRAINT_NOT_FOUND, the refusals of a foreign key
			// whose referenced table is missing and of a constraint that is not there
			Self::WrongObjectType(message)
				if message.starts_with("Failed to open the referenced table '") =>
			{
				1824
			}
			// ER_FK_NO_UNIQUE_INDEX_PARENT, ER_WRONG_FK_DEF and ER_FK_COLUMN_NOT_NULL, the
			// refusals of a foreign key that no unique key of its target serves, that names
			// another number of columns than it has, and that sets to `NULL` a column that
			// cannot hold it
			Self::WrongObjectType(message)
				if message
					.starts_with("Failed to add the foreign key constraint. Missing column ") =>
			{
				3734 // ER_FK_NO_COLUMN_PARENT
			}
			Self::WrongObjectType(message)
				if message.starts_with("Failed to add the foreign key constraint. Missing ") =>
			{
				6125
			}
			Self::WrongObjectType(message) if message.starts_with("Referencing column '") => {
				3780 // ER_FK_INCOMPATIBLE_COLUMNS
			}
			// ER_FK_COLUMN_CANNOT_DROP_CHILD and ER_FK_COLUMN_CANNOT_DROP, the refusals to drop a
			// column that a foreign key refers to and one that it holds, and ER_DROP_INDEX_FK,
			// the refusal to drop an index that a foreign key needs
			Self::WrongObjectType(message)
				if message.starts_with("Cannot drop column '")
					&& message.contains("' of table '") =>
			{
				1829
			}
			Self::WrongObjectType(message) if message.starts_with("Cannot drop column '") => 1828,
			Self::WrongObjectType(message) if message.starts_with("Cannot drop index '") => 1553,
			Self::WrongObjectType(message)
				if message.starts_with("Incorrect foreign key definition for '") =>
			{
				1239
			}
			Self::WrongObjectType(message)
				if message.starts_with("Column '") && message.ends_with("' SET NULL") =>
			{
				1830
			}
			Self::WrongObjectType(message)
				if message.starts_with("Constraint '")
					&& message.ends_with("' does not exist.") =>
			{
				3940
			}
			Self::UndefinedType(_)
			| Self::UndefinedDomainConstraint {
				..
			}
			| Self::DuplicateDomainConstraint {
				..
			}
			| Self::DuplicateEnumLabel(_)
			| Self::DuplicateObject(_)
			| Self::DuplicateTable(_)
			| Self::DuplicateWithQuery(_)
			| Self::DataException(_)
			| Self::ProgramLimitExceeded(_)
			| Self::WrongObjectType(_)
			| Self::UndefinedOperatorClass {
				..
			}
			| Self::NoDefaultOperatorClass {
				..
			}
			| Self::SubqueryMustReturnOneColumn
			| Self::SubqueryHasTooManyColumns
			| Self::SubqueryHasTooFewColumns
			| Self::ExtensionNotAvailable(_) => 1105, // ER_UNKNOWN_ERROR
			Self::UndefinedOperator(_) | Self::AmbiguousOperator(_) | Self::Custom(_) => 1064,
			Self::InsufficientPrivilege(_) => 1044, // ER_DBACCESS_DENIED_ERROR
			Self::GeneratedColumnWrite(_) => 3105,  // ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN
			Self::Mysql {
				number,
				..
			} => *number,
		}
	}
}

/// The SQLSTATE of a [`PlanError::WrongObjectType`] message: `2BP01` for a drop that something
/// still requires, `42830` for a foreign key no unique key of its target serves, `3F000` for a
/// schema that does not exist, `42704` for another object that does not exist, and `42809` for
/// every object that is not of the kind the statement works on.
/// The refusal of a foreign key whose referenced columns name one column twice.
pub(crate) const DUPLICATE_REFERENCED_COLUMNS: &str =
	"foreign key referenced-columns list must not contain duplicates";

fn wrong_object_sqlstate(message: &str) -> &'static str {
	if message.starts_with("cannot drop ")
		&& (message.ends_with(" requires it") || message.ends_with(" depend on it"))
	{
		"2BP01" // dependent_objects_still_exist
	} else if message.starts_with("there is no unique constraint matching given keys ")
		|| message.starts_with("number of referencing and referenced columns for foreign key")
	{
		"42830" // invalid_foreign_key
	} else if message == DUPLICATE_REFERENCED_COLUMNS {
		"42701" // duplicate_column
	} else if message.starts_with("foreign key constraint \"")
		&& message.ends_with("\" cannot be implemented")
	{
		"42804" // datatype_mismatch
	} else if message.starts_with("schema \"") && message.ends_with("\" does not exist") {
		"3F000" // invalid_schema_name
	} else if message.ends_with("\" does not exist") {
		"42704" // undefined_object
	} else {
		"42809" // wrong_object_type
	}
}
