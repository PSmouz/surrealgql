//! A MySQL write that gives text to a column of another type reads it as the column's type, for
//! the tables that earlier requests created.

use std::sync::Arc;

use surrealdb_types::{Number, ToSql, Value, Variables};

use crate::dbs::Session;
use crate::kvs::{Datastore, QueryRequest, QuerySource};

fn int(value: i64) -> Value {
	Value::Number(Number::Int(value))
}

fn session() -> Session {
	Session::owner().with_ns("test").with_db("app")
}

async fn datastore() -> Arc<Datastore> {
	let ds = Datastore::builder()
		.with_auth(true)
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE app;", &session(), None)
		.await
		.expect("the setup runs")
	{
		result.result.expect("a setup statement");
	}
	ds
}

/// The result of the last statement of a MySQL request for `sql` with the positional parameters
/// `params`, as SurrealQL text, or the error.
async fn mysql(ds: &Datastore, sql: &str, params: &[Value]) -> Result<String, String> {
	let session = session();
	let mut vars = Variables::new();
	for (index, value) in params.iter().enumerate() {
		vars.insert(surrealdb_types::positional_param_name(index + 1), value.clone());
	}
	let results = ds
		.run(QueryRequest::new(QuerySource::mysql(sql), &session).with_variables(Some(vars)))
		.await
		.map_err(|error| error.to_string())?;
	let mut last = String::new();
	for result in results {
		last = result.result.map_err(|error| error.to_string())?.to_sql();
	}
	Ok(last)
}

async fn table(ds: &Datastore) {
	mysql(
		ds,
		"CREATE TABLE tw (id INT PRIMARY KEY, d DATETIME(3), t TIMESTAMP(3) NULL, dt DATE, \
		 b BOOLEAN, n DECIMAL(65,30), u BIGINT UNSIGNED)",
		&[],
	)
	.await
	.expect("the table is created");
}

#[tokio::test]
async fn text_written_to_a_typed_column_is_read_as_its_type() {
	let ds = datastore().await;
	table(&ds).await;
	mysql(
		&ds,
		"INSERT INTO tw (id, d, t, dt, b, n, u) VALUES \
		 (1, '2025-01-01 10:20:30.123', '2025-01-01 10:20:30.123', '2025-01-02', 1, '12.5', '8')",
		&[],
	)
	.await
	.expect("the row is written");
	assert_eq!(
		mysql(&ds, "SELECT CAST(d AS CHAR) AS d, dt, b FROM tw WHERE id = 1", &[]).await.as_deref(),
		Ok("[{ b: true, d: '2025-01-01T10:20:30.123', dt: pd'2025-01-02' }]")
	);
}

#[tokio::test]
async fn text_given_as_a_parameter_is_read_as_the_column_type() {
	let ds = datastore().await;
	table(&ds).await;
	let params = [
		int(2),
		Value::String("2025-03-04 05:06:07.089".to_owned()),
		Value::String("2025-03-04".to_owned()),
		int(0),
		Value::String("12.5".to_owned()),
		Value::String("9".to_owned()),
	];
	mysql(&ds, "INSERT INTO tw (id, d, dt, b, n, u) VALUES (?, ?, ?, ?, ?, ?)", &params)
		.await
		.expect("the row is written");
	let row =
		mysql(&ds, "SELECT b, n, u FROM tw WHERE id = 2", &[]).await.expect("the row is read");
	assert!(row.contains("b: false"), "{row}");
	assert!(row.contains("n: 12.5"), "{row}");
	assert!(row.contains("u: 9"), "{row}");
	let params = [Value::String("2026-01-02 03:04:05".to_owned()), int(1), int(2)];
	mysql(&ds, "UPDATE tw SET d = ?, b = ? WHERE id = ?", &params)
		.await
		.expect("the row is updated");
	assert_eq!(
		mysql(&ds, "SELECT CAST(d AS CHAR) AS d, b FROM tw WHERE id = 2", &[]).await.as_deref(),
		Ok("[{ b: true, d: '2026-01-02T03:04:05' }]")
	);
}

#[tokio::test]
async fn a_number_that_is_neither_zero_nor_one_is_not_written_to_a_boolean_column() {
	let ds = datastore().await;
	table(&ds).await;
	let error = mysql(&ds, "INSERT INTO tw (id, b) VALUES (3, 2)", &[])
		.await
		.expect_err("a boolean holds no 2");
	assert!(error.contains("bool"), "{error}");
}

#[tokio::test]
async fn text_and_digits_written_to_a_time_column_are_read_as_the_time_they_spell() {
	let ds = datastore().await;
	mysql(&ds, "CREATE TABLE tt (id INT PRIMARY KEY, t TIME)", &[])
		.await
		.expect("the table is created");
	for (id, value) in
		[(1, "'14:37:36'"), (2, "'-838:59:59'"), (3, "'1 02:03:04'"), (4, "'2:3'"), (5, "123456")]
	{
		mysql(&ds, &format!("INSERT INTO tt (id, t) VALUES ({id}, {value})"), &[])
			.await
			.unwrap_or_else(|error| panic!("{value}: {error}"));
	}
	mysql(&ds, "INSERT INTO tt (id, t) VALUES (6, ?)", &[Value::String("10:30:45".to_owned())])
		.await
		.expect("a text parameter is written");
	mysql(&ds, "UPDATE tt SET t = '01:02:03' WHERE id = 1", &[])
		.await
		.expect("an update is written");
	assert_eq!(
		mysql(&ds, "SELECT CAST(t AS CHAR) AS t FROM tt ORDER BY id", &[]).await.as_deref(),
		Ok(
			"[{ t: 'PT1H2M3S' }, { t: 'PT-838H-59M-59S' }, { t: 'P1DT2H3M4S' }, { t: 'PT2H3M' }, { t: 'PT12H34M56S' }, { t: 'PT10H30M45S' }]"
		)
	);
	// Text that is no time is refused, as is a number that is none.
	for value in ["'abc'", "'12:61:00'", "123465"] {
		assert!(
			mysql(&ds, &format!("INSERT INTO tt (id, t) VALUES (9, {value})"), &[]).await.is_err(),
			"{value}"
		);
	}
}
