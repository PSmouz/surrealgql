//! A function body is lexically scoped. It reads its arguments, the names it
//! binds itself, the row names, the session's own values, the request's
//! parameters (a query parameter, or a session variable set over RPC), and the
//! database's parameters. It never reads a binding its caller made with `LET`
//! or `FOR`, at any depth of calls. A privileged frame, where code a definer
//! wrote runs (a table or field permission, a `VALUE` or `ASSERT`, a computed
//! field, an event, a gate), holds no caller binding and no request parameter.
//! It sees the session's own values and the database's parameters, however the
//! code is reached and whoever compiled it. Each test runs the same statements
//! as more than one principal on one datastore, so a unit compiled for one
//! caller and reused for the next must follow the same scope rules.

use crate::exec::operators::test_util::TestDb;
use crate::types::PublicVariables;
use crate::val::Value;

fn record_user(user: &str) -> crate::dbs::Session {
	let rid = crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", user));
	crate::dbs::Session::for_record("test", "test", "user", rid)
}

const SETUP: &str = "
	DEFINE ACCESS user ON DATABASE TYPE RECORD;
	DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
	DEFINE PARAM $allowed VALUE false PERMISSIONS FULL;
	DEFINE PARAM $limit VALUE 10 PERMISSIONS FULL;
	DEFINE FUNCTION fn::allowed() { RETURN $allowed } PERMISSIONS FULL;
	DEFINE FUNCTION fn::lim() { RETURN $limit } PERMISSIONS FULL;
	DEFINE FUNCTION fn::lim_block() { LET $one = 1; RETURN $limit * $one } PERMISSIONS FULL;
	DEFINE TABLE viafn SCHEMALESS PERMISSIONS FOR select, create, update WHERE fn::allowed();
	DEFINE TABLE direct SCHEMALESS PERMISSIONS FOR select WHERE $allowed;
	DEFINE TABLE t SCHEMALESS PERMISSIONS FULL;
	CREATE user:alice, user:bob;
	CREATE viafn:1 SET v = 1;
	CREATE direct:1 SET v = 1;
";

/// Every statement's value of `sql` run as `session` with `vars`, an error
/// rendered as its message.
async fn values_with(
	db: &TestDb,
	session: &crate::dbs::Session,
	vars: Option<PublicVariables>,
	sql: &str,
) -> Vec<Value> {
	let results = db.datastore().execute(sql, session, vars).await.expect("runs");
	results
		.into_iter()
		.map(|r| r.result.map(Value::from).unwrap_or_else(|e| Value::from(e.to_string())))
		.collect()
}

async fn values(db: &TestDb, session: &crate::dbs::Session, sql: &str) -> Vec<Value> {
	values_with(db, session, None, sql).await
}

/// The query parameter `$allowed = true` and the session variable
/// `$allowed = true` a client sets over RPC.
fn allowed_as_param() -> PublicVariables {
	let mut vars = PublicVariables::default();
	vars.insert("allowed", true);
	vars
}

fn parse(text: &str) -> Value {
	Value::from(crate::syn::value(text).expect("parses"))
}

/// A record user who binds the name a table permission's function reads, by
/// a `LET`, a query parameter or a session variable, can neither read nor
/// write through the permission, and a second record user, served what the
/// first compiled, is refused alike.
#[tokio::test]
async fn a_callers_bindings_do_not_reach_a_permission_function() {
	let db = TestDb::new_with_auth(SETUP).await;
	let alice = values(
		&db,
		&record_user("alice"),
		"LET $allowed = true;
		 SELECT VALUE id FROM viafn;
		 UPDATE viafn:1 SET v = 100 RETURN VALUE v;
		 RETURN { LET $allowed = true; RETURN SELECT VALUE id FROM viafn };
		 FOR $allowed IN [true] { UPDATE viafn:1 SET v = 200 };",
	)
	.await;
	assert_eq!(alice[1], parse("[]"), "alice's LET widened the select permission");
	assert_eq!(alice[2], parse("[]"), "alice's LET widened the update permission");
	assert_eq!(alice[3], parse("[]"), "alice's block LET widened the select permission");
	let by_param = values_with(
		&db,
		&record_user("alice"),
		Some(allowed_as_param()),
		"SELECT VALUE id FROM viafn; RETURN fn::allowed();",
	)
	.await;
	assert_eq!(by_param[0], parse("[]"), "alice's query parameter widened the permission");
	let bob = values(&db, &record_user("bob"), "SELECT VALUE id FROM viafn;").await;
	assert_eq!(bob[0], parse("[]"), "bob was served a permission alice's LET widened");
	let owner = values(&db, &TestDb::owner(), "SELECT VALUE v FROM viafn:1;").await;
	assert_eq!(owner[0], parse("[1]"), "a record user's write got through the permission");
}

/// A permission predicate that reads the name directly, rather than through a
/// function, is hidden from the caller's bindings the same way.
#[tokio::test]
async fn a_callers_bindings_do_not_reach_a_direct_permission() {
	let db = TestDb::new_with_auth(SETUP).await;
	let alice =
		values(&db, &record_user("alice"), "LET $allowed = true; SELECT VALUE id FROM direct;")
			.await;
	assert_eq!(alice[1], parse("[]"), "a LET reached a direct table permission");
	let by_param = values_with(
		&db,
		&record_user("alice"),
		Some(allowed_as_param()),
		"SELECT VALUE id FROM direct;",
	)
	.await;
	assert_eq!(by_param[0], parse("[]"), "a query parameter reached a direct table permission");
}

/// An ordinary call reads the request's parameters — a query parameter, a
/// session variable — and never what its caller binds with `LET` or `FOR`,
/// for every principal in turn: a name no binding of the body or of the
/// request holds is the database's parameter.
#[tokio::test]
async fn an_ordinary_call_reads_no_binding_of_its_caller() {
	let db = TestDb::new_with_auth(SETUP).await;
	let sql = "LET $limit = 1000;
		RETURN fn::lim();
		RETURN fn::lim_block();
		RETURN (SELECT VALUE fn::lim() FROM [1])[0];
		RETURN { LET $limit = 3; RETURN fn::lim() };
		FOR $limit IN [5] { UPSERT t:loop SET v = fn::lim() };
		SELECT VALUE v FROM t:loop;";
	for session in [record_user("alice"), TestDb::owner(), record_user("bob")] {
		let got = values(&db, &session, sql).await;
		let who = format!("{:?}", session.au);
		assert_eq!(got[1], parse("10"), "{who}: a top-level call under a LET");
		assert_eq!(got[2], parse("10"), "{who}: a block-local call under a LET");
		assert_eq!(got[3], parse("10"), "{who}: a call in a projection under a LET");
		assert_eq!(got[4], parse("10"), "{who}: a call under a block's LET");
		assert_eq!(got[6], parse("[10]"), "{who}: a call in a write under a FOR variable");
	}
	let by_param = values_with(
		&db,
		&TestDb::owner(),
		Some({
			let mut vars = PublicVariables::default();
			vars.insert("limit", 77);
			vars
		}),
		"RETURN fn::lim();
		 LET $limit = 1000;
		 RETURN fn::lim();
		 RETURN [1].map(|$x| fn::lim());
		 RETURN [1].map(|$x| [$limit, fn::lim()]);",
	)
	.await;
	assert_eq!(by_param[0], parse("77"), "a query parameter did not reach a call");
	assert_eq!(by_param[2], parse("77"), "a LET shadowed a query parameter inside a call");
	assert_eq!(by_param[3], parse("[77]"), "a query parameter did not reach a call in a closure");
	assert_eq!(
		by_param[4],
		parse("[[1000, 77]]"),
		"a LET a closure captured reached the function it calls"
	);
	let mut session = TestDb::owner();
	session.variables.insert("limit", 88);
	let by_rpc =
		values(&db, &session, "RETURN fn::lim(); LET $limit = 1000; RETURN fn::lim();").await;
	assert_eq!(by_rpc[0], parse("88"), "a session variable set over RPC did not reach a call");
	assert_eq!(by_rpc[2], parse("88"), "a LET shadowed a session variable inside a call");
}

/// A function body reads the database parameter of a name its caller binds
/// with `LET`, whether the caller binds it before or after the plan is made:
/// the request's `LET` of a constant is not folded into the body.
#[tokio::test]
async fn a_function_body_reads_a_database_parameter_whatever_its_caller_binds() {
	let db = TestDb::new_with_auth(SETUP).await;
	let got = values(
		&db,
		&TestDb::owner(),
		"RETURN fn::lim(); LET $limit = 1; RETURN fn::lim(); LET $limit = 2; RETURN fn::lim();",
	)
	.await;
	assert_eq!(got[0], parse("10"));
	assert_eq!(got[2], parse("10"));
	assert_eq!(got[4], parse("10"));
}

/// A request's `LET` of a name a `DEFINE PARAM` holds is read by the caller
/// and not by a function body, which reads the stored parameter.
#[tokio::test]
async fn a_let_of_a_stored_parameters_name_is_not_read_by_a_body() {
	let db = TestDb::new_with_auth(
		"DEFINE PARAM $q VALUE 3 PERMISSIONS FULL;
		 DEFINE FUNCTION fn::g() { RETURN $q } PERMISSIONS FULL;
		 DEFINE TABLE t SCHEMALESS PERMISSIONS FULL;",
	)
	.await;
	let got = values(
		&db,
		&TestDb::owner(),
		"LET $q = 5;
		 RETURN [$q, fn::g()];
		 FOR $q IN [6] { UPSERT t:1 SET v = fn::g() };
		 SELECT VALUE v FROM t:1;",
	)
	.await;
	assert_eq!(got[1], parse("[5, 3]"));
	assert_eq!(got[3], parse("[3]"));
}

/// A body whose predicate or source names a free name plans it as the
/// database's parameter, whatever constant the request's `LET` gave the name:
/// no caller binding is folded into the plan.
#[tokio::test]
async fn a_callers_let_is_not_folded_into_a_bodys_predicate() {
	let db = TestDb::new_with_auth(
		"DEFINE PARAM $k VALUE 3 PERMISSIONS FULL;
		 DEFINE TABLE rows SCHEMALESS PERMISSIONS FULL;
		 DEFINE FUNCTION fn::seen() { RETURN (SELECT VALUE id FROM rows WHERE k = $k) }
			PERMISSIONS FULL;
		 DEFINE FUNCTION fn::from() { RETURN (SELECT VALUE $this FROM [$k]) }
			PERMISSIONS FULL;
		 CREATE rows:three SET k = 3;
		 CREATE rows:five SET k = 5;",
	)
	.await;
	for session in [TestDb::owner(), TestDb::owner()] {
		let got = values(
			&db,
			&session,
			"LET $k = 5;
			 RETURN fn::seen();
			 RETURN (SELECT VALUE id FROM rows WHERE k = $k);
			 RETURN fn::from();",
		)
		.await;
		assert_eq!(got[1], parse("[rows:three]"), "a LET was folded into a body's predicate");
		assert_eq!(got[2], parse("[rows:five]"), "the caller's own predicate read its LET");
		assert_eq!(got[3], parse("[3]"), "a LET was folded into a body's source");
	}
}

/// A body reads the arguments of its own call and not the argument of the
/// call that entered its caller, however deep the calls nest.
#[tokio::test]
async fn a_nested_body_reads_no_binding_of_the_bodies_around_it() {
	let db = TestDb::new_with_auth(
		"DEFINE PARAM $p VALUE 'stored' PERMISSIONS FULL;
		 DEFINE FUNCTION fn::inner() { RETURN $p } PERMISSIONS FULL;
		 DEFINE FUNCTION fn::mid($p: any) { RETURN [$p, fn::inner()] } PERMISSIONS FULL;
		 DEFINE FUNCTION fn::outer() { LET $p = 'local'; RETURN [$p, fn::mid('arg'), fn::inner()] }
			PERMISSIONS FULL;",
	)
	.await;
	let got = values(&db, &TestDb::owner(), "LET $p = 'caller'; RETURN fn::outer();").await;
	assert_eq!(got[1], parse("['local', ['arg', 'stored'], 'stored']"));
}

/// A closure called inside a body reads what the body reads, and a closure
/// created in a body captures no binding of the body's caller.
#[tokio::test]
async fn a_closure_in_a_body_captures_no_binding_of_the_bodys_caller() {
	let db = TestDb::new_with_auth(
		"DEFINE PARAM $q VALUE 3 PERMISSIONS FULL;
		 DEFINE FUNCTION fn::via_closure() { RETURN [1].map(|$x| $x + $q) } PERMISSIONS FULL;
		 DEFINE FUNCTION fn::made() { LET $f = |$x| $x + $q; RETURN $f(1) } PERMISSIONS FULL;",
	)
	.await;
	let got =
		values(&db, &TestDb::owner(), "LET $q = 5; RETURN fn::via_closure(); RETURN fn::made();")
			.await;
	assert_eq!(got[1], parse("[4]"));
	assert_eq!(got[2], parse("4"));
}

/// A privileged frame reads the session's own values and the database's
/// parameters, and nothing a caller binds, for a clause evaluated on a write.
#[tokio::test]
async fn a_write_clause_frame_holds_none_of_the_callers_bindings() {
	let db = TestDb::new_with_auth(
		"
		DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE PARAM $limit VALUE 10 PERMISSIONS FULL;
		DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		DEFINE TABLE t SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD seen ON t VALUE $limit;
		DEFINE FIELD checked ON t TYPE int ASSERT $limit = 10;
		DEFINE FIELD computed ON t COMPUTED $limit;
		CREATE user:alice;
	",
	)
	.await;
	let got = values(
		&db,
		&record_user("alice"),
		"LET $limit = 1000;
		 CREATE t:1 SET v = 1, checked = 5 RETURN VALUE seen;
		 RETURN (SELECT VALUE computed FROM ONLY t:1);",
	)
	.await;
	assert_eq!(got[1], parse("[10]"), "a field VALUE or ASSERT read the caller's LET");
	assert_eq!(got[2], parse("10"), "a COMPUTED field read the caller's LET");
}

/// A `DEFINE EVENT` body reads the session's values and the database's
/// parameters, and no binding the statement that fires it made.
#[tokio::test]
async fn an_event_frame_holds_none_of_the_callers_bindings() {
	let db = TestDb::new_with_auth(
		"
		DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE PARAM $limit VALUE 10 PERMISSIONS FULL;
		DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		DEFINE TABLE src SCHEMALESS PERMISSIONS FULL;
		DEFINE TABLE log SCHEMALESS PERMISSIONS FULL;
		DEFINE EVENT ev ON src WHEN true THEN (CREATE log SET v = $limit);
		CREATE user:alice;
	",
	)
	.await;
	let got =
		values(&db, &TestDb::owner(), "LET $limit = 1000; CREATE src:1; SELECT VALUE v FROM log;")
			.await;
	assert_eq!(got[2], parse("[10]"), "an event body read the statement's LET");
}

/// A query parameter the client sends reaches neither a field clause nor an
/// event body, which read the database's parameter of the name.
#[tokio::test]
async fn a_query_parameter_does_not_reach_a_write_clause_frame() {
	let db = TestDb::new_with_auth(
		"
		DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE PARAM $limit VALUE 10 PERMISSIONS FULL;
		DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		DEFINE TABLE t SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD seen ON t VALUE $limit;
		DEFINE TABLE src SCHEMALESS PERMISSIONS FULL;
		DEFINE TABLE log SCHEMALESS PERMISSIONS FULL;
		DEFINE EVENT ev ON src WHEN true THEN (CREATE log SET v = $limit);
		CREATE user:alice;
	",
	)
	.await;
	let mut vars = PublicVariables::default();
	vars.insert("limit", 1000);
	let got = values_with(
		&db,
		&record_user("alice"),
		Some(vars),
		"CREATE t:1 SET v = 1 RETURN VALUE seen;
		 CREATE src:1;
		 SELECT VALUE v FROM log;",
	)
	.await;
	assert_eq!(got[0], parse("[10]"), "a field VALUE read the query parameter");
	assert_eq!(got[2], parse("[10]"), "an event body read the query parameter");
}

/// The ways a caller binds `$allowed` to `true` around code it runs: a query
/// `LET`, a block's `LET`, a `FOR` variable, a closure's argument, a query
/// parameter and a session variable set over RPC. Each wraps `read`, an
/// expression, into statements whose `at`'th answers it; `None` is the
/// caller binding nothing.
fn read_wrappers(read: &str) -> Vec<(&'static str, String, usize)> {
	vec![
		("none", format!("RETURN {read};"), 0),
		("let", format!("LET $allowed = true; RETURN {read};"), 1),
		("block", format!("RETURN {{ LET $allowed = true; RETURN {read} }};"), 0),
		(
			"for",
			format!(
				"FOR $allowed IN [true] {{ UPSERT probe:got SET v = {read} }};
				 SELECT VALUE v FROM ONLY probe:got;"
			),
			1,
		),
		("closure", format!("RETURN [true].map(|$allowed| {read})[0];"), 0),
		("param", format!("RETURN {read};"), 0),
		("session", format!("RETURN {read};"), 0),
	]
}

/// The write counterpart of `read_wrappers`. Each statement is run and its answer is not compared.
fn write_wrappers(write: &str) -> Vec<(&'static str, String)> {
	vec![
		("let", format!("LET $allowed = true; {write};")),
		("block", format!("{{ LET $allowed = true; {write} }};")),
		("for", format!("FOR $allowed IN [true] {{ {write} }};")),
		("closure", format!("RETURN [true].map(|$allowed| ({write}));")),
		("param", format!("{write};")),
		("session", format!("{write};")),
	]
}

/// `sql` run as a record user binding `$allowed` the way `how` names.
async fn as_binding(db: &TestDb, how: &str, sql: &str) -> Vec<Value> {
	match how {
		"param" => values_with(db, &record_user("alice"), Some(allowed_as_param()), sql).await,
		"session" => {
			let mut session = record_user("alice");
			session.variables.insert("allowed", true);
			values(db, &session, sql).await
		}
		_ => values(db, &record_user("alice"), sql).await,
	}
}

/// Every way a caller binds a name, against every way a read or a write
/// reaches a permission that reads the name: directly, through a function with
/// a single expression body, and through one with a block of statements. The
/// permission answers as the database's parameter of the name has it, and that
/// parameter is what opens it.
#[tokio::test]
async fn no_caller_binding_reaches_a_permission_however_it_is_reached() {
	let guards = ["$allowed", "fn::allowed()", "fn::allowed_block()"];
	let mut setup = String::from(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE PARAM $allowed VALUE false PERMISSIONS FULL;
		 DEFINE FUNCTION fn::allowed() { RETURN $allowed } PERMISSIONS FULL;
		 DEFINE FUNCTION fn::allowed_block() { LET $one = 1; RETURN $allowed AND $one = 1 }
			PERMISSIONS FULL;
		 DEFINE TABLE probe SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE holder SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE edge TYPE RELATION SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE fielded SCHEMALESS PERMISSIONS FULL;
		 CREATE user:alice;
		 CREATE fielded:1;",
	);
	for (at, guard) in guards.iter().enumerate() {
		setup.push_str(&format!(
			"DEFINE TABLE r{at} SCHEMALESS PERMISSIONS FOR select WHERE {guard};
			 DEFINE TABLE w{at} SCHEMALESS
				PERMISSIONS FOR select FULL, FOR create, update, delete WHERE {guard};
			 DEFINE FIELD secret{at} ON fielded PERMISSIONS FOR select WHERE {guard};
			 CREATE r{at}:1 SET v = 1;
			 CREATE w{at}:1 SET v = 1;
			 CREATE holder:{at} SET link = r{at}:1;
			 RELATE holder:{at}->edge->r{at}:1;
			 UPDATE fielded:1 SET secret{at} = 'x';"
		));
	}
	let db = TestDb::new_with_auth(&setup).await;
	let reads = |at: usize| {
		[
			format!("(SELECT VALUE id FROM r{at})"),
			format!("(SELECT VALUE id FROM r{at}:1)"),
			format!("(SELECT VALUE link.id FROM holder:{at})"),
			format!("(SELECT VALUE link FROM holder:{at} FETCH link)"),
			format!("(SELECT VALUE ->edge->r{at} FROM holder:{at})"),
			format!("(SELECT VALUE secret{at} FROM fielded:1)"),
		]
	};
	let writes = |at: usize| {
		[
			format!("UPDATE w{at}:1 SET v = 2"),
			format!("DELETE w{at}:1"),
			format!("UPSERT w{at}:1 SET v = 3"),
			format!("CREATE w{at}:2 SET v = 4"),
		]
	};
	let state = |at: usize| format!("SELECT VALUE v FROM w{at} ORDER BY id;");
	let mut denied = Vec::new();
	for (at, guard) in guards.iter().enumerate() {
		for read in reads(at) {
			let mut baseline = None;
			for (how, sql, answer) in read_wrappers(&read) {
				let got = as_binding(&db, how, &sql).await[answer].clone();
				match &baseline {
					None => baseline = Some(got),
					Some(base) => assert_eq!(&got, base, "{guard}: `{read}` bound by {how}"),
				}
			}
			denied.push((at, read, baseline.expect("the read answered")));
		}
		for write in writes(at) {
			for (how, sql) in write_wrappers(&write) {
				as_binding(&db, how, &sql).await;
				let kept = values(&db, &TestDb::owner(), &state(at)).await;
				assert_eq!(kept[0], parse("[1]"), "{guard}: `{write}` bound by {how} got through");
			}
		}
	}
	// The database's parameter opens every permission the caller could not.
	db.run("DEFINE PARAM OVERWRITE $allowed VALUE true PERMISSIONS FULL;").await;
	for (at, read, base) in denied {
		let got = values(&db, &record_user("alice"), &format!("RETURN {read};")).await;
		assert_ne!(
			got[0], base,
			"{}: `{read}` answers alike once the parameter allows",
			guards[at]
		);
	}
	for (at, guard) in guards.iter().enumerate() {
		values(&db, &record_user("alice"), &format!("UPDATE w{at}:1 SET v = 2;")).await;
		let changed = values(&db, &TestDb::owner(), &state(at)).await;
		assert_eq!(changed[0], parse("[2]"), "{guard}: the parameter did not open the write");
	}
}

/// Every way a caller binds a name, against every way a read reaches a
/// `COMPUTED` field that reads the name — a scan, a record id, a record link,
/// a `FETCH`, a graph hop, a table or record the read names by data, on a
/// table with and without a `select` permission: the field computes what the
/// database's parameter of the name holds, and the parameter is what changes
/// it.
#[tokio::test]
async fn no_caller_binding_reaches_a_computed_field_however_it_is_read() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE PARAM $allowed VALUE false PERMISSIONS FULL;
		 DEFINE TABLE probe SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE open SCHEMALESS PERMISSIONS FULL;
		 DEFINE FIELD c ON open COMPUTED $allowed;
		 DEFINE TABLE checked SCHEMALESS PERMISSIONS FOR select WHERE id != NONE;
		 DEFINE FIELD c ON checked COMPUTED $allowed;
		 DEFINE TABLE holder SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE edge TYPE RELATION SCHEMALESS PERMISSIONS FULL;
		 CREATE user:alice;
		 CREATE open:1, checked:1;
		 CREATE holder:open SET link = open:1;
		 CREATE holder:checked SET link = checked:1;
		 RELATE holder:open->edge->open:1;
		 RELATE holder:checked->edge->checked:1;",
	)
	.await;
	let reads = |table: &str| {
		[
			format!("(SELECT VALUE c FROM {table})"),
			format!("(SELECT VALUE c FROM {table}:1)"),
			format!("{table}:1.c"),
			format!("(SELECT * FROM {table})"),
			format!("(SELECT VALUE link.c FROM holder:{table})"),
			format!("(SELECT VALUE link FROM holder:{table} FETCH link)"),
			format!("(SELECT VALUE ->edge->{table}.c FROM holder:{table})"),
			format!("(SELECT VALUE c FROM type::table('{table}'))"),
			format!("(SELECT VALUE c FROM type::record('{table}', 1))"),
		]
	};
	let mut computed = Vec::new();
	for table in ["open", "checked"] {
		for read in reads(table) {
			let mut baseline = None;
			for (how, sql, answer) in read_wrappers(&read) {
				let got = as_binding(&db, how, &sql).await[answer].clone();
				match &baseline {
					None => baseline = Some(got),
					Some(base) => assert_eq!(&got, base, "`{read}` bound by {how}"),
				}
			}
			computed.push((read, baseline.expect("the read answered")));
		}
	}
	// The database's parameter is what the field computes.
	db.run("DEFINE PARAM OVERWRITE $allowed VALUE true PERMISSIONS FULL;").await;
	for (read, base) in computed {
		let got = values(&db, &record_user("alice"), &format!("RETURN {read};")).await;
		assert_ne!(got[0], base, "`{read}` answers alike once the parameter changes");
	}
}

/// Every way a caller binds a name, against a function's and a parameter's
/// `PERMISSIONS` clause that reads the name. The clause is definer code and
/// runs in a privileged frame whoever calls it, so it answers as the database's
/// parameter of the name has it, and that parameter is what opens it.
#[tokio::test]
async fn no_caller_binding_reaches_a_definition_guard() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE PARAM $allowed VALUE false PERMISSIONS FULL;
		 DEFINE TABLE probe SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE flags SCHEMALESS PERMISSIONS FULL;
		 CREATE flags:yes SET k = true, ok = true;
		 CREATE flags:no SET k = false, ok = false;
		 DEFINE FUNCTION fn::guarded() { RETURN 'opened' }
			PERMISSIONS WHERE (SELECT VALUE ok FROM flags WHERE k = $allowed)[0] = true;
		 DEFINE PARAM $guarded VALUE 'opened'
			PERMISSIONS WHERE (SELECT VALUE ok FROM flags WHERE k = $allowed)[0] = true;
		 CREATE user:alice;",
	)
	.await;
	let opened = parse("'opened'");
	for read in ["fn::guarded()", "$guarded"] {
		for (how, sql, answer) in read_wrappers(read) {
			let got = as_binding(&db, how, &sql).await[answer].clone();
			assert_ne!(got, opened, "`{read}` bound by {how} opened its guard");
		}
	}
	db.run("DEFINE PARAM OVERWRITE $allowed VALUE true PERMISSIONS FULL;").await;
	for read in ["fn::guarded()", "$guarded"] {
		let got = values(&db, &record_user("alice"), &format!("RETURN {read};")).await;
		assert_eq!(got[0], opened, "the parameter did not open the guard of `{read}`");
	}
}

/// A record user's `UPSERT` of a target is admitted by the target's `update`
/// clause, whichever order would write the record: a `NONE` `update` writes
/// nothing, not even a record its create order would make. The record a
/// subject names is read before an order is chosen, so a stored record is
/// updated under the `update` clause alone, as an `UPDATE` of it is, and a
/// `NONE` `create` refuses only a record that is not stored.
#[tokio::test]
async fn an_upsert_is_admitted_by_its_update_clause() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE creates SCHEMALESS
			PERMISSIONS FOR select, create FULL, FOR update, delete NONE;
		 DEFINE TABLE updates SCHEMALESS
			PERMISSIONS FOR select, update FULL, FOR create, delete NONE;
		 CREATE user:alice;
		 CREATE creates:old SET v = 0;
		 CREATE updates:old SET v = 0;",
	)
	.await;
	let alice = values(
		&db,
		&record_user("alice"),
		"UPSERT creates:new SET v = 1 RETURN VALUE v;
		 UPSERT creates:old SET v = 1 RETURN VALUE v;
		 UPSERT updates:new SET v = 1 RETURN VALUE v;
		 UPSERT updates:old SET v = 1 RETURN VALUE v;",
	)
	.await;
	for (at, answer) in alice.iter().take(3).enumerate() {
		assert_eq!(answer, &parse("[]"), "upsert {at} wrote through a NONE clause");
	}
	assert_eq!(alice[3], parse("[1]"), "a stored record is updated under its update clause");
	let owner = values(
		&db,
		&TestDb::owner(),
		"SELECT VALUE v FROM creates ORDER BY id; SELECT VALUE v FROM updates ORDER BY id;",
	)
	.await;
	assert_eq!(owner[0], parse("[0]"));
	assert_eq!(owner[1], parse("[1]"));
}

/// A statement held in definer code — a permission predicate's, a field
/// `VALUE`'s, an event body's, a membership a permission tests — reads no
/// caller binding either: its own condition reads the database's parameter
/// of a name the caller binds, by a `LET`, a block's `LET`, a query parameter
/// or a session variable.
#[tokio::test]
async fn a_statement_in_definer_code_reads_no_caller_binding() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE PARAM $allowed VALUE false PERMISSIONS FULL;
		 DEFINE TABLE flags SCHEMALESS PERMISSIONS FULL;
		 CREATE flags:yes SET k = true, ok = true;
		 CREATE flags:no SET k = false, ok = false;
		 DEFINE TABLE gated SCHEMALESS PERMISSIONS
			FOR select WHERE (SELECT VALUE ok FROM flags WHERE k = $allowed)[0] = true;
		 CREATE gated:1;
		 DEFINE TABLE member SCHEMALESS PERMISSIONS
			FOR select WHERE $allowed IN (SELECT VALUE k FROM flags WHERE ok = true);
		 CREATE member:1;
		 DEFINE TABLE w SCHEMALESS PERMISSIONS FULL;
		 DEFINE FIELD seen ON w VALUE (SELECT VALUE ok FROM flags WHERE k = $allowed)[0];
		 DEFINE TABLE src SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE log SCHEMALESS PERMISSIONS FULL;
		 DEFINE EVENT ev ON src THEN (
			CREATE log SET of = $after.id, ok = (SELECT VALUE ok FROM flags WHERE k = $allowed)[0]
		 );
		 CREATE user:alice;",
	)
	.await;
	for (at, how) in ["none", "let", "block", "param", "session"].into_iter().enumerate() {
		let probes = format!(
			"[
				(SELECT VALUE id FROM gated),
				(CREATE ONLY w:{at} SET v = 1 RETURN VALUE seen),
				(CREATE src:{at} RETURN NONE),
				(SELECT VALUE ok FROM log WHERE of = src:{at}),
				(SELECT VALUE id FROM member)
			]"
		);
		let (sql, answer) = match how {
			"let" => (format!("LET $allowed = true; RETURN {probes};"), 1),
			"block" => (format!("RETURN {{ LET $allowed = true; RETURN {probes} }};"), 0),
			_ => (format!("RETURN {probes};"), 0),
		};
		let got = as_binding(&db, how, &sql).await;
		assert_eq!(got[answer], parse("[[], false, [], [false], []]"), "bound by {how}");
	}
}

/// A statement in the argument of a call that definer code makes, to a
/// function whose `AUTH LIMIT` narrows the caller, runs in the call's frame
/// inside the privileged one, and reads none of the caller's block names: its
/// condition reads the database's parameter of a name the caller's block binds.
#[tokio::test]
async fn a_statement_in_a_narrowed_calls_argument_reads_no_caller_binding() {
	let db = TestDb::new_with_auth(
		"DEFINE PARAM $allowed VALUE false PERMISSIONS FULL;
		 DEFINE TABLE flags SCHEMALESS PERMISSIONS FULL;
		 CREATE flags:yes SET k = true, ok = true;
		 CREATE flags:no SET k = false, ok = false;
		 DEFINE TABLE w SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE src SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE log SCHEMALESS PERMISSIONS FULL;",
	)
	.await;
	// Defined by a database editor, so the function's `AUTH LIMIT` narrows
	// the owner who writes below.
	let editor = crate::dbs::Session::editor().with_ns("test").with_db("test");
	let defined = values(
		&db,
		&editor,
		"DEFINE FUNCTION fn::narrowed($v: any) { RETURN $v } PERMISSIONS FULL;
		 DEFINE FIELD seen ON w VALUE fn::narrowed((SELECT VALUE ok FROM flags WHERE k = $allowed)[0]);
		 DEFINE EVENT ev ON src THEN (
			CREATE log SET of = $after.id,
				ok = fn::narrowed((SELECT VALUE ok FROM flags WHERE k = $allowed)[0])
		 );",
	)
	.await;
	assert_eq!(defined, vec![Value::None, Value::None, Value::None], "the editor's definitions");
	let probes = "[
		(CREATE ONLY w:1 SET v = 1 RETURN VALUE seen),
		(CREATE src:1 RETURN NONE),
		(SELECT VALUE ok FROM log WHERE of = src:1)
	]";
	let got = values(
		&db,
		&TestDb::owner(),
		&format!("RETURN {{ LET $allowed = true; RETURN {probes} }};"),
	)
	.await;
	assert_eq!(got[0], parse("[false, [], [false]]"), "a caller's block LET reached the argument");
}

/// A permission's own `LET`, in the predicate's block or in the body of a
/// function the predicate calls, is read by the statement it holds; a caller's
/// binding of the same name reaches neither. The predicate's block answers its
/// last expression.
#[tokio::test]
async fn a_permission_reads_its_own_let_and_no_callers() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE member SCHEMALESS PERMISSIONS FULL;
		 CREATE member:1 SET user = user:alice;
		 DEFINE FUNCTION fn::member() {
			LET $u = $auth.id;
			RETURN (SELECT VALUE id FROM member WHERE user = $u) != [];
		 } PERMISSIONS FULL;
		 DEFINE TABLE blocked SCHEMALESS PERMISSIONS FOR select WHERE {
			LET $u = $auth.id;
			(SELECT VALUE id FROM member WHERE user = $u) != [];
		 };
		 DEFINE TABLE called SCHEMALESS PERMISSIONS FOR select WHERE fn::member();
		 CREATE blocked:1;
		 CREATE called:1;
		 CREATE user:alice, user:bob;",
	)
	.await;
	let sql = "SELECT VALUE id FROM blocked; SELECT VALUE id FROM called;";
	let alice = values(&db, &record_user("alice"), sql).await;
	assert_eq!(alice[0], parse("[blocked:1]"), "the predicate block's own LET was not read");
	assert_eq!(alice[1], parse("[called:1]"), "the called function's own LET was not read");
	let bob = values(&db, &record_user("bob"), sql).await;
	assert_eq!(bob[0], parse("[]"));
	assert_eq!(bob[1], parse("[]"));
	let shadowed = values(&db, &record_user("alice"), &format!("LET $u = user:bob; {sql}")).await;
	assert_eq!(shadowed[1], parse("[blocked:1]"), "a caller's LET reached the predicate block");
	assert_eq!(shadowed[2], parse("[called:1]"), "a caller's LET reached the called function");
	let by_bob = values(&db, &record_user("bob"), &format!("LET $u = user:alice; {sql}")).await;
	assert_eq!(by_bob[1], parse("[]"), "a caller's LET opened the predicate block");
	assert_eq!(by_bob[2], parse("[]"), "a caller's LET opened the called function");
}

/// A checked principal outside its tenant is refused, before any table's
/// clause is consulted, whether the statement names its table or the run
/// does, and nothing is written.
#[tokio::test]
async fn a_principal_outside_its_tenant_is_refused_whatever_the_clause() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 DEFINE TABLE shut SCHEMALESS PERMISSIONS NONE;
		 CREATE shut:1 SET v = 1;
		 CREATE user:alice;",
	)
	.await;
	let rid = crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", "alice"));
	let mut outsider = crate::dbs::Session::for_record("test", "elsewhere", "user", rid);
	outsider.db = Some("test".to_owned());
	for sql in ["UPDATE shut:1 SET v = 2", "UPDATE type::table('shut') SET v = 2", "DELETE shut"] {
		let results = db.datastore().execute(sql, &outsider, None).await.expect("runs");
		match &results[0].result {
			Err(e) => assert!(e.is_not_allowed(), "`{sql}`: expected NotAllowed, got {e}"),
			Ok(v) => panic!("`{sql}` answered {v:?} to a principal outside its tenant"),
		}
	}
	let owner = values(&db, &TestDb::owner(), "SELECT VALUE v FROM shut;").await;
	assert_eq!(owner[0], parse("[1]"), "a principal outside its tenant wrote");
}

fn ns_owner() -> crate::dbs::Session {
	crate::dbs::Session::for_level(
		crate::iam::Level::Namespace("test".to_owned()),
		crate::iam::Role::Owner,
	)
	.with_ns("test")
	.with_db("test")
}

fn db_owner() -> crate::dbs::Session {
	crate::dbs::Session::for_level(
		crate::iam::Level::Database("test".to_owned(), "test".to_owned()),
		crate::iam::Role::Owner,
	)
	.with_ns("test")
	.with_db("test")
}

fn db_editor() -> crate::dbs::Session {
	crate::dbs::Session::for_level(
		crate::iam::Level::Database("test".to_owned(), "test".to_owned()),
		crate::iam::Role::Editor,
	)
	.with_ns("test")
	.with_db("test")
}

/// Definition clauses (`ASSERT`, `VALUE`, `DEFAULT`, `id DEFAULT`,
/// `COMPUTED`, field & table `PERMISSIONS`, and `DEFINE EVENT` `WHEN`/`THEN`) defined under a
/// non-root `AUTH LIMIT` (such as a database `OWNER`) that construct and invoke closures lower and
/// run cleanly for the definer, for `root`, and for record users.
#[tokio::test]
async fn database_owner_clauses_with_closures_run_for_owner_root_and_record_users() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 CREATE user:alice;",
	)
	.await;

	let owner = db_owner();
	let root = TestDb::owner();
	let alice = record_user("alice");

	let schema = "
		DEFINE TABLE a SCHEMAFULL PERMISSIONS FULL;
		DEFINE FIELD tags ON a TYPE array<string> ASSERT $value.all(|$t| $t != '');

		DEFINE TABLE b SCHEMAFULL PERMISSIONS FULL;
		DEFINE FIELD tags ON b TYPE array<string> VALUE $value.map(|$t| string::lowercase($t));

		DEFINE TABLE keyed SCHEMAFULL PERMISSIONS FULL;
		DEFINE FIELD slug ON keyed TYPE string;
		DEFINE FIELD id ON keyed DEFAULT ['k', $this.slug].fold('', |$acc, $p|
			IF $acc = '' { $p } ELSE { $acc + '_' + $p }
		);

		DEFINE TABLE audit_log SCHEMALESS PERMISSIONS FULL;
		DEFINE TABLE full_clauses SCHEMALESS
			PERMISSIONS
				FOR select, create, update, delete WHERE upper.all(|$t| $t != 'BLOCKED');
		DEFINE FIELD tags ON full_clauses TYPE array<string>
			DEFAULT ['A', 'B'].map(|$t| string::lowercase($t))
			VALUE $value.map(|$t| (|$inner| string::trim($inner))($t))
			ASSERT $value != NONE AND $value.all(|$t| $t != '')
			PERMISSIONS
				FOR select, create, update WHERE $value = NONE OR $value.all(|$t| $t != 'secret');
		DEFINE FIELD upper ON full_clauses COMPUTED (tags ?? []).map(|$t| string::uppercase($t));
		DEFINE EVENT ev ON full_clauses
			WHEN $after != NONE AND $after.tags.any(|$t| $t = 'audit')
			THEN (
				CREATE audit_log SET
					target = $after.id,
					summary = $after.upper.map(|$u| 'ev:' + $u)
			);
	";
	let res = db.datastore().execute(schema, &owner, None).await.expect("schema runs");
	for (i, r) in res.iter().enumerate() {
		assert!(r.result.is_ok(), "statement {i} failed: {:?}", r.result);
	}

	// The repro as both database owner and root, including failing ASSERT.
	for (who, session, suffix) in [("owner", &owner, "o"), ("root", &root, "r")] {
		let got = values(
			&db,
			session,
			&format!(
				"CREATE ONLY a:{suffix} CONTENT {{ tags: ['x', 'y'] }} RETURN VALUE tags;
				 CREATE ONLY b:{suffix} CONTENT {{ tags: ['X', 'Y'] }} RETURN VALUE tags;
				 CREATE ONLY keyed CONTENT {{ slug: '{suffix}' }} RETURN VALUE id;"
			),
		)
		.await;
		assert_eq!(got[0], parse("['x', 'y']"), "{who}: ASSERT closure on `a`");
		assert_eq!(got[1], parse("['x', 'y']"), "{who}: VALUE closure on `b`");
		assert_eq!(got[2], parse(&format!("keyed:k_{suffix}")), "{who}: id DEFAULT closure");

		let bad = db
			.datastore()
			.execute(
				&format!("CREATE a:bad_{suffix} CONTENT {{ tags: ['ok', ''] }};"),
				session,
				None,
			)
			.await
			.expect("runs");
		assert!(bad[0].result.is_err(), "{who}: empty tag must fail ASSERT closure");
	}

	// Full clauses (`DEFAULT`, nested `VALUE`, `ASSERT`, `COMPUTED`, `EVENT`) under owner, root,
	// and alice.
	let owner_write = values(
		&db,
		&owner,
		"CREATE ONLY full_clauses:def RETURN tags, upper;
		 CREATE ONLY full_clauses:ev SET tags = [' audit ', 'ok'] RETURN tags, upper;
		 CREATE ONLY full_clauses:owner_secret SET tags = [' secret '] RETURN tags, upper;
		 SELECT VALUE summary FROM audit_log WHERE target = full_clauses:ev;",
	)
	.await;
	assert_eq!(owner_write[0], parse("{ tags: ['a', 'b'], upper: ['A', 'B'] }"));
	assert_eq!(owner_write[1], parse("{ tags: ['audit', 'ok'], upper: ['AUDIT', 'OK'] }"));
	assert_eq!(owner_write[2], parse("{ tags: ['secret'], upper: ['SECRET'] }"));
	assert_eq!(owner_write[3], parse("[['ev:AUDIT', 'ev:OK']]"));

	let root_write = values(
		&db,
		&root,
		"UPDATE ONLY full_clauses:def SET tags = [' audit ', 'root '] RETURN tags, upper;
		 SELECT VALUE summary FROM audit_log WHERE target = full_clauses:def;",
	)
	.await;
	assert_eq!(root_write[0], parse("{ tags: ['audit', 'root'], upper: ['AUDIT', 'ROOT'] }"));
	assert_eq!(root_write[1], parse("[['ev:AUDIT', 'ev:ROOT']]"));

	// Record user `alice` exercises table & field PERMISSIONS and derived COMPUTED closures.
	let alice_ops = values(
		&db,
		&alice,
		"CREATE ONLY full_clauses:alice_ok SET tags = [' hi '] RETURN tags, upper;
		 CREATE full_clauses:alice_blocked SET tags = [' blocked '];
		 CREATE full_clauses:alice_secret SET tags = [' secret '];
		 SELECT id, tags, upper FROM full_clauses ORDER BY id;",
	)
	.await;
	assert_eq!(alice_ops[0], parse("{ tags: ['hi'], upper: ['HI'] }"));
	assert_eq!(alice_ops[1], parse("[]"), "table PERMISSIONS reading COMPUTED closure must deny");
	assert_eq!(
		alice_ops[2],
		parse("[{ id: full_clauses:alice_secret, upper: [] }]"),
		"field PERMISSIONS FOR create closure must strip 'secret' and leave tags unset"
	);
	assert_eq!(
		alice_ops[3],
		parse(
			"[
				{ id: full_clauses:alice_ok, tags: ['hi'], upper: ['HI'] },
				{ id: full_clauses:alice_secret, tags: NONE, upper: [] },
				{ id: full_clauses:def, tags: ['audit', 'root'], upper: ['AUDIT', 'ROOT'] },
				{ id: full_clauses:ev, tags: ['audit', 'ok'], upper: ['AUDIT', 'OK'] },
				{ id: full_clauses:owner_secret, tags: NONE, upper: [] }
			]"
		)
	);
}

/// Security regression: a closure inside a definition clause with an `AUTH LIMIT` (`VALUE`,
/// `ASSERT`, `DEFAULT`, `COMPUTED`, `DEFINE EVENT`) executes under the definer's `AUTH LIMIT` and
/// NEVER escalates to a higher-privilege caller such as `root`, namespace `OWNER`, or database
/// `OWNER`.
#[tokio::test]
async fn closures_in_auth_limit_clauses_cannot_escalate_to_callers_authority() {
	let db = TestDb::new_with_auth("").await;
	let ns_own = ns_owner();
	let owner = db_owner();
	let editor = db_editor();
	let root = TestDb::owner();

	// Positive control: `root` can read `INFO FOR ROOT` and `ns_owner` can read `INFO FOR NS`.
	for (session, sql) in [
		(&root, "RETURN (INFO FOR ROOT).namespaces;"),
		(&ns_own, "RETURN (INFO FOR NS).databases;"),
	] {
		let res = db.datastore().execute(sql, session, None).await.expect("runs");
		assert!(res[0].result.is_ok(), "`{sql}` should succeed for caller directly: {:?}", res[0]);
	}

	// Database OWNER defines effect-free clauses whose closures read root/namespace metadata
	// (`INFO FOR ROOT`, `INFO FOR NS`) and an event whose closure attempts root-only DDL
	// (`DEFINE NAMESPACE`).
	let owner_defs = "
		DEFINE TABLE own_val SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD v ON own_val VALUE ([1].map(|$_| {
			RETURN (INFO FOR ROOT).namespaces;
		}))[0];

		DEFINE TABLE own_assert SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD v ON own_assert ASSERT [1].all(|$_| {
			RETURN (INFO FOR NS).databases != NONE;
		});

		DEFINE TABLE own_def SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD v ON own_def DEFAULT ([1].map(|$_| {
			RETURN (INFO FOR ROOT).namespaces;
		}))[0];

		DEFINE TABLE own_comp SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD c ON own_comp COMPUTED ([1].map(|$_| {
			RETURN (INFO FOR NS).databases;
		}))[0];
		CREATE own_comp:1 RETURN NONE;

		DEFINE TABLE own_ev SCHEMALESS PERMISSIONS FULL;
		DEFINE EVENT ev ON own_ev WHEN [1].all(|$_| true) THEN (
			[1].map(|$_| {
				DEFINE NAMESPACE pwn_ev;
				RETURN 1;
			})
		);
	";
	for r in db.datastore().execute(owner_defs, &owner, None).await.expect("owner defs") {
		assert!(r.result.is_ok(), "owner def failed: {:?}", r.result);
	}

	// Database EDITOR defines clauses whose closures read namespace metadata (`INFO FOR NS`) and an
	// event whose closure attempts database OWNER-only DDL (`DEFINE USER ... ON DATABASE`).
	let editor_defs = "
		DEFINE TABLE ed_val SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD v ON ed_val VALUE ([1].map(|$_| {
			RETURN (INFO FOR NS).databases;
		}))[0];

		DEFINE TABLE ed_comp SCHEMALESS PERMISSIONS FULL;
		DEFINE FIELD c ON ed_comp COMPUTED ([1].map(|$_| {
			RETURN (INFO FOR NS).databases;
		}))[0];
		CREATE ed_comp:1 RETURN NONE;

		DEFINE TABLE ed_ev SCHEMALESS PERMISSIONS FULL;
		DEFINE EVENT ev ON ed_ev THEN (
			[1].map(|$_| {
				DEFINE USER pwn_ed_ev ON DATABASE PASSWORD 'pw' ROLES OWNER;
				RETURN 1;
			})
		);
	";
	for r in db.datastore().execute(editor_defs, &editor, None).await.expect("editor defs") {
		assert!(r.result.is_ok(), "editor def failed: {:?}", r.result);
	}

	// Trigger every OWNER-defined clause as both NS OWNER and ROOT: every attempt to read
	// `INFO FOR NS` / `INFO FOR ROOT` or `DEFINE NAMESPACE` must be denied!
	for session in [&ns_own, &root] {
		for sql in [
			"CREATE own_val:1 SET v = 1;",
			"CREATE own_assert:1 SET v = 1;",
			"CREATE own_def:1;",
			"SELECT c FROM own_comp;",
			"CREATE own_ev:1;",
		] {
			let res = db.datastore().execute(sql, session, None).await.expect("runs");
			let err = res[0]
				.result
				.as_ref()
				.expect_err(&format!("`{sql}` should be denied even for higher caller"));
			assert!(
				err.is_not_allowed()
					|| err.to_string().contains("not enough")
					|| err.to_string().contains("Not enough")
					|| err.to_string().contains("permission"),
				"`{sql}` failed with unexpected error: {err}"
			);
		}
	}

	// Trigger every EDITOR-defined clause as DB OWNER, NS OWNER, and ROOT: `DEFINE USER ON
	// DATABASE` and `INFO FOR NS` must be denied!
	for session in [&owner, &ns_own, &root] {
		for sql in ["CREATE ed_val:1 SET v = 1;", "SELECT c FROM ed_comp;", "CREATE ed_ev:1;"] {
			let res = db.datastore().execute(sql, session, None).await.expect("runs");
			let err = res[0]
				.result
				.as_ref()
				.expect_err(&format!("`{sql}` should be denied for editor limit"));
			assert!(
				err.is_not_allowed()
					|| err.to_string().contains("not enough")
					|| err.to_string().contains("Not enough")
					|| err.to_string().contains("permission"),
				"`{sql}` failed with unexpected error: {err}"
			);
		}
	}

	// Verify nothing was created at root or database level.
	let info =
		values(&db, &root, "RETURN (INFO FOR ROOT).namespaces; RETURN (INFO FOR DB).users;").await;
	let ns_sql = surrealdb_types::ToSql::to_sql(&info[0]);
	let users_sql = surrealdb_types::ToSql::to_sql(&info[1]);
	assert!(!ns_sql.contains("pwn_"), "escalated namespace created: {ns_sql}");
	assert!(!users_sql.contains("pwn_"), "escalated user created: {users_sql}");
}

/// Security regression: a closure value created inside a definition under an `AUTH LIMIT` (a
/// `DEFINE FUNCTION` body or a `COMPUTED` field) and returned to a higher-privilege caller (`root`,
/// namespace `OWNER`, or database `OWNER`) carries its defining `AUTH LIMIT` and cannot escalate
/// when invoked in the caller's frame.
#[tokio::test]
async fn escaped_closures_created_under_auth_limit_retain_definers_limit_when_invoked_by_root() {
	let db = TestDb::new_with_auth(
		"DEFINE TABLE leak_tbl SCHEMALESS PERMISSIONS FULL; CREATE leak_tbl:1;",
	)
	.await;
	let ns_own = ns_owner();
	let owner = db_owner();
	let editor = db_editor();
	let root = TestDb::owner();

	let editor_setup = "
		DEFINE FUNCTION fn::editor_ok() {
			RETURN |$x: int| $x + 1;
		} PERMISSIONS FULL;
		DEFINE FUNCTION fn::editor_closure() {
			RETURN || {
				DEFINE USER pwn_from_fn ON DATABASE PASSWORD 'pw' ROLES OWNER;
				RETURN 'escalated';
			};
		} PERMISSIONS FULL;
		DEFINE FIELD ed_leak ON leak_tbl COMPUTED (|| {
			RETURN (INFO FOR NS).databases;
		});
	";
	for r in db.datastore().execute(editor_setup, &editor, None).await.expect("editor setup") {
		assert!(r.result.is_ok(), "editor setup failed: {:?}", r.result);
	}

	let owner_setup = "
		DEFINE FUNCTION fn::owner_closure() {
			RETURN || {
				DEFINE NAMESPACE pwn_from_owner_fn;
				RETURN 'escalated';
			};
		} PERMISSIONS FULL;
		DEFINE FIELD own_leak ON leak_tbl COMPUTED (|| {
			RETURN (INFO FOR ROOT).namespaces;
		});
	";
	for r in db.datastore().execute(owner_setup, &owner, None).await.expect("owner setup") {
		assert!(r.result.is_ok(), "owner setup failed: {:?}", r.result);
	}

	// Positive control: benign escaped closure returned by DB editor works when invoked by root.
	let ok = values(&db, &root, "LET $ok = fn::editor_ok(); RETURN $ok(41);").await;
	assert_eq!(ok[1], parse("42"));

	// Escaped closures invoked directly by NS OWNER and ROOT MUST remain capped to their definer's
	// AUTH LIMIT.
	for session in [&ns_own, &root] {
		for sql in [
			"LET $f = fn::editor_closure(); RETURN $f();",
			"LET $f = (SELECT VALUE ed_leak FROM ONLY leak_tbl:1); RETURN $f();",
			"LET $f = fn::owner_closure(); RETURN $f();",
			"LET $f = (SELECT VALUE own_leak FROM ONLY leak_tbl:1); RETURN $f();",
		] {
			let res = db.datastore().execute(sql, session, None).await.expect("runs");
			let err = res[1].result.as_ref().expect_err(&format!(
				"escaped closure `{sql}` must not escalate when invoked by higher caller"
			));
			assert!(
				err.is_not_allowed()
					|| err.to_string().contains("not enough")
					|| err.to_string().contains("Not enough")
					|| err.to_string().contains("permission"),
				"`{sql}` failed with unexpected error: {err}"
			);
		}
	}

	let info =
		values(&db, &root, "RETURN (INFO FOR ROOT).namespaces; RETURN (INFO FOR DB).users;").await;
	let ns_sql = surrealdb_types::ToSql::to_sql(&info[0]);
	let users_sql = surrealdb_types::ToSql::to_sql(&info[1]);
	assert!(!ns_sql.contains("pwn_"), "escalated namespace created: {ns_sql}");
	assert!(!users_sql.contains("pwn_"), "escalated user created: {users_sql}");
}

/// A field value read through a closure created in a definer clause equals the same read made
/// directly, for the definer, root and a record user alike.
#[tokio::test]
async fn a_closure_in_a_field_clause_reads_what_the_clause_reads_directly() {
	let db = TestDb::new_with_auth(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 CREATE user:alice;
		 DEFINE TABLE secret SCHEMALESS PERMISSIONS NONE;
		 CREATE secret:1 SET v = 1;
		 DEFINE TABLE probe SCHEMALESS PERMISSIONS FULL;",
	)
	.await;
	let owner = db_owner();
	let root = TestDb::owner();
	let setup = "
		DEFINE FIELD via_closure ON probe VALUE [1].map(|$_| (SELECT VALUE v FROM secret))[0];
		DEFINE FIELD direct ON probe VALUE (SELECT VALUE v FROM secret);
	";
	for r in db.datastore().execute(setup, &owner, None).await.expect("setup") {
		assert!(r.result.is_ok(), "setup failed: {:?}", r.result);
	}
	let alice = record_user("alice");
	for (who, session, id) in [("alice", &alice, 1), ("owner", &owner, 2), ("root", &root, 3)] {
		let got =
			values(&db, session, &format!("CREATE ONLY probe:{id} RETURN via_closure, direct;"))
				.await;
		let sql = surrealdb_types::ToSql::to_sql(&got[0]);
		let via = crate::syn::value(&sql).expect("parses");
		let converted = Value::from(via);
		let Value::Object(object) = &converted else {
			panic!("{who}: unexpected {converted:?}");
		};
		assert_eq!(object.get("via_closure"), object.get("direct"), "{who}: {sql}");
	}
}

/// A closure that escapes a call, alone, in an array, in an object or nested, and is invoked by a
/// more privileged principal still cannot run a definition statement.
#[tokio::test]
async fn escaped_closures_in_containers_stay_capped() {
	let db = TestDb::new_with_auth("").await;
	let owner = db_owner();
	let root = TestDb::owner();
	let setup = "
		DEFINE FUNCTION fn::in_object() { RETURN { f: || { DEFINE NAMESPACE pwn_box; RETURN 1; } }; } PERMISSIONS FULL;
		DEFINE FUNCTION fn::in_array() { RETURN [|| { DEFINE NAMESPACE pwn_box; RETURN 1; }]; } PERMISSIONS FULL;
		DEFINE FUNCTION fn::outer() { RETURN || (|| { DEFINE NAMESPACE pwn_nested; RETURN 1; }); } PERMISSIONS FULL;
	";
	for r in db.datastore().execute(setup, &owner, None).await.expect("setup") {
		assert!(r.result.is_ok(), "setup failed: {:?}", r.result);
	}
	for sql in
		["RETURN fn::in_object().f();", "RETURN fn::in_array()[0]();", "RETURN fn::outer()()();"]
	{
		let res = db.datastore().execute(sql, &root, None).await.expect("runs");
		assert!(res[0].result.is_err(), "`{sql}` must be denied, got {:?}", res[0].result);
	}
	let info = values(&db, &root, "RETURN (INFO FOR ROOT).namespaces;").await;
	let ns = surrealdb_types::ToSql::to_sql(&info[0]);
	assert!(!ns.contains("pwn_"), "escalated namespace created: {ns}");
}

/// A closure made by a system principal holding no role carries a cap at the lowest role, and one
/// made by uncapped root or a record user carries none.
#[test]
fn an_empty_role_system_principal_is_capped_at_viewer() {
	use crate::iam::{Auth, Level, Role};
	let none = Auth::new(crate::iam::Actor::new(
		"u".into(),
		Vec::new(),
		Level::Database("a".into(), "x".into()),
	));
	let limit = super::host::effective_closure_limit(&none).expect("a limit");
	assert_eq!(limit.role, Some(Role::Viewer));
	assert_eq!(limit.level, Level::Database("a".into(), "x".into()));
	assert!(super::host::effective_closure_limit(&Auth::for_root(Role::Owner)).is_none());
	let editor = super::host::effective_closure_limit(&Auth::for_root(Role::Editor));
	assert_eq!(editor.expect("a limit").role, Some(Role::Editor));
}
