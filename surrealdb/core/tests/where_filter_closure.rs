#![recursion_limit = "256"]
#![deny(clippy::wildcard_enum_match_arm)]

use std::collections::BTreeMap;
use std::sync::Arc;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_types::{
	Notification, RecordId, SurrealValue, ToSql, Value, Variables as PublicVariables,
};

async fn execute(
	ds: &Datastore,
	session: &Session,
	sql: &str,
	vars: Option<PublicVariables>,
) -> anyhow::Result<Vec<Value>> {
	let mut values = Vec::new();
	for response in ds.execute(sql, session, vars).await? {
		values.push(response.result?);
	}
	Ok(values)
}

async fn setup_db() -> anyhow::Result<(Arc<Datastore>, Session)> {
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.with_auth(true)
		.build_with_path("memory")
		.await?;
	let session = Session::owner().with_ns("test").with_db("test").with_rt(true);
	execute(
		&ds,
		&Session::owner(),
		"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;",
		None,
	)
	.await?;
	Ok((ds, session))
}

async fn setup_db_with_notifications()
-> anyhow::Result<(Arc<Datastore>, Session, async_channel::Receiver<Notification>)> {
	let (send, recv) = async_channel::bounded(128);
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.with_auth(true)
		.with_notify(send)
		.build_with_path("memory")
		.await?;
	let session = Session::owner().with_ns("test").with_db("test").with_rt(true);
	execute(
		&ds,
		&Session::owner(),
		"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;",
		None,
	)
	.await?;
	Ok((ds, session, recv))
}

fn vars_of(pairs: impl IntoIterator<Item = (&'static str, Value)>) -> PublicVariables {
	let mut map = BTreeMap::new();
	for (k, v) in pairs {
		map.insert(k.to_owned(), v);
	}
	PublicVariables::from(map)
}

fn int(v: i64) -> Value {
	v.into_value()
}

fn str_val(v: &str) -> Value {
	v.to_owned().into_value()
}

#[tokio::test(flavor = "multi_thread")]
async fn mql_elemmatch_closure_inside_where_filter() -> anyhow::Result<()> {
	let (ds, session) = setup_db().await?;
	execute(
		&ds,
		&session,
		"CREATE t:1 SET grades = [{ score: 95, grade: 'A' }, { score: 80, grade: 'B' }];
		 CREATE t:2 SET grades = [{ score: [85, 92], grade: ['B', 'A'] }];
		 CREATE t:3 SET grades = [{ score: [70, 80], grade: 'A' }, { score: 95, grade: 'B' }];",
		None,
	)
	.await?;

	let sql = "SELECT VALUE id FROM t WHERE (type::is_array(`grades`) AND array::len(`grades`[WHERE
		(`score` >= $p0 AND ((type::is_number(`score`) AND `score` <= math::inf AND `score` >= $p0)
			OR (type::is_array(`score`) AND array::any(`score`, |$__mql_element|
				(type::is_number($__mql_element) AND $__mql_element <= math::inf AND $__mql_element >= $p0)))))
		AND (`grade` = $p1 OR (type::is_array(`grade`) AND `grade` CONTAINS $p1))]) > 0) ORDER BY id;";
	// Note: in t:2, `score` is `[85, 92]`, `[85, 92] >= 90` in SurrealQL: wait, let's test both
	// with and without outer `score >= $p0`.
	let vars = vars_of([("p0", int(90)), ("p1", str_val("A"))]);
	let res = execute(&ds, &session, sql, Some(vars.clone())).await?;
	// In SurrealQL, `[85, 92] >= 90` holds by value order (Array > Number), and `array::any([85,
	// 92], ...)` holds for 92 >= 90!
	assert_eq!(res[0].to_sql(), "[t:1, t:2]");

	// Also test where `score` is an array and there is no outer `score >= $p0` check:
	let sql_array_branch =
		"SELECT VALUE id FROM t WHERE (type::is_array(`grades`) AND array::len(`grades`[WHERE
		(((type::is_number(`score`) AND `score` <= math::inf AND `score` >= $p0)
			OR (type::is_array(`score`) AND array::any(`score`, |$__mql_element|
				(type::is_number($__mql_element) AND $__mql_element <= math::inf AND $__mql_element >= $p0)))))
		AND (`grade` = $p1 OR (type::is_array(`grade`) AND `grade` CONTAINS $p1))]) > 0) ORDER BY id;";
	let res2 = execute(&ds, &session, sql_array_branch, Some(vars)).await?;
	assert_eq!(res2[0].to_sql(), "[t:1, t:2]");
	Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn mql_pull_shapes_in_update_set() -> anyhow::Result<()> {
	let (ds, session) = setup_db().await?;

	// 1. Range operator ($gt: 5)
	execute(&ds, &session, "CREATE r:1 SET n = [1, 5, 6, [2, 3], [4, 9], 'keep'];", None).await?;
	let pull_range = "UPDATE r:1 SET `n` = `n`[WHERE !(((type::is_number(($this)) AND ($this) <= math::inf AND ($this) > $p0)
		OR (type::is_array(($this)) AND array::any(($this), |$__mql_element|
			(type::is_number($__mql_element) AND $__mql_element <= math::inf AND $__mql_element > $p0)))))];";
	let res = execute(&ds, &session, pull_range, Some(vars_of([("p0", int(5))]))).await?;
	assert_eq!(res[0].to_sql(), "[{ id: r:1, n: [1, 5, [2, 3], 'keep'] }]");

	// 2. Regex ($regex: "^a")
	execute(
		&ds,
		&session,
		"CREATE r:2 SET s = ['apple', 'banana', ['pear', 'apricot'], ['cherry']];",
		None,
	)
	.await?;
	let pull_regex = "UPDATE r:2 SET `s` = `s`[WHERE !(((type::is_string(($this)) AND string::matches(($this), $p0))
		OR (type::is_array(($this)) AND array::any(($this), |$__mql_element|
			(type::is_string($__mql_element) AND string::matches($__mql_element, $p0))))))];";
	let res = execute(&ds, &session, pull_regex, Some(vars_of([("p0", str_val("^a"))]))).await?;
	assert_eq!(res[0].to_sql(), "[{ id: r:2, s: ['banana', ['cherry']] }]");

	// 3. $mod: [2, 1] with IF ... THEN ... ELSE ... END inside closure
	execute(&ds, &session, "CREATE r:3 SET n = [1, 2, 3.7, 4.2, [2, 4], [2, 5.9]];", None).await?;
	let pull_mod = "UPDATE r:3 SET `n` = `n`[WHERE !(((type::is_number(($this)) AND (IF ($this) >= 0 THEN math::floor(($this)) ELSE math::ceil(($this)) END) % $p0 = $p1)
		OR (type::is_array(($this)) AND array::any(($this), |$__mql_element|
			(type::is_number($__mql_element) AND (IF $__mql_element >= 0 THEN math::floor($__mql_element) ELSE math::ceil($__mql_element) END) % $p0 = $p1)))))];";
	let res =
		execute(&ds, &session, pull_mod, Some(vars_of([("p0", int(2)), ("p1", int(1))]))).await?;
	assert_eq!(res[0].to_sql(), "[{ id: r:3, n: [2, 4.2f, [2, 4]] }]");

	// 4. Sub-document condition reading $this.`p`
	execute(
		&ds,
		&session,
		"CREATE r:4 SET o = [{ p: 3 }, { p: 6 }, { p: [1, 2] }, { p: [1, 7] }];",
		None,
	)
	.await?;
	let pull_subdoc = "UPDATE r:4 SET `o` = `o`[WHERE !(((type::is_number($this.`p`) AND $this.`p` <= math::inf AND $this.`p` > $p0)
		OR (type::is_array($this.`p`) AND array::any($this.`p`, |$__mql_element|
			(type::is_number($__mql_element) AND $__mql_element <= math::inf AND $__mql_element > $p0)))))];";
	let res = execute(&ds, &session, pull_subdoc, Some(vars_of([("p0", int(4))]))).await?;
	assert_eq!(res[0].to_sql(), "[{ id: r:4, o: [{ p: 3 }, { p: [1, 2] }] }]");

	// 5. Positional path v.$[].t using array::map + object::extend + [WHERE !(... array::any ...)]
	execute(
		&ds,
		&session,
		"CREATE r:5 SET v = [{ k: 'x', t: [1, 5, [2, 6], [2, 3]] }, { k: 'y', t: [4, 8] }];",
		None,
	)
	.await?;
	let pull_positional = "UPDATE r:5 SET `v` = array::map(`v`, |$__mql_elem|
		IF type::is_object($__mql_elem) AND type::is_array($__mql_elem.`t`) THEN
			object::extend($__mql_elem, { `t`: $__mql_elem.`t`[WHERE !(((type::is_number(($this)) AND ($this) <= math::inf AND ($this) > $p0)
				OR (type::is_array(($this)) AND array::any(($this), |$__mql_element|
					(type::is_number($__mql_element) AND $__mql_element <= math::inf AND $__mql_element > $p0)))))] })
		ELSE $__mql_elem END);";
	let res = execute(&ds, &session, pull_positional, Some(vars_of([("p0", int(4))]))).await?;
	assert_eq!(
		res[0].to_sql(),
		"[{ id: r:5, v: [{ k: 'x', t: [1, [2, 3]] }, { k: 'y', t: [4] }] }]"
	);

	Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn scoping_this_parent_and_place_filters_with_closures() -> anyhow::Result<()> {
	let (ds, session) = setup_db().await?;

	// Minimal reproducer from issue #1753
	let res = execute(
		&ds,
		&session,
		"SELECT array::len(a[WHERE array::any($this, |$e| $e > 1)]) AS c FROM ONLY { a: [[1, 2], [0]] };",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "{ c: 1 }");

	// Method syntax on element: $this.any(|$e| ...)
	let res = execute(
		&ds,
		&session,
		"SELECT array::len(a[WHERE $this.any(|$e| $e > 1)]) AS c FROM ONLY { a: [[1, 2], [0]] };",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "{ c: 1 }");

	// Closure inside [WHERE ...] reading $this (the element of `a`!) and $parent (the outer
	// record!)
	execute(
		&ds,
		&session,
		"CREATE item:1 SET bonus = 10, groups = [
			{ threshold: 25, scores: [10, 12] },
			{ threshold: 20, scores: [5, 12] },
			{ threshold: 30, scores: [5, 12] }
		];",
		None,
	)
	.await?;

	// With in-place builtin (array::any):
	// group 1: threshold=25, scores=[10,12], bonus=10 -> 12 + 10 = 22 < 25 (false)
	// group 2: threshold=20, scores=[5,12], bonus=10 -> 12 + 10 = 22 >= 20 (true)
	// group 3: threshold=30, scores=[5,12], bonus=10 -> 12 + 10 = 22 < 30 (false)
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE groups[WHERE array::any(scores, |$s| $s + $parent.bonus >= $this.threshold)].threshold FROM ONLY item:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[20]");

	// Same with bare field `threshold` instead of `$this.threshold`:
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE groups[WHERE array::any(scores, |$s| $s + $parent.bonus >= threshold)].threshold FROM ONLY item:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[20]");

	// Same with non-in-place builtin (array::fold):
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE groups[WHERE array::fold(scores, 0, |$acc, $s| $acc + $s) + $parent.bonus >= $this.threshold].threshold FROM ONLY item:1;",
		None,
	)
	.await?;
	// group 1: 22 + 10 = 32 >= 25 (true)
	// group 2: 17 + 10 = 27 >= 20 (true)
	// group 3: 17 + 10 = 27 < 30 (false)
	assert_eq!(res[0].to_sql(), "[25, 20]");

	// Non-in-place array::fold reading $this and $parent INSIDE the fold closure!
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE groups[WHERE array::fold(scores, 0, |$acc, $s| $acc + (IF $s + $parent.bonus >= $this.threshold THEN 1 ELSE 0 END)) > 0].threshold FROM ONLY item:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[20]");

	// Direct closure invocation inside [WHERE ...]:
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE groups[WHERE (|$x| $x + $parent.bonus >= $this.threshold)(scores[1])].threshold FROM ONLY item:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[20]");

	// Place filter on LHS of SET (`SET groups[WHERE array::any(...)].matched = true`):
	let res = execute(
		&ds,
		&session,
		"UPDATE item:1 SET groups[WHERE array::any(scores, |$s| $s >= $p0)].matched = true;",
		Some(vars_of([("p0", int(11))])),
	)
	.await?;
	assert!(res[0].to_sql().contains("matched: true"));

	// Entered $this capture vs block rebinding to closure_row (parity with #1823):
	execute(&ds, &session, "CREATE qv:one SET v = 1; CREATE w:1 SET v = 2;", None).await?;
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE (SELECT VALUE (|$x| [$x, $this.v, v, $parent.v])(5) FROM qv) FROM w;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[[[5, 2, 1, 2]]]");

	let res = execute(
		&ds,
		&session,
		"SELECT VALUE (SELECT VALUE (|$x| { $this.v })(5) FROM qv) FROM w;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[[1]]");

	let res = execute(
		&ds,
		&session,
		"SELECT VALUE (SELECT VALUE [0].map(|$x| (|$y| $this.v)(0)) FROM qv) FROM w;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[[[2]]]");

	Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn indexes_knn_computed_permissions_and_schema_clauses_with_where_filter_closures()
-> anyhow::Result<()> {
	let (ds, session, notifications) = setup_db_with_notifications().await?;

	// 1. B-tree index + KNN HNSW index + [WHERE ... array::any(...) ...] in WHERE and projection
	execute(
		&ds,
		&session,
		"DEFINE TABLE doc SCHEMAFULL;
		 DEFINE FIELD status ON doc TYPE string;
		 DEFINE FIELD vec ON doc TYPE array<float>;
		 DEFINE FIELD grades ON doc TYPE array<object> FLEXIBLE;
		 DEFINE FIELD high_grades ON doc COMPUTED grades[WHERE array::any(scores, |$s| $s >= 90)];
		 DEFINE INDEX doc_status ON doc FIELDS status;
		 DEFINE INDEX doc_vec ON doc FIELDS vec HNSW DIMENSION 3 DIST COSINE;
		 CREATE doc:1 SET status = 'open', vec = [1.0, 0.0, 0.0], grades = [{ scores: [80, 95], tag: 'A' }, { scores: [60], tag: 'B' }];
		 CREATE doc:2 SET status = 'open', vec = [0.9, 0.1, 0.0], grades = [{ scores: [70, 85], tag: 'A' }];
		 CREATE doc:3 SET status = 'closed', vec = [0.95, 0.05, 0.0], grades = [{ scores: [99], tag: 'A' }];",
		None,
	)
	.await?;

	// KNN + [WHERE ... array::any(...) ...] conjunct in WHERE!
	let res = execute(
		&ds,
		&session,
		"SELECT id, high_grades FROM doc
		 WHERE vec <|2,10|> [1.0, 0.0, 0.0]
		   AND status = $status
		   AND array::len(grades[WHERE array::any(scores, |$s| $s >= $p0)]) > 0;",
		Some(vars_of([("status", str_val("open")), ("p0", int(90))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[{ high_grades: [{ scores: [80, 95], tag: 'A' }], id: doc:1 }]");

	// B-tree index scan + [WHERE ... array::any(...) ...] in WHERE!
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE id FROM doc
		 WHERE status = $status
		   AND array::len(grades[WHERE array::any(scores, |$s| $s >= $p0)]) > 0;",
		Some(vars_of([("status", str_val("open")), ("p0", int(90))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[doc:1]");

	// 2. Table PERMISSIONS and FIELD VALUE / ASSERT containing [WHERE ... array::any(...) ...]
	execute(
		&ds,
		&session,
		"DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		 CREATE user:u1 SET role = 'viewer';
		 DEFINE TABLE guarded SCHEMALESS
			PERMISSIONS FOR select, update WHERE array::len(acl[WHERE array::any(roles, |$r| $r = $auth.role)]) > 0;
		 DEFINE FIELD clean_tags ON guarded VALUE tags[WHERE !array::any($parent.blocked, |$b| $b = $this)];
		 CREATE guarded:1 SET
			acl = [{ roles: ['viewer', 'editor'] }],
			blocked = ['spam'],
			tags = ['news', 'spam', 'tech'];
		 CREATE guarded:2 SET
			acl = [{ roles: ['guest'] }],
			blocked = [],
			tags = ['secret'];",
		None,
	)
	.await?;

	let owner_res =
		execute(&ds, &session, "SELECT id, clean_tags FROM guarded ORDER BY id;", None).await?;
	assert_eq!(
		owner_res[0].to_sql(),
		"[{ clean_tags: ['news', 'tech'], id: guarded:1 }, { clean_tags: ['secret'], id: guarded:2 }]"
	);

	// Non-owner session checking table PERMISSIONS containing [WHERE ... array::any(...) ...]
	let viewer_session =
		Session::for_record("test", "test", "user", Value::RecordId(RecordId::new("user", "u1")));
	let viewer_res =
		execute(&ds, &viewer_session, "SELECT VALUE id FROM guarded ORDER BY id;", None).await?;
	assert_eq!(viewer_res[0].to_sql(), "[guarded:1]");

	// Block expression inside [WHERE ...] capturing block LET variable inside closure:
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE tags[WHERE { LET $elem = $this; !array::any($parent.blocked, |$b| $b = $elem) }] FROM ONLY guarded:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "['news', 'tech']");

	// Nested [WHERE ...], blocks, step arguments, subqueries, and nested closures inside closures
	// invoked from [WHERE ...], verifying document-root vs element-row scoping ($this, $self, bare
	// fields, and $parent):
	execute(
		&ds,
		&session,
		"CREATE nested_doc:1 SET min_score = 50, doc_idx = 1, sections = [
			{ bonus: 10, buckets: [{ vals: [35, 45] }] },
			{ bonus: 5, buckets: [{ vals: [35, 38] }] }
		];",
		None,
	)
	.await?;
	// 1) Nested [WHERE ...] directly in closure body reading $parent.min_score (root_by_step):
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE sections[WHERE array::any(buckets, |$b| array::len($b.vals[WHERE $this + 10 > $parent.min_score]) > 0)].bonus FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[10]");

	// 2) Block inside closure in [WHERE ...] reading $this, $self, bare field `bonus`, and nested
	//    [WHERE ... $parent.min_score] (root_by_statement + declare_statement_row_names):
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE sections[WHERE array::any(buckets, |$b| {
			LET $sec_bonus = $this.bonus;
			LET $same_self = $self.bonus = bonus;
			RETURN $same_self AND array::len($b.vals[WHERE $this + $sec_bonus >= $parent.min_score]) > 0;
		})].bonus FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[10]");

	// 3) Block inside closure in [WHERE ...] reading $parent directly (parent_in_block) and reading
	//    document root via an index step argument [0, 50, 100][doc_idx] (root_by_statement):
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE sections[WHERE array::any(buckets, |$b| {
			LET $sec_bonus = $this.bonus;
			LET $lim = $parent.min_score;
			LET $step_lim = [0, 50, 100][doc_idx];
			RETURN $lim = $step_lim AND array::any($b.vals, |$v| $v + $sec_bonus >= $lim);
		})].bonus FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[10]");

	// 4) Correlated subquery inside closure in [WHERE ...] reading $parent.min_score and
	//    $this.buckets (parent_in_statement / root_by_statement):
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE sections[WHERE array::any([0], |$i| {
			LET $sec_bonus = bonus;
			LET $lim = (SELECT VALUE $parent.min_score FROM ONLY [1]);
			LET $bs = (SELECT VALUE vals FROM $this.buckets);
			RETURN array::any($bs, |$vals| array::any($vals, |$v| $v + $sec_bonus >= $lim));
		})].bonus FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[10]");

	let res = execute(
		&ds,
		&session,
		"SELECT VALUE sections[WHERE array::any(buckets, |$b|
			array::any($b.vals, |$v| $v + $this.bonus >= (SELECT VALUE $parent.min_score FROM ONLY [1]))
		)].bonus FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[10]");

	// 5) Nested closure inside inner [WHERE ...] inside outer closure in outer [WHERE ...]
	//    (nested_reads_root), plus non-in-place array::fold and closure param named |$parent|:
	let res = execute(
		&ds,
		&session,
		"SELECT VALUE sections[WHERE array::fold(buckets, false, |$acc, $b|
			$acc OR array::len($b.vals[WHERE (|$v| { LET $sum = $v + 10; RETURN $sum > $parent.min_score; })($this)]) > 0
		)].bonus FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[10]");

	let res = execute(
		&ds,
		&session,
		"SELECT VALUE [1].map(|$parent| [5, 10][WHERE 52 > $parent.min_score]) FROM ONLY nested_doc:1;",
		None,
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[[5, 10]]");

	// 3. GROUP BY and ORDER BY with [WHERE ... array::any(...) ...]
	let res = execute(
		&ds,
		&session,
		"SELECT status, count() AS c FROM doc
		 WHERE array::len(grades[WHERE array::any(scores, |$s| $s >= $p0)]) > 0
		 GROUP BY status
		 ORDER BY status;",
		Some(vars_of([("p0", int(90))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[{ c: 1, status: 'closed' }, { c: 1, status: 'open' }]");

	// 4. UPSERT and DELETE with [WHERE ... array::any(...) ...]
	let res = execute(
		&ds,
		&session,
		"UPSERT u:1 SET items = [1, [2, 8], [2, 3]][WHERE !(type::is_array($this) AND array::any($this, |$e| $e > $p0))];",
		Some(vars_of([("p0", int(5))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[{ id: u:1, items: [1, [2, 3]] }]");

	execute(&ds, &session, "CREATE u:2 SET items = [1, [2, 8], [2, 3]];", None).await?;
	let res = execute(
		&ds,
		&session,
		"UPSERT u:2 SET items = items[WHERE !(type::is_array($this) AND array::any($this, |$e| $e > $p0))];",
		Some(vars_of([("p0", int(5))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[{ id: u:2, items: [1, [2, 3]] }]");

	let res = execute(
		&ds,
		&session,
		"DELETE doc WHERE array::len(grades[WHERE array::any(scores, |$s| $s >= $p0)]) > 0 RETURN VALUE $before.id;",
		Some(vars_of([("p0", int(98))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[doc:3]");

	// 5. OMIT, UNSET, and LIVE SELECT with [WHERE ... array::any(...) ...]
	let res = execute(
		&ds,
		&session,
		"SELECT id, grades OMIT grades[WHERE array::any(scores, |$s| $s < $p0)] FROM doc:1;",
		Some(vars_of([("p0", int(70))])),
	)
	.await?;
	assert_eq!(res[0].to_sql(), "[{ grades: [{ scores: [80, 95], tag: 'A' }], id: doc:1 }]");

	let res = execute(
		&ds,
		&session,
		"SELECT id, grades OMIT grades[WHERE array::any(scores, |$s| $s < $p0)].tag FROM doc:1;",
		Some(vars_of([("p0", int(70))])),
	)
	.await?;
	assert_eq!(
		res[0].to_sql(),
		"[{ grades: [{ scores: [80, 95], tag: 'A' }, { scores: [60] }], id: doc:1 }]"
	);

	execute(
		&ds,
		&session,
		"CREATE unset_doc:1 SET grades = [{ scores: [80, 95], tag: 'A' }, { scores: [60], tag: 'B' }];",
		None,
	)
	.await?;
	let res = execute(
		&ds,
		&session,
		"UPDATE unset_doc:1 SET grades[WHERE array::any(scores, |$s| $s < $p0)].tag = NONE;",
		Some(vars_of([("p0", int(70))])),
	)
	.await?;
	assert_eq!(
		res[0].to_sql(),
		"[{ grades: [{ scores: [80, 95], tag: 'A' }, { scores: [60] }], id: unset_doc:1 }]"
	);

	let res = execute(
		&ds,
		&session,
		"UPDATE unset_doc:1 UNSET grades[0].tag WHERE array::len(grades[WHERE array::any(scores, |$s| $s >= $p0)]) > 0;",
		Some(vars_of([("p0", int(90))])),
	)
	.await?;
	assert_eq!(
		res[0].to_sql(),
		"[{ grades: [{ scores: [80, 95] }, { scores: [60] }], id: unset_doc:1 }]"
	);

	// LIVE SELECT with [WHERE ... array::any(...) ...] in WHERE and projection (including firing
	// notifications!):
	let live_res = execute(
		&ds,
		&session,
		"LIVE SELECT id, grades[WHERE array::any(scores, |$s| $s >= 90)] AS top FROM unset_doc
		 WHERE array::len(grades[WHERE array::any(scores, |$s| $s >= 90)]) > 0;",
		None,
	)
	.await?;
	let Value::Uuid(live_id) = live_res[0] else {
		anyhow::bail!("expected LIVE SELECT uuid, got {:?}", live_res[0]);
	};
	execute(
		&ds,
		&session,
		"CREATE unset_doc:2 SET grades = [{ scores: [70, 96], tag: 'hit' }, { scores: [50], tag: 'miss' }];",
		None,
	)
	.await?;
	let notif = notifications.recv().await.expect("live notification received");
	assert_eq!(notif.id, live_id);
	assert_eq!(
		notif.result.to_sql(),
		"{ id: unset_doc:2, top: [{ scores: [70, 96], tag: 'hit' }] }"
	);
	execute(&ds, &session, &format!("KILL {};", live_res[0].to_sql()), None).await?;

	Ok(())
}
