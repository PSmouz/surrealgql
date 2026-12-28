use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_types::{Array, Value};

use crate::helpers::{Test, new_ds};

#[cfg(feature = "http")]
async fn test_queries(sql: &str, desired_responses: &[&str]) -> Result<()> {
	Test::new(sql).await?.expect_vals(desired_responses)?;
	Ok(())
}

// --------------------------------------------------
// http
// --------------------------------------------------

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_head() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("HEAD"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.respond_with(ResponseTemplate::new(200))
		.expect(1)
		.mount(&server)
		.await;

	test_queries(&format!("RETURN http::head('{}/some/path')", server.uri()), &["NONE"]).await?;

	server.verify().await;

	Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_get() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.and(header("a-test-header", "with-a-test-value"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some text result"))
		.expect(1)
		.mount(&server)
		.await;

	let query = format!(
		r#"RETURN http::get("{}/some/path",{{ 'a-test-header': 'with-a-test-value'}})"#,
		server.uri()
	);
	test_queries(&query, &["'some text result'"]).await?;

	server.verify().await;

	Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_put() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("PUT"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
			"some-response": "some-value"
		})))
		.expect(1)
		.mount(&server)
		.await;

	let query =
		format!(r#"RETURN http::put("{}/some/path",{{ 'some-key': 'some-value' }})"#, server.uri());
	test_queries(&query, &[r#"{ "some-response": 'some-value' }"#]).await?;

	server.verify().await;

	Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_post() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("POST"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
			"some-response": "some-value"
		})))
		.expect(1)
		.mount(&server)
		.await;

	let query = format!(
		r#"RETURN http::post("{}/some/path",{{ 'some-key': 'some-value' }})"#,
		server.uri()
	);
	test_queries(&query, &[r#"{ "some-response": 'some-value' }"#]).await?;

	server.verify().await;

	Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_patch() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("PATCH"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
			"some-response": "some-value"
		})))
		.expect(1)
		.mount(&server)
		.await;

	let query = format!(
		r#"RETURN http::patch("{}/some/path",{{ 'some-key': 'some-value' }})"#,
		server.uri()
	);
	test_queries(&query, &[r#"{ "some-response": 'some-value' }"#]).await?;

	server.verify().await;

	Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_delete() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("DELETE"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.and(header("a-test-header", "with-a-test-value"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some text result"))
		.expect(1)
		.mount(&server)
		.await;

	let query = format!(
		r#"RETURN http::delete("{}/some/path",{{ 'a-test-header': 'with-a-test-value'}})"#,
		server.uri()
	);
	test_queries(&query, &["'some text result'"]).await?;

	server.verify().await;

	Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_error() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.and(header("a-test-header", "with-a-test-value"))
		.respond_with(ResponseTemplate::new(500).set_body_string("some text result"))
		.expect(1)
		.mount(&server)
		.await;

	let query = format!(
		r#"RETURN http::get("{}/some/path",{{ 'a-test-header': 'with-a-test-value'}})"#,
		server.uri()
	);

	Test::new(&query).await?.expect_error(
		"There was an error processing a remote HTTP request: 500 Internal Server Error",
	)?;

	server.verify().await;

	Ok(())
}

#[cfg(all(feature = "http", feature = "scripting"))]
#[tokio::test]
pub async fn function_http_get_from_script() -> Result<()> {
	use wiremock::matchers::{header, method, path};
	use wiremock::{Mock, ResponseTemplate};

	let server = wiremock::MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/some/path"))
		.and(header("user-agent", "SurrealDB"))
		.and(header("a-test-header", "with-a-test-value"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some text result"))
		.expect(1)
		.mount(&server)
		.await;

	let query = format!(
		r#"RETURN function() {{
			return await surrealdb.functions.http.get("{}/some/path",{{ 'a-test-header': 'with-a-test-value'}});
		}}"#,
		server.uri()
	);
	test_queries(&query, &["'some text result'"]).await?;

	server.verify().await;

	Ok(())
}

/// Verifies that a port-specific deny rule in `deny_net` is enforced when an
/// HTTP redirect lands on that port.
#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_redirect_to_denied_port_blocked() -> Result<()> {
	use std::str::FromStr;

	use surrealdb_core::kvs::Datastore;
	use surrealdb_rpc::capabilities::{NetTarget, Targets};
	use wiremock::matchers::{method, path};
	use wiremock::{Mock, MockServer, ResponseTemplate};

	// Server B — the redirect target; must never receive a request.
	let denied_server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/internal"))
		.respond_with(ResponseTemplate::new(200).set_body_string("internal data"))
		.expect(0)
		.mount(&denied_server)
		.await;
	let denied_port = denied_server.address().port();

	// Server A — returns a 302 pointing at server B.
	let redirect_server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/start"))
		.respond_with(
			ResponseTemplate::new(302)
				.insert_header("location", format!("http://127.0.0.1:{denied_port}/internal")),
		)
		.expect(1)
		.mount(&redirect_server)
		.await;
	let redirect_port = redirect_server.address().port();

	// Allow all outbound connections, but deny the specific port on server B.
	let deny_target = format!("127.0.0.1:{denied_port}");
	let caps = surrealdb_rpc::capabilities::Capabilities::all().without_network_targets(
		Targets::Some([NetTarget::from_str(&deny_target).unwrap()].into()),
	);

	let ds = Datastore::builder().with_capabilities(caps).build_with_path("memory").await?;
	let session = surrealdb_core::dbs::Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE NS test; DEFINE DB test", &surrealdb_core::dbs::Session::owner(), None)
		.await?;

	let query = format!("RETURN http::get('http://127.0.0.1:{redirect_port}/start')");
	let mut res = ds.execute(&query, &session, None).await?;
	// The redirect to the denied port must be blocked.
	assert!(res.remove(0).result.is_err(), "Expected redirect to denied port to be blocked");

	// Verify server A was reached (initial request) but server B was not (redirect blocked).
	redirect_server.verify().await;
	denied_server.verify().await;
	Ok(())
}

/// Verifies that a wildcard `deny_net` rule refuses `http::get` to any
/// subdomain, on the request and on a redirect, before any DNS lookup, and
/// that a wildcard allow does not cover its apex.
#[cfg(feature = "http")]
#[tokio::test]
pub async fn function_http_wildcard_net_targets() -> Result<()> {
	use std::str::FromStr;

	use surrealdb_core::kvs::Datastore;
	use surrealdb_rpc::capabilities::{Capabilities, NetTarget, Targets};
	use wiremock::matchers::{method, path};
	use wiremock::{Mock, MockServer, ResponseTemplate};

	async fn run(caps: Capabilities, query: &str) -> Result<String> {
		let ds = Datastore::builder().with_capabilities(caps).build_with_path("memory").await?;
		let session = surrealdb_core::dbs::Session::owner().with_ns("test").with_db("test");
		ds.execute("DEFINE NS test; DEFINE DB test", &surrealdb_core::dbs::Session::owner(), None)
			.await?;
		let mut res = ds.execute(query, &session, None).await?;
		Ok(res.remove(0).result.expect_err(query).to_string())
	}
	let targets =
		|t: &[&str]| Targets::Some(t.iter().map(|t| NetTarget::from_str(t).unwrap()).collect());

	// A wildcard deny under a global allow refuses every subdomain
	let deny = Capabilities::all().without_network_targets(targets(&["*.example.com"]));
	for (url, target) in [
		("http://api.example.com/", "api.example.com:80"),
		("https://a.b.example.com:8443/", "a.b.example.com:8443"),
		("https://API.Example.COM/", "api.example.com:443"),
	] {
		let err = run(deny.clone(), &format!("RETURN http::get('{url}')")).await?;
		assert_eq!(err, format!("Access to network target '{target}' is not allowed"), "{url}");
	}

	// A wildcard allow does not cover its apex or a lookalike domain
	let allow = Capabilities::default().with_network_targets(targets(&["*.example.com"]));
	for (url, target) in [
		("http://example.com/", "example.com:80"),
		("http://evilexample.com/", "evilexample.com:80"),
		("https://example.com.evil.com/", "example.com.evil.com:443"),
	] {
		let err = run(allow.clone(), &format!("RETURN http::get('{url}')")).await?;
		assert_eq!(err, format!("Access to network target '{target}' is not allowed"), "{url}");
	}

	// A redirect into a wildcard-denied domain is refused at the hop
	let redirect_server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/start"))
		.respond_with(
			ResponseTemplate::new(302).insert_header("location", "http://internal.example.com/"),
		)
		.expect(1)
		.mount(&redirect_server)
		.await;
	let port = redirect_server.address().port();
	let err = run(deny, &format!("RETURN http::get('http://127.0.0.1:{port}/start')")).await?;
	// Refused by the redirect policy, which reqwest reports as a redirect
	// error. A hop the policy let through would fail later, at DNS or connect,
	// and be reported as a send error instead.
	assert!(err.contains("error following redirect"), "{err}");
	redirect_server.verify().await;
	Ok(())
}

#[cfg(not(feature = "http"))]
#[tokio::test]
pub async fn function_http_disabled() -> Result<()> {
	Test::new(
		r#"
	RETURN http::get({});
	RETURN http::head({});
	RETURN http::put({});
	RETURN http::post({});
	RETURN http::patch({});
	RETURN http::delete({});
	"#,
	)
	.await?
	.expect_errors(&[
		"Remote HTTP request functions are not enabled",
		"Remote HTTP request functions are not enabled",
		"Remote HTTP request functions are not enabled",
		"Remote HTTP request functions are not enabled",
		"Remote HTTP request functions are not enabled",
		"Remote HTTP request functions are not enabled",
	])?;
	Ok(())
}

// --------------------------------------------------
// custom functions
// --------------------------------------------------

#[tokio::test]
async fn function_outside_database() -> Result<()> {
	let sql = "RETURN fn::does_not_exist();";
	let (_, dbs) = new_ds("test", "test", false).await?;
	let ses = Session::owner().with_ns("test");
	let res = &mut dbs.execute(sql, &ses, None).await?;

	let err = res.remove(0).result.unwrap_err();
	assert!(err.is_validation());
	assert_eq!(err.message(), "Specify a database to use");

	Ok(())
}

#[tokio::test]
async fn function_record_is_edge_enforces_select_permissions_for_roleless_jwt() -> Result<()> {
	use chrono::{Duration, Utc};
	use jsonwebtoken::{EncodingKey, encode};
	use surrealdb_core::iam::token::{Claims, HEADER};
	use surrealdb_core::iam::verify::token;

	let (_, ds) = new_ds("test", "test", true).await?;
	ds.execute(
		"DEFINE ACCESS jwt_root ON ROOT TYPE JWT ALGORITHM HS512 KEY 'root-secret';",
		&Session::owner(),
		None,
	)
	.await?
	.remove(0)
	.output()?;
	ds.execute(
		"DEFINE ACCESS jwt_ns ON NAMESPACE TYPE JWT ALGORITHM HS512 KEY 'ns-secret';",
		&Session::owner().with_ns("test"),
		None,
	)
	.await?
	.remove(0)
	.output()?;
	ds.execute(
		"DEFINE ACCESS jwt_db ON DATABASE TYPE JWT ALGORITHM HS512 KEY 'db-secret'; \
		 DEFINE TABLE node SCHEMALESS PERMISSIONS FULL; \
		 DEFINE TABLE open_edge TYPE RELATION IN node OUT node PERMISSIONS FULL; \
		 DEFINE TABLE partial_edge TYPE RELATION IN node OUT node PERMISSIONS FOR select WHERE visible = true; \
		 DEFINE TABLE closed_edge TYPE RELATION IN node OUT node PERMISSIONS NONE; \
		 CREATE node:a, node:b; \
		 RELATE node:a->open_edge:1->node:b; \
		 RELATE node:a->partial_edge:shown->node:b SET visible = true; \
		 RELATE node:a->partial_edge:hidden->node:b SET visible = false; \
		 RELATE node:a->closed_edge:1->node:b;",
		&Session::owner().with_ns("test").with_db("test"),
		None,
	)
	.await?;

	let sign_jwt =
		|secret: &str, ac: &str, ns: Option<&str>, db: Option<&str>, roles: Vec<&str>| {
			let now = Utc::now();
			let claims = Claims {
				iat: Some(now.timestamp()),
				nbf: Some(now.timestamp()),
				exp: Some((now + Duration::hours(1)).timestamp()),
				ac: Some(ac.to_owned()),
				ns: ns.map(str::to_owned),
				db: db.map(str::to_owned),
				roles: Some(roles.into_iter().map(str::to_owned).collect()),
				sub: Some("subject-1".to_owned()),
				..Claims::default()
			};
			encode(&HEADER, &claims, &EncodingKey::from_secret(secret.as_bytes()))
				.expect("encodes JWT")
		};

	let auth_session = |jwt: String| {
		let ds = ds.clone();
		async move {
			let mut sess = Session::default();
			token(&ds, &mut sess, &jwt).await?;
			Ok::<Session, anyhow::Error>(sess.with_ns("test").with_db("test"))
		}
	};

	let fn_query = "RETURN [
		record::is_edge(open_edge:1),
		record::is_edge(node:a),
		record::is_edge(partial_edge:shown),
		record::is_edge(partial_edge:hidden),
		record::is_edge(closed_edge:1),
		record::is_edge(nowhere:1)
	];";
	let method_query = "RETURN [
		open_edge:1.is_edge(),
		node:a.is_edge(),
		partial_edge:shown.is_edge(),
		partial_edge:hidden.is_edge(),
		closed_edge:1.is_edge(),
		nowhere:1.is_edge()
	];";
	#[cfg(feature = "scripting")]
	let script_query = r#"RETURN [
		function() { return surrealdb.functions.record.is_edge("open_edge:1"); },
		function() { return surrealdb.functions.record.is_edge("node:a"); },
		function() { return surrealdb.functions.record.is_edge("partial_edge:shown"); },
		function() { return surrealdb.functions.record.is_edge("partial_edge:hidden"); },
		function() { return surrealdb.functions.record.is_edge("closed_edge:1"); },
		function() { return surrealdb.functions.record.is_edge("nowhere:1"); }
	];"#;

	let expected_checked = Value::Array(Array::from(vec![
		Value::Bool(true),
		Value::Bool(false),
		Value::Bool(true),
		Value::Bool(false),
		Value::Bool(false),
		Value::Bool(false),
	]));
	let expected_privileged = Value::Array(Array::from(vec![
		Value::Bool(true),
		Value::Bool(false),
		Value::Bool(true),
		Value::Bool(true),
		Value::Bool(true),
		Value::Bool(false),
	]));

	// Roleless JWT principals ("roles": []) at DATABASE, NAMESPACE, and ROOT levels
	// must respect table and row PERMISSIONS FOR select across all dispatch paths.
	for (label, jwt) in [
		("jwt_db_roleless", sign_jwt("db-secret", "jwt_db", Some("test"), Some("test"), vec![])),
		("jwt_ns_roleless", sign_jwt("ns-secret", "jwt_ns", Some("test"), None, vec![])),
		("jwt_root_roleless", sign_jwt("root-secret", "jwt_root", None, None, vec![])),
	] {
		let sess = auth_session(jwt).await?;
		let out = ds.execute(fn_query, &sess, None).await?.remove(0).output()?;
		assert_eq!(out, expected_checked, "{label}: record::is_edge");
		let out = ds.execute(method_query, &sess, None).await?.remove(0).output()?;
		assert_eq!(out, expected_checked, "{label}: .is_edge()");
		#[cfg(feature = "scripting")]
		{
			let out = ds.execute(script_query, &sess, None).await?.remove(0).output()?;
			assert_eq!(
				out, expected_checked,
				"{label}: QuickJS surrealdb.functions.record.is_edge"
			);
		}
	}

	// Viewer / Editor / Owner JWT principals continue to bypass table/row permissions.
	for role in ["viewer", "editor", "owner"] {
		let jwt = sign_jwt("db-secret", "jwt_db", Some("test"), Some("test"), vec![role]);
		let sess = auth_session(jwt).await?;
		let out = ds.execute(fn_query, &sess, None).await?.remove(0).output()?;
		assert_eq!(out, expected_privileged, "{role}: record::is_edge");
		let out = ds.execute(method_query, &sess, None).await?.remove(0).output()?;
		assert_eq!(out, expected_privileged, "{role}: .is_edge()");
		#[cfg(feature = "scripting")]
		{
			let out = ds.execute(script_query, &sess, None).await?.remove(0).output()?;
			assert_eq!(
				out, expected_privileged,
				"{role}: QuickJS surrealdb.functions.record.is_edge"
			);
		}
	}

	Ok(())
}
