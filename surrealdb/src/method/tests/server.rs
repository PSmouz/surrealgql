use std::sync::Mutex;

use async_channel::Receiver;
use surrealdb_rpc::QueryResultBuilder;

use crate::conn::{Command, Route};
use crate::types::{SurrealValue, Value};

/// The transaction ids the mock has been asked to roll back, in order.
pub(super) static ROLLED_BACK: Mutex<Vec<uuid::Uuid>> = Mutex::new(Vec::new());

/// The `(txn, query)` pairs seen by the mock for `LIVE SELECT` queries.
pub(super) static LIVE_QUERIES: Mutex<Vec<(Option<uuid::Uuid>, String)>> = Mutex::new(Vec::new());

pub(super) fn mock(route_rx: Receiver<Route>) {
	tokio::spawn(async move {
		while let Ok(Route {
			request,
			response,
		}) = route_rx.recv().await
		{
			let cmd = request.command;

			let query_result = QueryResultBuilder::started_now();

			let query_result = match cmd {
				Command::Invalidate | Command::Health => query_result,
				Command::Begin {
					..
				} => query_result.with_result(Ok(Value::Uuid(uuid::Uuid::now_v7().into()))),
				Command::Rollback {
					txn,
				} => {
					ROLLED_BACK.lock().expect("rollback log").push(txn);
					query_result
				}
				Command::Commit {
					..
				}
				| Command::Revoke {
					..
				} => query_result,
				Command::Authenticate {
					token,
				}
				| Command::Refresh {
					token,
				} => query_result.with_result(Ok(token.into_value())),
				Command::Kill {
					..
				}
				| Command::Unset {
					..
				} => query_result,
				Command::SubscribeLive {
					..
				} => query_result,
				Command::Version => {
					query_result.with_result(Ok(Value::String("1.0.0".to_string())))
				}
				Command::Use {
					..
				} => query_result,
				Command::Signup {
					..
				}
				| Command::Signin {
					..
				} => query_result.with_result(Ok(Value::String("jwt".to_string()))),
				Command::Set {
					..
				} => query_result,
				Command::Query {
					txn,
					query,
					..
				} => {
					if query.starts_with("LIVE SELECT") {
						LIVE_QUERIES
							.lock()
							.expect("live query log")
							.push((txn, query.into_owned()));
						query_result
							.with_query_type(surrealdb_rpc::QueryType::Live)
							.with_result(Ok(Value::Uuid(uuid::Uuid::now_v7().into())))
					} else {
						query_result
					}
				}
				Command::Run {
					..
				} => query_result,
				Command::ExportFile {
					..
				}
				| Command::ExportBytes {
					..
				}
				| Command::ImportFile {
					..
				}
				| Command::Attach {
					..
				}
				| Command::Detach {
					..
				} => query_result,
			};

			let result = query_result.finish();

			// A caller that cancelled its request has dropped the receiver.
			response.send(Ok(vec![result].into())).ok();
		}
	});
}
