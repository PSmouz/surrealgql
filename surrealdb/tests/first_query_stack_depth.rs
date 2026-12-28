#![allow(clippy::unwrap_used)]
//! A query on an embedded engine runs on the thread that drives it, so the
//! first query after `use_ns`/`use_db` must fit in a default 2 MiB stack. The
//! stack size is set explicitly because the workspace raises `RUST_MIN_STACK`,
//! which would otherwise mask an overflow.
#![cfg(feature = "kv-mem")]

use surrealdb::Surreal;
use surrealdb::engine::local::Mem;
use surrealdb::opt::Config;
use tokio::runtime::Builder;

const DEFAULT_STACK: usize = 2 * 1024 * 1024;

fn run_on_default_stack(query: &'static str) {
	std::thread::Builder::new()
		.stack_size(DEFAULT_STACK)
		.spawn(move || {
			Builder::new_multi_thread()
				.enable_all()
				.thread_stack_size(DEFAULT_STACK)
				.build()
				.unwrap()
				.block_on(async {
					let db = Surreal::new::<Mem>(Config::default()).await.unwrap();
					db.use_ns("blah").use_db("blah").await.unwrap();
					db.query(query).await.unwrap().check().unwrap();
				})
		})
		.unwrap()
		.join()
		.unwrap();
}

#[test]
fn first_define_table_fits_in_a_default_stack() {
	run_on_default_stack("DEFINE TABLE t;");
}

#[test]
fn first_return_fits_in_a_default_stack() {
	run_on_default_stack("RETURN 1;");
}
