#![allow(clippy::unwrap_used)]
#![recursion_limit = "256"]
#![allow(clippy::absolute_paths)]
#![allow(clippy::print_stdout)]

//! Interleaved A/B plan-time benchmark and phase profiler for a point `WHERE` lookup on a keyed
//! table (`DEFINE FIELD id ON reading TYPE [city: string, time: datetime]`) against an unkeyed
//! twin with a compound index (`DEFINE INDEX by_city_time ON reading FIELDS city, time`).

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use surrealdb_cnf::ConfigMap;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_types::{Datetime, Value, Variables};
use web_time::Instant;

const RECORDS: i64 = 100;

fn env(name: &str, default: usize) -> usize {
	std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[cfg(all(feature = "compile-timers", not(feature = "allocator")))]
mod counting {
	use std::alloc::{GlobalAlloc, Layout, System};
	use std::sync::atomic::{AtomicU64, Ordering};

	pub struct CountingAlloc;

	static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
	static BYTES: AtomicU64 = AtomicU64::new(0);

	fn count(size: usize) {
		ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
		BYTES.fetch_add(size as u64, Ordering::Relaxed);
	}

	pub fn totals() -> (u64, u64) {
		(ALLOCATIONS.load(Ordering::Relaxed), BYTES.load(Ordering::Relaxed))
	}

	unsafe impl GlobalAlloc for CountingAlloc {
		unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
			count(layout.size());
			unsafe { System.alloc(layout) }
		}

		unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
			count(layout.size());
			unsafe { System.alloc_zeroed(layout) }
		}

		unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
			unsafe { System.dealloc(ptr, layout) }
		}

		unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
			count(new_size);
			unsafe { System.realloc(ptr, layout, new_size) }
		}
	}
}

#[cfg(all(feature = "compile-timers", not(feature = "allocator")))]
#[global_allocator]
static ALLOCATOR: counting::CountingAlloc = counting::CountingAlloc;

#[cfg(feature = "compile-timers")]
mod phases {
	use std::collections::HashMap;
	use std::sync::atomic::{AtomicBool, Ordering};
	use std::sync::{LazyLock, Mutex, Once};

	use tracing::field::{Field, Visit};
	use tracing::subscriber::Interest;
	use tracing::{Event, Metadata, Subscriber};
	use tracing_subscriber::layer::{Context, SubscriberExt};
	use tracing_subscriber::{Layer, registry};

	const TARGET_PREFIX: &str = "surrealdb::compile::";
	pub use surrealdb_core::COMPILE_PHASES as PHASES;

	#[derive(Default)]
	pub struct Collected {
		pub phases: HashMap<&'static str, (u64, u64)>,
		pub request_nanos: u64,
		pub requests: u64,
		pub events: u64,
		pub catalog_reads: u64,
		pub egraph_events: u64,
		pub egraph_nodes: u64,
		pub egraph_iterations: u64,
	}

	static COLLECTED: LazyLock<Mutex<Collected>> = LazyLock::new(Mutex::default);
	static ACTIVE: AtomicBool = AtomicBool::new(false);

	pub fn install() {
		static INSTALLED: Once = Once::new();
		INSTALLED.call_once(|| {
			let subscriber = registry().with(PhaseLayer);
			let _ = tracing::subscriber::set_global_default(subscriber);
		});
	}

	pub fn start() {
		*COLLECTED.lock().unwrap() = Collected::default();
		ACTIVE.store(true, Ordering::SeqCst);
	}

	pub fn stop() -> Collected {
		ACTIVE.store(false, Ordering::SeqCst);
		std::mem::take(&mut *COLLECTED.lock().unwrap())
	}

	struct PhaseLayer;

	impl<S: Subscriber> Layer<S> for PhaseLayer {
		fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
			if metadata.target().starts_with(TARGET_PREFIX) {
				Interest::sometimes()
			} else {
				Interest::never()
			}
		}

		fn enabled(&self, metadata: &Metadata<'_>, _ctx: Context<'_, S>) -> bool {
			ACTIVE.load(Ordering::Relaxed) && metadata.target().starts_with(TARGET_PREFIX)
		}

		fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
			let mut fields = Fields::default();
			event.record(&mut fields);
			let mut collected = COLLECTED.lock().unwrap();
			collected.events += 1;
			let target = event.metadata().target();
			if target == "surrealdb::compile::phase" {
				if let Some(name) = fields.phase {
					let entry = collected.phases.entry(name).or_default();
					entry.0 += fields.nanos;
					entry.1 += 1;
				}
			} else if target == "surrealdb::compile::request" {
				collected.request_nanos += fields.nanos;
				collected.requests += 1;
			} else if target == "surrealdb::compile::catalog_reads" {
				collected.catalog_reads += fields.count;
			} else if target == "surrealdb::compile::egraph" {
				collected.egraph_events += 1;
				collected.egraph_nodes += fields.nodes;
				collected.egraph_iterations += fields.iterations;
			}
		}
	}

	#[derive(Default)]
	struct Fields {
		phase: Option<&'static str>,
		nanos: u64,
		count: u64,
		nodes: u64,
		iterations: u64,
	}

	impl Visit for Fields {
		fn record_u64(&mut self, field: &Field, value: u64) {
			let name = field.name();
			if name == "nanos" {
				self.nanos = value;
			} else if name == "count" {
				self.count = value;
			} else if name == "nodes" {
				self.nodes = value;
			} else if name == "iterations" {
				self.iterations = value;
			}
		}

		fn record_str(&mut self, field: &Field, value: &str) {
			if field.name() == "phase" {
				self.phase = PHASES.iter().copied().find(|name| *name == value);
			}
		}

		fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {}
	}
}

async fn setup_pair(
	cache_size: Option<&str>,
) -> ((Arc<Datastore>, Session), (Arc<Datastore>, Session)) {
	let build_one = |ddl: &'static str| async move {
		let mut config = ConfigMap::empty();
		if let Some(size) = cache_size {
			config = config.with_key_value("statement_cache_size", size);
		}
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_capabilities(Capabilities::all())
			.with_config(config)
			.build_with_path("memory")
			.await
			.unwrap();
		let ses = Session::owner().with_ns("bench").with_db("bench");
		for r in ds
			.execute(
				"DEFINE NAMESPACE bench; USE NS bench; DEFINE DATABASE bench;",
				&Session::owner(),
				None,
			)
			.await
			.unwrap()
		{
			r.result.unwrap();
		}
		for r in ds.execute(ddl, &ses, None).await.unwrap() {
			r.result.unwrap();
		}
		let populate = format!(
			"FOR $i IN 0..{RECORDS} {{ \
			 CREATE reading SET \
			 city = string::concat('city-', $i % 10), \
			 time = time::from_secs(1704067200 + $i), \
			 temp = 20.5, \
			 humidity = 55 \
			 RETURN NONE; \
			 }};"
		);
		for r in ds.execute(&populate, &ses, None).await.unwrap() {
			r.result.unwrap();
		}
		(ds, ses)
	};
	let keyed = build_one(
		"DEFINE TABLE reading SCHEMALESS; \
		 DEFINE FIELD id ON reading TYPE [city: string, time: datetime];",
	)
	.await;
	let unkeyed = build_one(
		"DEFINE TABLE reading SCHEMALESS; \
		 DEFINE INDEX by_city_time ON reading FIELDS city, time;",
	)
	.await;
	(keyed, unkeyed)
}

fn vars_for(step: usize) -> (String, Datetime, Variables) {
	let idx = (step as i64) % RECORDS;
	let city = format!("city-{}", idx % 10);
	// Step advances monotonically so each call presents a distinct `(city, time)` pair.
	let secs = 1_704_067_200_i64 + (step as i64);
	let dt = Datetime::from(Utc.timestamp_opt(secs, 0).single().unwrap());
	let mut vars = Variables::new();
	vars.insert("c", city.clone());
	vars.insert("t", Value::Datetime(dt));
	(city, dt, vars)
}

fn vars_hit(step: usize) -> Variables {
	let idx = (step as i64) % RECORDS;
	let city = format!("city-{}", idx % 10);
	let secs = 1_704_067_200_i64 + idx;
	let dt = Datetime::from(Utc.timestamp_opt(secs, 0).single().unwrap());
	let mut vars = Variables::new();
	vars.insert("c", city);
	vars.insert("t", Value::Datetime(dt));
	vars
}

#[derive(Clone, Copy)]
enum Mode {
	/// Parameters `$c`, `$t` with unique timestamp every call (misses value-specialised cache).
	ParamsFresh,
	/// Parameters `$c`, `$t` hitting one of the 100 stored rows (with statement_cache_size = 0).
	ParamsHitNoCache,
	/// Literal `city` and `time` in SQL text.
	LiteralsFresh,
}

async fn run_one(ds: &Datastore, ses: &Session, template: &str, mode: Mode, step: usize) -> f64 {
	match mode {
		Mode::ParamsFresh => {
			let (_, _, vars) = vars_for(step);
			let start = Instant::now();
			let mut res = ds.execute(template, ses, Some(vars)).await.unwrap();
			let val = res.remove(0).result.unwrap();
			let ns = start.elapsed().as_nanos() as f64;
			std::hint::black_box(val);
			ns / 1000.0
		}
		Mode::ParamsHitNoCache => {
			let vars = vars_hit(step);
			let start = Instant::now();
			let mut res = ds.execute(template, ses, Some(vars)).await.unwrap();
			let val = res.remove(0).result.unwrap();
			let ns = start.elapsed().as_nanos() as f64;
			if step == 0 {
				assert!(
					matches!(&val, Value::Array(rows) if rows.len() == 1),
					"expected 1 row, got {val:?}"
				);
			}
			std::hint::black_box(val);
			ns / 1000.0
		}
		Mode::LiteralsFresh => {
			let idx = (step as i64) % RECORDS;
			let city = format!("city-{}", idx % 10);
			let secs = 1_704_067_200_i64 + (step as i64);
			let dt = Utc.timestamp_opt(secs, 0).single().unwrap().to_rfc3339();
			let sql = template.replace("{c}", &city).replace("{t}", &dt);
			let start = Instant::now();
			let mut res = ds.execute(&sql, ses, None).await.unwrap();
			let val = res.remove(0).result.unwrap();
			let ns = start.elapsed().as_nanos() as f64;
			std::hint::black_box(val);
			ns / 1000.0
		}
	}
}

fn summarize(samples: &mut [f64]) -> (f64, f64, f64, f64) {
	samples.sort_by(f64::total_cmp);
	let n = samples.len();
	let mean = samples.iter().sum::<f64>() / n as f64;
	let p10 = samples[n / 10];
	let median = samples[n / 2];
	let p90 = samples[n * 9 / 10];
	(mean, median, p10, p90)
}

async fn interleaved_ab(
	label: &str,
	keyed: &(Arc<Datastore>, Session),
	unkeyed: &(Arc<Datastore>, Session),
	template: &str,
	mode: Mode,
) {
	let rounds = env("BENCH_ROUNDS", 1_500);
	let warmup = env("BENCH_WARMUP", 200);
	let mut keyed_samples = Vec::with_capacity(rounds * 2);
	let mut unkeyed_samples = Vec::with_capacity(rounds * 2);
	let mut step = 0usize;
	for r in 0..(warmup + rounds) {
		// ABBA interleaving per round to cancel drift and turbo/thermal effects.
		let ka1 = run_one(&keyed.0, &keyed.1, template, mode, step).await;
		let ub1 = run_one(&unkeyed.0, &unkeyed.1, template, mode, step).await;
		step += 1;
		let ub2 = run_one(&unkeyed.0, &unkeyed.1, template, mode, step).await;
		let ka2 = run_one(&keyed.0, &keyed.1, template, mode, step).await;
		step += 1;
		if r >= warmup {
			keyed_samples.push(ka1);
			keyed_samples.push(ka2);
			unkeyed_samples.push(ub1);
			unkeyed_samples.push(ub2);
		}
	}
	let (k_mean, k_med, k_p10, k_p90) = summarize(&mut keyed_samples);
	let (u_mean, u_med, u_p10, u_p90) = summarize(&mut unkeyed_samples);
	println!("=== {label} ({} samples/arm, ABBA interleaved) ===", keyed_samples.len());
	println!(
		"  keyed   : mean {k_mean:7.2} us | median {k_med:7.2} us (p10 {k_p10:6.2}, p90 {k_p90:6.2})"
	);
	println!(
		"  unkeyed : mean {u_mean:7.2} us | median {u_med:7.2} us (p10 {u_p10:6.2}, p90 {u_p90:6.2})"
	);
	println!("  delta   : mean {:+7.2} us | median {:+7.2} us", k_mean - u_mean, k_med - u_med);
}

#[cfg(feature = "compile-timers")]
async fn profile_arm(
	arm_label: &str,
	pair: &(Arc<Datastore>, Session),
	template: &str,
	mode: Mode,
	first_step: usize,
	iters: usize,
) {
	for i in 0..20 {
		let _ = run_one(&pair.0, &pair.1, template, mode, first_step + i).await;
	}
	#[cfg(not(feature = "allocator"))]
	let (a0, b0) = counting::totals();
	for i in 0..iters {
		let _ = run_one(&pair.0, &pair.1, template, mode, first_step + 100 + i).await;
	}
	#[cfg(not(feature = "allocator"))]
	let (a1, b1) = counting::totals();

	phases::start();
	let wall_start = Instant::now();
	for i in 0..iters {
		let _ = run_one(&pair.0, &pair.1, template, mode, first_step + 10_000 + i).await;
	}
	let wall = wall_start.elapsed();
	let collected = phases::stop();
	let n = iters as f64;
	println!("--- Profile: {arm_label} ({iters} executions) ---");
	#[cfg(not(feature = "allocator"))]
	println!(
		"  allocs/exec: {:6.1} | bytes/exec: {:8.1}",
		(a1 - a0) as f64 / n,
		(b1 - b0) as f64 / n
	);
	println!(
		"  request compile: {:7.2} us/exec | wall: {:7.2} us/exec | catalog_reads/exec: {:.2} | egraph: {} runs ({} nodes, {} iters)",
		collected.request_nanos as f64 / n / 1000.0,
		wall.as_nanos() as f64 / n / 1000.0,
		collected.catalog_reads as f64 / n,
		collected.egraph_events,
		collected.egraph_nodes,
		collected.egraph_iterations,
	);
	for phase in phases::PHASES {
		if let Some((nanos, events)) = collected.phases.get(phase) {
			println!(
				"    {phase:<9}: {:7.2} us/exec  ({:.2} events/exec)",
				*nanos as f64 / n / 1000.0,
				*events as f64 / n
			);
		}
	}
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
	#[cfg(feature = "compile-timers")]
	phases::install();

	let (keyed_nocache, unkeyed_nocache) = setup_pair(Some("0")).await;
	let (keyed_default, unkeyed_default) = setup_pair(None).await;

	// Print EXPLAIN for both arms first so we verify the exact chosen access paths!
	for (name, (ds, ses)) in [("keyed", &keyed_nocache), ("unkeyed", &unkeyed_nocache)] {
		let vars = vars_hit(0);
		let mut res = ds
			.execute(
				"SELECT * FROM reading WHERE city = $c AND time = $t EXPLAIN;",
				ses,
				Some(vars),
			)
			.await
			.unwrap();
		println!("EXPLAIN ({name}): {}", res.remove(0).result.unwrap().to_sql());
	}

	use surrealdb_types::ToSql;

	interleaved_ab(
		"SELECT * WHERE city = $c AND time = $t (cache=0, hit)",
		&keyed_nocache,
		&unkeyed_nocache,
		"SELECT * FROM reading WHERE city = $c AND time = $t;",
		Mode::ParamsHitNoCache,
	)
	.await;

	interleaved_ab(
		"SELECT temp WHERE city = $c AND time = $t (no component projected, cache=0, hit)",
		&keyed_nocache,
		&unkeyed_nocache,
		"SELECT temp FROM reading WHERE city = $c AND time = $t;",
		Mode::ParamsHitNoCache,
	)
	.await;

	interleaved_ab(
		"SELECT * WHERE city = $c AND time = $t (default cache, fresh params)",
		&keyed_default,
		&unkeyed_default,
		"SELECT * FROM reading WHERE city = $c AND time = $t;",
		Mode::ParamsFresh,
	)
	.await;

	interleaved_ab(
		"SELECT * WHERE city = '<c>' AND time = d'<t>' (default cache, fresh literals)",
		&keyed_default,
		&unkeyed_default,
		"SELECT * FROM reading WHERE city = '{c}' AND time = d'{t}';",
		Mode::LiteralsFresh,
	)
	.await;

	#[cfg(feature = "compile-timers")]
	{
		let iters = env("BENCH_PROFILE_ITERS", 500);
		println!();
		profile_arm(
			"keyed   SELECT * (cache=0, hit)",
			&keyed_nocache,
			"SELECT * FROM reading WHERE city = $c AND time = $t;",
			Mode::ParamsHitNoCache,
			50_000,
			iters,
		)
		.await;
		profile_arm(
			"unkeyed SELECT * (cache=0, hit)",
			&unkeyed_nocache,
			"SELECT * FROM reading WHERE city = $c AND time = $t;",
			Mode::ParamsHitNoCache,
			50_000,
			iters,
		)
		.await;
		profile_arm(
			"keyed   SELECT temp (no component projected, cache=0, hit)",
			&keyed_nocache,
			"SELECT temp FROM reading WHERE city = $c AND time = $t;",
			Mode::ParamsHitNoCache,
			60_000,
			iters,
		)
		.await;
		profile_arm(
			"unkeyed SELECT temp (no component projected, cache=0, hit)",
			&unkeyed_nocache,
			"SELECT temp FROM reading WHERE city = $c AND time = $t;",
			Mode::ParamsHitNoCache,
			60_000,
			iters,
		)
		.await;
	}
}
