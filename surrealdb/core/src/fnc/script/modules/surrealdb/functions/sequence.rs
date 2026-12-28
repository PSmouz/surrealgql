use js::prelude::Async;

use super::fut;
use crate::fnc::script::modules::impl_module_def;

pub struct Package;

// `setval` and `advance_at_least` are lowering targets of the SQL front ends
// (`builtin_paths::is_internal`), so no script can call them either.
impl_module_def!(
	Package,
	"sequence",
	"currval" => fut Async,
	"lastval" => fut Async,
	"nextval" => fut Async
);
