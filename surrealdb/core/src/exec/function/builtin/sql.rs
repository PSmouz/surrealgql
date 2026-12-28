//! The `sql::*` functions the SQL front ends lower into. They are registered for plans and have
//! no SurrealQL syntax.

use anyhow::Result;

use crate::define_pure_function;
use crate::err::EngineError;
use crate::exec::EvalContext;
use crate::exec::function::{ScalarFunction, Signature};
use crate::exec::ir::iface::Fallibility;
use crate::expr::Kind;
use crate::expr::logical::EffectSet;
use crate::fnc::args::FromArgs;
use crate::val::Value;

define_pure_function!(SqlAtTimeZone, "sql::at_time_zone", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any, zone: Any) -> Any, crate::fnc::sql::at_time_zone);
define_pure_function!(SqlGenerateSeries, "sql::generate_series", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (start: Any, stop: Any, step: Any) -> Any, crate::fnc::sql::generate_series);
define_pure_function!(SqlJsonArrayElements, "sql::json_array_elements", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (doc: Any, as_text: Any) -> Any, crate::fnc::sql::json_array_elements);
define_pure_function!(SqlJsonEachValues, "sql::json_each_values", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (doc: Any, as_text: Any) -> Any, crate::fnc::sql::json_each_values);
define_pure_function!(SqlJsonObjectKeys, "sql::json_object_keys", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (doc: Any) -> Any, crate::fnc::sql::json_object_keys);
define_pure_function!(SqlJsonbContains, "sql::jsonb_contains", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (outer: Any, inner: Any) -> Any, crate::fnc::sql::jsonb_contains);
define_pure_function!(SqlJsonbHasAllKeys, "sql::jsonb_has_all_keys", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (doc: Any, keys: Any) -> Any, crate::fnc::sql::jsonb_has_all_keys);
define_pure_function!(SqlJsonbHasAnyKey, "sql::jsonb_has_any_key", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (doc: Any, keys: Any) -> Any, crate::fnc::sql::jsonb_has_any_key);
define_pure_function!(SqlJsonbHasKey, "sql::jsonb_has_key", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (doc: Any, key: Any) -> Any, crate::fnc::sql::jsonb_has_key);
define_pure_function!(SqlJsonbSet, "sql::jsonb_set", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (target: Any, path: Any, new_value: Any, create_missing: Any) -> Any, crate::fnc::sql::jsonb_set);
define_pure_function!(SqlMysqlBinToUuid, "sql::mysql_bin_to_uuid", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any, swap_flag: Any) -> Any, crate::fnc::sql::mysql_bin_to_uuid);
define_pure_function!(SqlMysqlHex, "sql::mysql_hex", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any) -> Any, crate::fnc::sql::mysql_hex);
define_pure_function!(SqlMysqlUnhex, "sql::mysql_unhex", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any) -> Any, crate::fnc::sql::mysql_unhex);
define_pure_function!(SqlMysqlUuidToBin, "sql::mysql_uuid_to_bin", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any, swap_flag: Any) -> Any, crate::fnc::sql::mysql_uuid_to_bin);
define_pure_function!(SqlNetworkKey, "sql::network_key", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any) -> Any, crate::fnc::sql::network_key);
define_pure_function!(SqlNetworkText, "sql::network_text", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any, ty: Any) -> Any, crate::fnc::sql::network_text);
define_pure_function!(SqlPgDecode, "sql::pg_decode", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (text: Any, fmt: Any) -> Any, crate::fnc::sql::pg_decode);
define_pure_function!(SqlPgDigest, "sql::pg_digest", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (data: Any, alg: Any) -> Any, crate::fnc::sql::pg_digest);
define_pure_function!(SqlPgEncode, "sql::pg_encode", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (data: Any, fmt: Any) -> Any, crate::fnc::sql::pg_encode);
define_pure_function!(SqlPgGenRandomBytes, "sql::pg_gen_random_bytes", effects: EffectSet::ENTROPY, fallibility: Fallibility::VALUE, (count: Any) -> Any, crate::fnc::sql::pg_gen_random_bytes);
define_pure_function!(SqlPgHmac, "sql::pg_hmac", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (data: Any, key: Any, alg: Any) -> Any, crate::fnc::sql::pg_hmac);
define_pure_function!(SqlPgTimezone, "sql::pg_timezone", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (zone: Any, value: Any) -> Any, crate::fnc::sql::pg_timezone);
define_pure_function!(SqlRangeLower, "sql::range_lower", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any) -> Any, crate::fnc::sql::range_lower);
define_pure_function!(SqlRangeUpper, "sql::range_upper", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any) -> Any, crate::fnc::sql::range_upper);
define_pure_function!(SqlRangeOverlaps, "sql::range_overlaps", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (a: Any, b: Any) -> Any, crate::fnc::sql::range_overlaps);
define_pure_function!(SqlRangeContains, "sql::range_contains", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (outer: Any, inner: Any) -> Any, crate::fnc::sql::range_contains);
define_pure_function!(SqlRegexpReplace, "sql::regexp_replace", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (subject: Any, pattern: Any, replacement: Any, global: Any) -> Any, crate::fnc::sql::regexp_replace);
define_pure_function!(SqlStAsText, "sql::st_astext", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any) -> Any, crate::fnc::sql::st_astext);
define_pure_function!(SqlStGeomFromText, "sql::st_geomfromtext", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (wkt: Any, srid: Any) -> Any, crate::fnc::sql::st_geomfromtext);
define_pure_function!(SqlText, "sql::text", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any, ty: Any) -> Any, crate::fnc::sql::text);
define_pure_function!(SqlFit, "sql::fit", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (value: Any, ty: Any, dialect: Any) -> Any, crate::fnc::sql::fit);

#[derive(Debug, Clone, Copy, Default)]
pub struct SqlCheckFkRef;

impl ScalarFunction for SqlCheckFkRef {
	fn name(&self) -> &'static str {
		"sql::check_fk_ref"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sql::check_fk_ref", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_DATA
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("name", Kind::String)
			.arg("initially_deferred", Kind::Bool)
			.arg("child_rid", Kind::Any)
			.arg("column", Kind::String)
			.arg("target_val", Kind::Any)
			.arg("message", Kind::String)
			.returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let frozen = ctx.exec_ctx.ctx();
			let opt = ctx.exec_ctx.options().ok_or_else(|| {
				anyhow::anyhow!(EngineError::Internal(
					"No options available for deferred constraint check".to_string()
				))
			})?;
			let args = FromArgs::from_args("sql::check_fk_ref", args)?;
			crate::fnc::sql::check_fk_ref((frozen, opt), args).await
		})
	}
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SqlCheckFkDelete;

impl ScalarFunction for SqlCheckFkDelete {
	fn name(&self) -> &'static str {
		"sql::check_fk_delete"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sql::check_fk_delete", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_DATA
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("name", Kind::String)
			.arg("initially_deferred", Kind::Bool)
			.arg("parent_rid", Kind::Any)
			.arg("child_table", Kind::String)
			.arg("child_col", Kind::String)
			.arg("message", Kind::String)
			.returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let frozen = ctx.exec_ctx.ctx();
			let opt = ctx.exec_ctx.options().ok_or_else(|| {
				anyhow::anyhow!(EngineError::Internal(
					"No options available for deferred constraint check".to_string()
				))
			})?;
			let args = FromArgs::from_args("sql::check_fk_delete", args)?;
			crate::fnc::sql::check_fk_delete((frozen, opt), args).await
		})
	}
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SqlCheckFkTuple;

impl ScalarFunction for SqlCheckFkTuple {
	fn name(&self) -> &'static str {
		"sql::check_fk_tuple"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sql::check_fk_tuple", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_DATA
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("name", Kind::String)
			.arg("initially_deferred", Kind::Bool)
			.arg("child_rid", Kind::Any)
			.arg("child_cols", Kind::Any)
			.arg("target_table", Kind::String)
			.arg("target_cols", Kind::Any)
			.arg("message", Kind::String)
			.returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let frozen = ctx.exec_ctx.ctx();
			let opt = ctx.exec_ctx.options().ok_or_else(|| {
				anyhow::anyhow!(EngineError::Internal(
					"No options available for deferred constraint check".to_string()
				))
			})?;
			let args = FromArgs::from_args("sql::check_fk_tuple", args)?;
			crate::fnc::sql::check_fk_tuple((frozen, opt), args).await
		})
	}
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SqlCheckFkTupleDelete;

impl ScalarFunction for SqlCheckFkTupleDelete {
	fn name(&self) -> &'static str {
		"sql::check_fk_tuple_delete"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sql::check_fk_tuple_delete", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_DATA
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("name", Kind::String)
			.arg("initially_deferred", Kind::Bool)
			.arg("tables", Kind::Any)
			.arg("parent_vals", Kind::Any)
			.arg("parent_cols", Kind::Any)
			.arg("child_cols", Kind::Any)
			.arg("message", Kind::String)
			.returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let frozen = ctx.exec_ctx.ctx();
			let opt = ctx.exec_ctx.options().ok_or_else(|| {
				anyhow::anyhow!(EngineError::Internal(
					"No options available for deferred constraint check".to_string()
				))
			})?;
			let args = FromArgs::from_args("sql::check_fk_tuple_delete", args)?;
			crate::fnc::sql::check_fk_tuple_delete((frozen, opt), args).await
		})
	}
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SqlForeignKeyChecks;

impl ScalarFunction for SqlForeignKeyChecks {
	fn name(&self) -> &'static str {
		"sql::foreign_key_checks"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sql::foreign_key_checks", Fallibility::INFALLIBLE)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_PRINCIPAL
	}

	fn signature(&self) -> Signature {
		Signature::new().returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let () = FromArgs::from_args("sql::foreign_key_checks", args)?;
			Ok(Value::Bool(ctx.exec_ctx.ctx().foreign_key_checks()))
		})
	}
}

/// The `sql::*` scalar builtins.
pub(super) const SCALARS: &[&dyn ScalarFunction] = &[
	&SqlAtTimeZone,
	&SqlCheckFkDelete,
	&SqlCheckFkRef,
	&SqlCheckFkTuple,
	&SqlCheckFkTupleDelete,
	&SqlFit,
	&SqlForeignKeyChecks,
	&SqlGenerateSeries,
	&SqlJsonArrayElements,
	&SqlJsonEachValues,
	&SqlJsonObjectKeys,
	&SqlJsonbContains,
	&SqlJsonbHasAllKeys,
	&SqlJsonbHasAnyKey,
	&SqlJsonbHasKey,
	&SqlJsonbSet,
	&SqlMysqlBinToUuid,
	&SqlMysqlHex,
	&SqlMysqlUnhex,
	&SqlMysqlUuidToBin,
	&SqlNetworkKey,
	&SqlNetworkText,
	&SqlPgDecode,
	&SqlPgDigest,
	&SqlPgEncode,
	&SqlPgGenRandomBytes,
	&SqlPgHmac,
	&SqlPgTimezone,
	&SqlRangeContains,
	&SqlRangeLower,
	&SqlRangeOverlaps,
	&SqlRangeUpper,
	&SqlRegexpReplace,
	&SqlStAsText,
	&SqlStGeomFromText,
	&SqlText,
];
