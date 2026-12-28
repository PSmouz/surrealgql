//! Sequence functions

use anyhow::Result;

use crate::err::EngineError;
use crate::exec::EvalContext;
use crate::exec::function::{ScalarFunction, Signature};
use crate::exec::ir::iface::Fallibility;
use crate::expr::Kind;
use crate::expr::logical::EffectSet;
use crate::fnc::args::FromArgs;
use crate::val::Value;

// =========================================================================
// sequence::nextval - Get the next value from a sequence
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct SequenceNextval;

impl ScalarFunction for SequenceNextval {
	fn name(&self) -> &'static str {
		"sequence::nextval"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sequence::nextval", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::ADVANCES_STATE
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("sequence", Kind::String).returns(Kind::Int)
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
					"No options available for sequence operation".to_string()
				))
			})?;
			let args = FromArgs::from_args("sequence::nextval", args)?;
			crate::fnc::sequence::nextval((frozen, opt), args).await
		})
	}
}

// =========================================================================
// sequence::setval - Reposition a sequence (PostgreSQL setval semantics)
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct SequenceSetval;

impl ScalarFunction for SequenceSetval {
	fn name(&self) -> &'static str {
		"sequence::setval"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sequence::setval", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::ADVANCES_STATE
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("sequence", Kind::String)
			.arg("value", Kind::option(Kind::Int))
			.optional("is_called", Kind::Bool)
			.returns(Kind::Int)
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
					"No options available for sequence operation".to_string()
				))
			})?;
			let args = FromArgs::from_args("sequence::setval", args)?;
			crate::fnc::sequence::setval((frozen, opt), args).await
		})
	}
}

// =========================================================================
// sequence::advance_at_least - Raise sequence position to at least min_next
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct SequenceAdvanceAtLeast;

impl ScalarFunction for SequenceAdvanceAtLeast {
	fn name(&self) -> &'static str {
		"sequence::advance_at_least"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "sequence::advance_at_least", Fallibility::DATA)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::ADVANCES_STATE
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("sequence", Kind::String).arg("min_next", Kind::Int).returns(Kind::Int)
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
					"No options available for sequence operation".to_string()
				))
			})?;
			let args = FromArgs::from_args("sequence::advance_at_least", args)?;
			crate::fnc::sequence::advance_at_least((frozen, opt), args).await
		})
	}
}

// =========================================================================
// sequence::currval - Last value drawn or set for a sequence in this session
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct SequenceCurrval;

impl ScalarFunction for SequenceCurrval {
	fn name(&self) -> &'static str {
		"sequence::currval"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Scalar,
			"sequence::currval",
			Fallibility::CONTEXT.union(Fallibility::DATA)
		)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_EXTERNAL
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("sequence", Kind::String).returns(Kind::Int)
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
					"No options available for sequence operation".to_string()
				))
			})?;
			let args = FromArgs::from_args("sequence::currval", args)?;
			crate::fnc::sequence::currval((frozen, opt), args).await
		})
	}
}

// =========================================================================
// sequence::lastval - currval of the sequence nextval was last called on
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct SequenceLastval;

impl ScalarFunction for SequenceLastval {
	fn name(&self) -> &'static str {
		"sequence::lastval"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Scalar,
			"sequence::lastval",
			Fallibility::CONTEXT.union(Fallibility::DATA)
		)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_EXTERNAL
	}

	fn signature(&self) -> Signature {
		Signature::new().returns(Kind::Int)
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
					"No options available for sequence operation".to_string()
				))
			})?;
			<() as FromArgs>::from_args("sequence::lastval", args)?;
			crate::fnc::sequence::lastval((frozen, opt), ()).await
		})
	}
}

// =========================================================================
// sequence::last_sequence - The sequence nextval was last called on (SQL lowering target)
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct SequenceLastSequence;

impl ScalarFunction for SequenceLastSequence {
	fn name(&self) -> &'static str {
		"sequence::last_sequence"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Scalar,
			"sequence::last_sequence",
			Fallibility::CONTEXT.union(Fallibility::DATA)
		)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_EXTERNAL
	}

	fn signature(&self) -> Signature {
		Signature::new().returns(Kind::String)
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
					"No options available for sequence operation".to_string()
				))
			})?;
			<() as FromArgs>::from_args("sequence::last_sequence", args)?;
			crate::fnc::sequence::last_sequence((frozen, opt), ()).await
		})
	}
}

/// The `sequence::*` scalar builtins.
pub(super) const SCALARS: &[&dyn ScalarFunction] = &[
	&SequenceAdvanceAtLeast,
	&SequenceCurrval,
	&SequenceLastSequence,
	&SequenceLastval,
	&SequenceNextval,
	&SequenceSetval,
];
