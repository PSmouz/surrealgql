//! The CBOR wire format: [`Value`] to and from CBOR bytes, as the RPC layer and the SDK speak it.
//!
//! `cbor` writes and reads the tags of the `cbor` protocol, `*_v2` those of `cbor.2`, which adds
//! the typed numeric tags. A decode turns a record id written as text into a [`RecordId`] only
//! through the [`RecordIdParser`] it is given, since parsing one needs the SurrealQL parser.

mod convert;
#[cfg(test)]
mod oracle;
pub(crate) mod read;
mod write;

pub use convert::{
	Ctx, RequestBlocks, TAG_BIGDECIMAL, TAG_DATE, TAG_F16, TAG_F32, TAG_I8, TAG_I16, TAG_I32,
	TAG_INTERVAL, TAG_REGEX, TAG_TIME, TAG_TIMESTAMP, TAG_U8, TAG_U16, TAG_U32, TAG_U64,
	from_value, from_value_v2, to_request_value, to_value, to_value_v2,
};
pub use read::{MapEntries, map_entries};

pub use crate::RecordIdParser;
use crate::Value;

/// The item at the start of `bytes`, as [`decode`] or [`decode_v2`] reads it with
/// `recursion_limit`, and how many bytes it took.
pub(crate) fn read_item(
	bytes: &[u8],
	recursion_limit: usize,
	v2: bool,
	record_id: Option<RecordIdParser>,
) -> anyhow::Result<(Value, usize)> {
	match read::read(bytes, recursion_limit, v2, record_id) {
		Ok(read) => Ok(read),
		Err(_) => {
			let (item, read) = surrealdb_cbor::parse(bytes, recursion_limit)?;
			let value = match v2 {
				true => to_value_v2(item, record_id)?,
				false => to_value(item, record_id)?,
			};
			Ok((value, read))
		}
	}
}

/// `v` as `cbor` bytes; a value holding a regex, which `cbor` has no form for, is refused.
#[allow(clippy::needless_pass_by_value, reason = "callers hand over the value they encode")]
pub fn encode(v: Value) -> anyhow::Result<Vec<u8>> {
	let mut out = Vec::new();
	write_cbor(&v, &mut out)?;
	Ok(out)
}

/// `v` as `cbor.2` bytes.
#[allow(clippy::needless_pass_by_value, reason = "callers hand over the value they encode")]
pub fn encode_v2(v: Value) -> anyhow::Result<Vec<u8>> {
	let mut out = Vec::new();
	write_cbor_v2(&v, &mut out);
	Ok(out)
}

/// Appends `v` to `out` as `cbor` bytes; a value holding a regex, which `cbor` has no form for,
/// is refused, and `out` is then left as it was.
pub fn write_cbor(v: &Value, out: &mut Vec<u8>) -> anyhow::Result<()> {
	let start = out.len();
	write::write(v, false, out).map_err(|_| {
		out.truncate(start);
		anyhow::anyhow!("Unsupported value type: Regex (cbor.2 carries one as tag {TAG_REGEX})")
	})
}

/// Appends `v` to `out` as `cbor.2` bytes.
pub fn write_cbor_v2(v: &Value, out: &mut Vec<u8>) {
	// `cbor.2` has a form for every value.
	let _ = write::write(v, true, out);
}

/// `v` in plain `cbor` where `cbor` has a form for it, and otherwise in `cbor.2`, with whether
/// the bytes are `cbor.2`. Only a value holding a regex needs `cbor.2`.
pub fn encode_plain_or_v2(v: &Value) -> (Vec<u8>, bool) {
	let mut out = Vec::new();
	if write::write(v, false, &mut out).is_ok() {
		return (out, false);
	}
	out.clear();
	write_cbor_v2(v, &mut out);
	(out, true)
}

/// The `cbor` item at the start of `bytes`; bytes after it are ignored.
pub fn decode(
	bytes: &[u8],
	recursion_limit: usize,
	record_id: Option<RecordIdParser>,
) -> anyhow::Result<Value> {
	let snap = crate::regex_engine::save_decode_budget();
	match read::read(bytes, recursion_limit, false, record_id) {
		Ok((value, _)) => Ok(value),
		Err(e) if crate::regex_engine::decode_budget_exceeded() => Err(e),
		Err(_) => {
			crate::regex_engine::restore_decode_budget(snap);
			decode_tree(bytes, recursion_limit, false, record_id, false)
		}
	}
}

/// The `cbor.2` item at the start of `bytes`; bytes after it are ignored.
pub fn decode_v2(
	bytes: &[u8],
	recursion_limit: usize,
	record_id: Option<RecordIdParser>,
) -> anyhow::Result<Value> {
	let snap = crate::regex_engine::save_decode_budget();
	match read::read(bytes, recursion_limit, true, record_id) {
		Ok((value, _)) => Ok(value),
		Err(e) if crate::regex_engine::decode_budget_exceeded() => Err(e),
		Err(_) => {
			crate::regex_engine::restore_decode_budget(snap);
			decode_tree(bytes, recursion_limit, true, record_id, false)
		}
	}
}

/// `bytes` as exactly one `cbor` item: bytes after the item are an error.
pub fn decode_exact(
	bytes: &[u8],
	recursion_limit: usize,
	record_id: Option<RecordIdParser>,
) -> anyhow::Result<Value> {
	let snap = crate::regex_engine::save_decode_budget();
	match read::read(bytes, recursion_limit, false, record_id) {
		Ok((value, read)) if read == bytes.len() => Ok(value),
		Err(e) if crate::regex_engine::decode_budget_exceeded() => Err(e),
		_ => {
			crate::regex_engine::restore_decode_budget(snap);
			decode_tree(bytes, recursion_limit, false, record_id, true)
		}
	}
}

/// `bytes` as exactly one `cbor.2` item: bytes after the item are an error.
pub fn decode_exact_v2(
	bytes: &[u8],
	recursion_limit: usize,
	record_id: Option<RecordIdParser>,
) -> anyhow::Result<Value> {
	let snap = crate::regex_engine::save_decode_budget();
	match read::read(bytes, recursion_limit, true, record_id) {
		Ok((value, read)) if read == bytes.len() => Ok(value),
		Err(e) if crate::regex_engine::decode_budget_exceeded() => Err(e),
		_ => {
			crate::regex_engine::restore_decode_budget(snap);
			decode_tree(bytes, recursion_limit, true, record_id, true)
		}
	}
}

/// The item at the start of `bytes` parsed whole into a tree and then converted: the definition
/// [`read::read`] answers to, and the route that words the refusal of an item it cannot read.
/// With `exact`, bytes after the item are an error.
fn decode_tree(
	bytes: &[u8],
	recursion_limit: usize,
	v2: bool,
	record_id: Option<RecordIdParser>,
	exact: bool,
) -> anyhow::Result<Value> {
	let (encoding, read) = surrealdb_cbor::parse(bytes, recursion_limit)?;
	anyhow::ensure!(!exact || read == bytes.len(), "bytes after the CBOR item");
	match v2 {
		true => to_value_v2(encoding, record_id),
		false => to_value(encoding, record_id),
	}
}
