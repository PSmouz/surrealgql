//! Draws for the clauses of `DEFINE EXTENSION` whose text the parser checks:
//! the executable, `DIGEST`, `SIGNER`, `CAPABILITIES` and `BINDINGS`.

use arbitrary::{Arbitrary, Result, Unstructured};

use super::{arb_ident, arb_vec1};
use crate::expr::ExtensionBinding;
use crate::expr::extension::SSH_KEY_TYPES;
use crate::val::{Duration, File};

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const FILE_WORD: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-.";

/// Draws a non-empty string of characters from `set`.
fn word<'a>(u: &mut Unstructured<'a>, set: &[u8]) -> Result<String> {
	let chars = arb_vec1(u, |u| u.choose(set).copied())?;
	Ok(chars.into_iter().map(char::from).collect())
}

/// Draws a file a file string can write: a bucket of alphanumerics, `_`, `-`
/// and `.`, and a key of those and `/` that starts with `/` and has at least
/// one character after it.
pub fn arb_file_executable<'a>(u: &mut Unstructured<'a>) -> Result<File> {
	let bucket = word(u, FILE_WORD)?;
	let mut key_chars = FILE_WORD.to_vec();
	key_chars.push(b'/');
	let key = format!("/{}", word(u, &key_chars)?);
	Ok(File {
		bucket,
		key,
	})
}

/// Draws the 32 bytes of a SHA-256 digest.
pub fn arb_sha256<'a>(u: &mut Unstructured<'a>) -> Result<Vec<u8>> {
	Ok(<[u8; 32]>::arbitrary(u)?.to_vec())
}

/// Draws standard, padded base64 with at least one character.
pub fn arb_base64<'a>(u: &mut Unstructured<'a>) -> Result<String> {
	let groups = arb_vec1(u, <[u8; 4]>::arbitrary)?;
	let mut out: String =
		groups.iter().flatten().map(|b| char::from(BASE64[usize::from(b % 64)])).collect();
	let pad = u.int_in_range(0..=2)?;
	out.truncate(out.len() - pad);
	out.extend(std::iter::repeat_n('=', pad));
	Ok(out)
}

/// Draws a non-empty list of base64 strings.
pub fn arb_base64_list<'a>(u: &mut Unstructured<'a>) -> Result<Vec<String>> {
	arb_vec1(u, arb_base64)
}

/// Draws a non-empty string, as `SIGNER { sigstore }` requires of its
/// `issuer` and `identity`.
pub fn arb_non_empty<'a>(u: &mut Unstructured<'a>) -> Result<String> {
	arb_ident(u)
}

/// Draws an optional numeric ID: a non-empty string of decimal digits.
pub fn arb_numeric_id<'a>(u: &mut Unstructured<'a>) -> Result<Option<String>> {
	if u.arbitrary()? {
		Ok(Some(word(u, b"0123456789")?))
	} else {
		Ok(None)
	}
}

/// Draws an SSH public key line, `<type> <base64 key> [comment]`.
pub fn arb_ssh_key_line<'a>(u: &mut Unstructured<'a>) -> Result<String> {
	let kind = u.choose(SSH_KEY_TYPES)?;
	let key = arb_base64(u)?;
	let comment = Option::<String>::arbitrary(u)?;
	Ok(match comment {
		Some(c) => format!("{kind} {key} {c}"),
		None => format!("{kind} {key}"),
	})
}

/// Draws the targets of a capability that lists them: at least one, each
/// non-empty. An empty list is written as `false`.
pub fn arb_targets<'a>(u: &mut Unstructured<'a>) -> Result<Vec<String>> {
	arb_vec1(u, arb_ident)
}

/// Draws a memory limit the grammar can write: a positive signed 64-bit
/// integer.
pub fn arb_memory<'a>(u: &mut Unstructured<'a>) -> Result<Option<u64>> {
	if u.arbitrary()? {
		Ok(Some(u.int_in_range(1..=i64::MAX as u64)?))
	} else {
		Ok(None)
	}
}

/// Draws a positive timeout.
pub fn arb_timeout<'a>(u: &mut Unstructured<'a>) -> Result<Option<Duration>> {
	if u.arbitrary()? {
		let secs = u64::arbitrary(u)?;
		let nanos = u.int_in_range(0..=999_999_999)?;
		let nanos = if secs == 0 && nanos == 0 {
			1
		} else {
			nanos
		};
		Ok(Some(Duration(std::time::Duration::new(secs, nanos))))
	} else {
		Ok(None)
	}
}

/// Draws the entries of `BINDINGS`, each name at most once.
pub fn arb_bindings<'a>(u: &mut Unstructured<'a>) -> Result<Vec<ExtensionBinding>> {
	let mut bindings = Vec::<ExtensionBinding>::arbitrary(u)?;
	let mut seen = std::collections::HashSet::new();
	bindings.retain(|b| seen.insert(b.name.clone()));
	Ok(bindings)
}
