use std::sync::Once;

pub(crate) use surrealdb_iam::*;

pub mod access;
pub mod base;
pub mod check;
pub mod clear;
pub(crate) mod config;
mod error;
pub mod issue;
#[cfg(feature = "jwks")]
pub mod jwks;
pub mod reset;
pub mod signin;
pub mod signup;
pub mod token;
pub mod verify;

pub(crate) use error::Error;

use crate::catalog;

fn algorithm_to_jwt_algorithm(alg: catalog::Algorithm) -> jsonwebtoken::Algorithm {
	match alg {
		catalog::Algorithm::Hs256 => jsonwebtoken::Algorithm::HS256,
		catalog::Algorithm::Hs384 => jsonwebtoken::Algorithm::HS384,
		catalog::Algorithm::Hs512 => jsonwebtoken::Algorithm::HS512,
		catalog::Algorithm::EdDSA => jsonwebtoken::Algorithm::EdDSA,
		catalog::Algorithm::Es256 => jsonwebtoken::Algorithm::ES256,
		catalog::Algorithm::Es384 => jsonwebtoken::Algorithm::ES384,
		catalog::Algorithm::Es512 => {
			static ES512_WARN: Once = Once::new();
			ES512_WARN.call_once(|| {
				warn!("ES512 is not currently supported by the underlying cryptography library and will fall back to ES384. Please update your access definition to use ES384 or another supported algorithm.");
			});
			jsonwebtoken::Algorithm::ES384
		}
		catalog::Algorithm::Ps256 => jsonwebtoken::Algorithm::PS256,
		catalog::Algorithm::Ps384 => jsonwebtoken::Algorithm::PS384,
		catalog::Algorithm::Ps512 => jsonwebtoken::Algorithm::PS512,
		catalog::Algorithm::Rs256 => jsonwebtoken::Algorithm::RS256,
		catalog::Algorithm::Rs384 => jsonwebtoken::Algorithm::RS384,
		catalog::Algorithm::Rs512 => jsonwebtoken::Algorithm::RS512,
	}
}

/// Returns true if the error is an expired-token auth error (e.g. from `verify::token`).
///
/// Authentication failures are always raised bare into `anyhow` - no core
/// `Error` variant wraps them - so a single downcast sees every occurrence.
pub fn is_expired_token_error(e: &anyhow::Error) -> bool {
	matches!(e.downcast_ref::<Error>(), Some(Error::ExpiredToken))
}

/// Context marker attached when storage fails after a `SIGNUP` clause has
/// already committed its record write, so transports suppress `Retry-After`
/// and callers do not auto-replay a non-idempotent signup.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("The storage engine became unavailable after signup committed")]
pub(crate) struct PostSignupStorageUnavailable;

/// Returns `Some(retryable)` when `e` reports transient storage unavailability
/// during authentication, or `None` for rejected credentials, transaction
/// conflicts, client validation errors, and persistent internal errors.
pub fn storage_unavailable_retryable(e: &anyhow::Error) -> Option<bool> {
	if let Some(Error::StorageUnavailable {
		retryable,
	}) = e.downcast_ref::<Error>()
	{
		return Some(*retryable);
	}
	let raw_unavailable = if let Some(kvs_err) = crate::kvs::storage_error(e) {
		match kvs_err {
			crate::kvs::Error::Datastore(_)
			| crate::kvs::Error::ConnectionFailed(_)
			| crate::kvs::Error::Shutdown
			| crate::kvs::Error::Transaction(_)
			| crate::kvs::Error::CommitOutcomeUnknown(_)
			| crate::kvs::Error::TransactionReadonly => true,
			crate::kvs::Error::TransactionConflict(_)
			| crate::kvs::Error::ReadAndDeleteOnly
			| crate::kvs::Error::Internal(_)
			| crate::kvs::Error::TransactionTooLarge
			| crate::kvs::Error::TransactionRangeTooLarge(_)
			| crate::kvs::Error::TransactionKeyTooLarge
			| crate::kvs::Error::TransactionFinished
			| crate::kvs::Error::NoSavepoint
			| crate::kvs::Error::TransactionConditionNotMet
			| crate::kvs::Error::TransactionKeyAlreadyExists
			| crate::kvs::Error::DeferredKeyExists {
				..
			}
			| crate::kvs::Error::UnsupportedVersionedQueries
			| crate::kvs::Error::UnsupportedLockedReads
			| crate::kvs::Error::TimestampInvalid(_)
			| crate::kvs::Error::CompactionNotSupported
			| crate::kvs::Error::RangeDestroyNotSupported => false,
		}
	} else if let Some(ds_err) =
		e.chain().find_map(|err| err.downcast_ref::<crate::kvs::DatastoreError>())
	{
		matches!(
			ds_err,
			crate::kvs::DatastoreError::ReadSnapshotTooStale { .. }
				| crate::kvs::DatastoreError::TransactionTimedout(_)
		)
	} else {
		false
	};
	if !raw_unavailable {
		return None;
	}
	let non_retryable = crate::kvs::is_indeterminate_commit(e)
		|| e.downcast_ref::<PostSignupStorageUnavailable>().is_some();
	Some(!non_retryable)
}

/// Returns `true` when `e` reports transient storage unavailability during an
/// authentication read or check.
pub fn is_storage_unavailable(e: &anyhow::Error) -> bool {
	storage_unavailable_retryable(e).is_some()
}

/// Replaces raw storage-layer errors escaping an IAM entrypoint with an opaque
/// [`Error::StorageUnavailable`] unless `insecure_forward_access_errors` is set,
/// keeping backend topology and engine details server-side across RPC, WebSocket,
/// HTTP, and embedded transports.
pub(crate) fn sanitize_storage_error(
	kvs: &crate::kvs::Datastore,
	e: anyhow::Error,
) -> anyhow::Error {
	if kvs.config().iam.insecure_forward_access_errors {
		return e;
	}
	if matches!(e.downcast_ref::<Error>(), Some(Error::StorageUnavailable { .. })) {
		return e;
	}
	if let Some(retryable) = storage_unavailable_retryable(&e) {
		debug!("Storage unavailable during authentication: {e}");
		return anyhow::Error::new(Error::StorageUnavailable {
			retryable,
		});
	}
	e
}
