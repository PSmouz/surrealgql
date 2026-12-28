//! Borrowed classification of core and layer error types into bounded
//! [`crate::observe::error_class`] constants.
//!
//! Mirrors each layer error's [`common::LeafError::map_kind`] +
//! [`crate::observe::error_class::classify_types_error`] without consuming the
//! error, while preserving the two finer distinctions available before wire
//! conversion:
//!
//! - [`crate::kvs::Error`]: retryable variants → `TXN_CONFLICT`, everything else from the storage
//!   layer → `STORAGE`.
//! - [`crate::kvs::DatastoreError::TransactionTimedout`] → `TXN_TIMEOUT` (distinct from
//!   per-statement `TIMEOUT`).

// Every variant must make its metric-class decision explicitly rather than
// inheriting a catch-all arm.
#![deny(clippy::wildcard_enum_match_arm)]

use common::EngineError;

use crate::api::err::ApiError;
use crate::err::Error;
use crate::iam::PolicyError;
use crate::kvs::{DatastoreError, Error as KvsError};
use crate::observe::error_class::{
	CLIENT, CTX_CANCELLED, INTERNAL, PARSE, PERMISSION, STORAGE, TIMEOUT, TXN_CONFLICT, TXN_TIMEOUT,
};

pub(crate) fn classify_kvs_error(error: &KvsError) -> &'static str {
	if error.is_retryable() {
		TXN_CONFLICT
	} else {
		STORAGE
	}
}

pub(crate) fn classify_policy_error(error: &PolicyError) -> &'static str {
	match error {
		PolicyError::InvalidRole(_)
		| PolicyError::NotAllowed {
			..
		} => PERMISSION,
	}
}

pub(crate) fn classify_engine_error(error: &EngineError) -> &'static str {
	match error {
		EngineError::Unreachable(_) | EngineError::Internal(_) => INTERNAL,
		EngineError::QueryCancelled => CTX_CANCELLED,
		EngineError::QueryTimedout(_) => TIMEOUT,
	}
}

pub(crate) fn classify_core_error(error: &Error) -> &'static str {
	match error {
		Error::Engine(error) => classify_engine_error(error),
		Error::Exec(error) => classify_exec_error(error),
		Error::Catalog(error) => classify_catalog_error(error),
		Error::Idx(error) => classify_idx_error(error),
		Error::ApiError(error) => classify_api_error(error),
		Error::IamError(error) => classify_policy_error(error),
		Error::Kvs(error) => classify_kvs_error(error),
		Error::Http(..) => CLIENT,
		Error::InvalidPath(_) | Error::InvalidUrl(..) => INTERNAL,
	}
}

pub(crate) fn classify_api_error(error: &ApiError) -> &'static str {
	match error {
		ApiError::NotFound
		| ApiError::BodyDecodeFailure
		| ApiError::InvalidApiResponse(_)
		| ApiError::BodyEncodeFailure
		| ApiError::MiddlewareFunctionNotFound {
			..
		} => CLIENT,
		ApiError::PermissionDenied => PERMISSION,
		ApiError::MiddlewareRequestParseFailure {
			..
		}
		| ApiError::FinalActionRequestParseFailure
		| ApiError::InvalidRequestBody
		| ApiError::InvalidFormat
		| ApiError::MissingFormat
		| ApiError::InvalidStatusCode(_)
		| ApiError::InvalidHeaderName(_)
		| ApiError::InvalidHeaderValue {
			..
		}
		| ApiError::HeaderInjectionAttempt(_)
		| ApiError::MissingContentType
		| ApiError::InvalidContentType(_)
		| ApiError::InvalidRequestBodyType {
			..
		}
		| ApiError::RequestBodyNotBinary
		| ApiError::RequestBodyTooLarge(_)
		| ApiError::NoOutputStrategy
		| ApiError::UnsupportedContentType(_) => PARSE,
		ApiError::Unreachable(_) => INTERNAL,
	}
}

pub(crate) fn classify_key_error(error: &crate::key::Error) -> &'static str {
	use crate::key::Error;
	match error {
		Error::Unencodable => CLIENT,
		Error::EmptyFieldName {
			..
		} => PARSE,
		Error::Corrupted(_) => INTERNAL,
	}
}

pub(crate) fn classify_expr_error(error: &crate::expr::Error) -> &'static str {
	use crate::expr::Error;
	match error {
		Error::InvalidContent {
			..
		}
		| Error::InvalidMerge {
			..
		}
		| Error::InvalidPatch(_)
		| Error::ValueTooDeep {
			..
		}
		| Error::Coerce(_)
		| Error::Cast(_)
		| Error::TryAdd(..)
		| Error::TrySub(..)
		| Error::TryMul(..)
		| Error::TryDiv(..)
		| Error::TryRem(..)
		| Error::TryPow(..)
		| Error::TryNeg(_)
		| Error::TryExtend(_)
		| Error::TryFrom(..)
		| Error::ArithmeticOverflow(_)
		| Error::ArithmeticNegativeOverflow(_)
		| Error::DivisionByZero(_) => PARSE,
		Error::Serialization(..)
		| Error::FeatureDisabled {
			..
		} => CLIENT,
		Error::TimestampOverflow(..)
		| Error::PatchTest {
			..
		}
		| Error::InvalidFunctionArguments {
			..
		}
		| Error::InvalidMethodArguments {
			..
		}
		| Error::InvalidRegex(_)
		| Error::IdInvalid {
			..
		}
		| Error::TbInvalid {
			..
		}
		| Error::UnsupportedDestructure {
			..
		}
		| Error::InvalidBytesize => INTERNAL,
	}
}

pub(crate) fn classify_exec_error(error: &crate::exec::Error) -> &'static str {
	use crate::exec::Error;
	match error {
		Error::NsEmpty
		| Error::DbEmpty
		| Error::InvalidParam {
			..
		}
		| Error::AccessUnsupportedAlgorithm
		| Error::AccessRedactedKey {
			..
		}
		| Error::InvalidKnnVector {
			..
		}
		| Error::UncoercibleKnnVector {
			..
		}
		| Error::SchemaClauseEffect {
			..
		}
		| Error::SurrealismReadOnlySideEffect
		| Error::AccessContextNotReadOnly
		| Error::AccessContextRequiresRecord
		| Error::FieldParentUndefined {
			..
		}
		| Error::FieldParentCannotHold {
			..
		}
		| Error::FieldKindCannotHoldChild {
			..
		}
		| Error::TableTypeRelationOverRecord {
			..
		}
		| Error::TableTypeNormalOverEdge {
			..
		}
		| Error::IdComponentUnsupportedKind {
			..
		}
		| Error::ExtensionNeedsTrust
		| Error::BucketNeedsBackend
		| Error::IdComponentNameUnsupported {
			..
		}
		| Error::IdComponentsOnRelation(_)
		| Error::IdComponentsOnView(_)
		| Error::IdComponentsTableConversion {
			..
		}
		| Error::IdFieldSelectPermission(_)
		| Error::IdComponentClash {
			..
		}
		| Error::IdComponentShadowsField {
			..
		}
		| Error::IdComponentNotAField {
			..
		}
		| Error::IdComponentsNonConforming {
			..
		}
		| Error::IdComponentsBodyConflict {
			..
		}
		| Error::IdComponentReadByExisting {
			..
		}
		| Error::IdComponentInUse {
			..
		}
		| Error::IdComponentReadUnresolved {
			..
		}
		| Error::IdComponentReadByExistingUnresolved {
			..
		}
		| Error::IdComponentsUnderWildcardView {
			..
		}
		| Error::IdComponentsOutOfOrderWithoutNames {
			..
		}
		| Error::ViewReadsItself {
			..
		}
		| Error::ComputedFieldReadByView {
			..
		}
		| Error::ComputedFieldReadByViewUnresolved {
			..
		}
		| Error::RecursionCycleWithoutResult {
			..
		}
		| Error::InvalidRecursionModifier {
			..
		} => PARSE,
		Error::Thrown(_)
		| Error::CorruptView {
			..
		} => CLIENT,
		Error::NsNotAllowed {
			..
		}
		| Error::DbNotAllowed {
			..
		} => PERMISSION,
		Error::Unimplemented(_)
		| Error::Query {
			..
		}
		| Error::InvalidFetch {
			..
		}
		| Error::InvalidLimit {
			..
		}
		| Error::InvalidStart {
			..
		}
		| Error::InvalidScript {
			..
		}
		| Error::InvalidModel {
			..
		}
		| Error::InvalidFunction {
			..
		}
		| Error::InvalidControlFlow
		| Error::ComputationDepthExceeded
		| Error::InvalidStatement(_)
		| Error::InvalidStatementTarget {
			..
		}
		| Error::CreateStatement {
			..
		}
		| Error::UpsertStatement {
			..
		}
		| Error::UpdateStatement {
			..
		}
		| Error::RelateStatementIn {
			..
		}
		| Error::RelateStatementId {
			..
		}
		| Error::RelateStatementOut {
			..
		}
		| Error::DeleteStatement {
			..
		}
		| Error::InsertStatement {
			..
		}
		| Error::InsertStatementIn {
			..
		}
		| Error::InsertStatementId {
			..
		}
		| Error::InsertStatementOut {
			..
		}
		| Error::LiveStatement {
			..
		}
		| Error::KillStatement {
			..
		}
		| Error::SingleOnlyOutput
		| Error::ParamPermissions {
			..
		}
		| Error::FunctionPermissions {
			..
		}
		| Error::SetCoerce {
			..
		}
		| Error::ReturnCoerce {
			..
		}
		| Error::PlannerUnsupported {
			..
		}
		| Error::AccessLevelMismatch
		| Error::AccessRecordTokenDurationRequired
		| Error::AccessGrantInvalidSubject
		| Error::AccessGrantRevoked
		| Error::InvalidBound {
			..
		}
		| Error::IdiomRecursionLimitExceeded {
			..
		}
		| Error::UnsupportedRepeatRecurse
		| Error::RecursionInstructionPlanConflict
		| Error::InvalidRecursionTarget {
			..
		}
		| Error::ReferenceTypeConflict(_)
		| Error::ReferenceNestedField(_)
		| Error::MismatchedFieldTypes {
			..
		}
		| Error::ComputedKeywordConflict(_)
		| Error::ComputedNestedFieldConflict(..)
		| Error::ComputedParentFieldConflict(..)
		| Error::ComputedNestedField(_)
		| Error::ComputedFieldCycle(_)
		| Error::IdFieldKeywordConflict(_)
		| Error::IdFieldUnsupportedKind(_)
		| Error::ComputedFieldCannotBeIndexed {
			..
		} => INTERNAL,
	}
}

pub(crate) fn classify_catalog_error(error: &crate::catalog::Error) -> &'static str {
	use crate::catalog::Error;
	match error {
		Error::MigrationNeedsStoredFormat {
			..
		}
		| Error::MigrationAlreadyRun {
			..
		} => PARSE,
		// Every variant of `Entry` and `Layout` maps to `configuration` or
		// `serialization`, both of which classify into `CLIENT`.
		Error::Entry(_)
		| Error::Layout(_)
		| Error::NsNotFound {
			..
		}
		| Error::DbNotFound {
			..
		}
		| Error::TbNotFound {
			..
		}
		| Error::NsAlreadyExists {
			..
		}
		| Error::DbAlreadyExists {
			..
		}
		| Error::TbAlreadyExists {
			..
		} => CLIENT,
		Error::InvalidPath(_)
		| Error::Query {
			..
		}
		| Error::InvalidAggregation {
			..
		}
		| Error::InvalidAggregationSelector {
			..
		}
		| Error::EvNotFound {
			..
		}
		| Error::FcNotFound {
			..
		}
		| Error::MdNotFound {
			..
		}
		| Error::FdNotFound {
			..
		}
		| Error::MlNotFound {
			..
		}
		| Error::NdNotFound {
			..
		}
		| Error::PaNotFound {
			..
		}
		| Error::SeqNotFound {
			..
		}
		| Error::CgNotFound {
			..
		}
		| Error::ApNotFound {
			..
		}
		| Error::AzNotFound {
			..
		}
		| Error::BuNotFound {
			..
		}
		| Error::TyNotFound {
			..
		}
		| Error::IxNotFound {
			..
		}
		| Error::UserRootNotFound {
			..
		}
		| Error::UserNsNotFound {
			..
		}
		| Error::UserDbNotFound {
			..
		}
		| Error::AccessRootNotFound {
			..
		}
		| Error::AccessGrantRootNotFound {
			..
		}
		| Error::AccessNsNotFound {
			..
		}
		| Error::AccessGrantNsNotFound {
			..
		}
		| Error::AccessDbNotFound {
			..
		}
		| Error::AccessGrantDbNotFound {
			..
		}
		| Error::ApAlreadyExists {
			..
		}
		| Error::AzAlreadyExists {
			..
		}
		| Error::BuAlreadyExists {
			..
		}
		| Error::TyAlreadyExists {
			..
		}
		| Error::EvAlreadyExists {
			..
		}
		| Error::FdAlreadyExists {
			..
		}
		| Error::FcAlreadyExists {
			..
		}
		| Error::MdAlreadyExists {
			..
		}
		| Error::IxAlreadyExists {
			..
		}
		| Error::MlAlreadyExists {
			..
		}
		| Error::PaAlreadyExists {
			..
		}
		| Error::CgAlreadyExists {
			..
		}
		| Error::SeqAlreadyExists {
			..
		}
		| Error::UserRootAlreadyExists {
			..
		}
		| Error::UserNsAlreadyExists {
			..
		}
		| Error::UserDbAlreadyExists {
			..
		}
		| Error::AccessRootAlreadyExists {
			..
		}
		| Error::AccessNsAlreadyExists {
			..
		}
		| Error::AccessDbAlreadyExists {
			..
		}
		| Error::AzInUse {
			..
		}
		| Error::ApMethodDuplicate {
			..
		} => INTERNAL,
	}
}

pub(crate) fn classify_buc_error(error: &crate::buc::Error) -> &'static str {
	use crate::buc::Error;
	match error {
		Error::PresignTtlTooLong {
			..
		}
		| Error::PresignMaxSizeTooLarge {
			..
		}
		| Error::PresignExpired
		| Error::ContentTypeUnsupported(_)
		| Error::Presign(_) => PARSE,
		Error::PresignBadSignature | Error::GlobalBackendNeedsRoot => PERMISSION,
		Error::PresignNoSecret | Error::FeatureDisabled => CLIENT,
		Error::ObsError(_)
		| Error::BucketPermissions {
			..
		}
		| Error::FileAccessDenied(_)
		| Error::NoGlobalBucket
		| Error::BucketUnavailable(_)
		| Error::GlobalBucketEnforced
		| Error::InvalidBucketUrl(_)
		| Error::UnsupportedBackend
		| Error::ReadonlyBucket(_)
		| Error::ObjectStoreFailure(..) => INTERNAL,
	}
}

pub(crate) fn classify_idx_error(error: &crate::idx::Error) -> &'static str {
	use crate::idx::Error;
	match error {
		Error::DuplicatedMatchRef {
			..
		}
		| Error::EntryOfUnseenBuild {
			..
		}
		| Error::BlockingBuildAfterWrites {
			..
		}
		| Error::IndexExistsHidden {
			..
		} => PARSE,
		Error::AnnEntryPointUnreadable {
			..
		} => TXN_CONFLICT,
		Error::FeatureDisabled {
			..
		}
		| Error::IndexBuildFailed {
			..
		} => CLIENT,
		Error::NoIndexFoundForMatch {
			..
		}
		| Error::AnalyzerError(_)
		| Error::HighlightError(_)
		| Error::FstError(_)
		| Error::InvalidVectorDimension {
			..
		}
		| Error::InvalidVectorValue(_)
		| Error::IndexExists {
			..
		}
		| Error::FileAccessDenied(_) => INTERNAL,
	}
}

pub(crate) fn classify_doc_error(error: &crate::doc::Error) -> &'static str {
	use crate::doc::Error;
	match error {
		Error::RecordExists {
			..
		}
		| Error::FieldDependencyCycle {
			..
		}
		| Error::IdNotFound {
			..
		} => CLIENT,
		Error::PatchPointerNotAllowed(..) => PERMISSION,
		Error::DeleteRejectedByHiddenReference(..)
		| Error::IdComponentMissing {
			..
		}
		| Error::IdComponentMismatch {
			..
		}
		| Error::IdComponentCoerce {
			..
		}
		| Error::IdComponentArity {
			..
		}
		| Error::EndpointOverride
		| Error::FieldCoerce {
			..
		}
		| Error::FieldSqlType {
			..
		} => PARSE,
		Error::IdMismatch {
			..
		}
		| Error::IdFieldGenerateUnsupported {
			..
		}
		| Error::InOverride
		| Error::OutOverride
		| Error::TableCheck {
			..
		}
		| Error::TableIsView {
			..
		}
		| Error::FieldValue {
			..
		}
		| Error::FieldReadonly {
			..
		}
		| Error::FieldUndefined {
			..
		}
		| Error::DeleteRejectedByReference(..)
		| Error::RefsUpdateFailure(..)
		| Error::EvNamespaceMismatch(..)
		| Error::EvDatabaseMismatch(..)
		| Error::EvReachMaxDepth(..) => INTERNAL,
	}
}

pub(crate) fn classify_datastore_error(error: &DatastoreError) -> &'static str {
	match error {
		DatastoreError::ExpiredSession => PERMISSION,
		DatastoreError::TransactionTimedout(_) => TXN_TIMEOUT,
		DatastoreError::IndexBuildOutlastedTimeout(_) | DatastoreError::LockWaitTimeout => TIMEOUT,
		DatastoreError::IndexBuildWaitCancelled
		| DatastoreError::IndexMaterialiseWaitStopped {
			cancelled: true,
			..
		} => CTX_CANCELLED,
		DatastoreError::SequenceReset
		| DatastoreError::LockNotAvailable
		| DatastoreError::DeadlockDetected => TXN_CONFLICT,
		DatastoreError::RealtimeDisabled
		| DatastoreError::IndexMaterialiseWaitStopped {
			cancelled: false,
			..
		}
		| DatastoreError::TransactionWriteKeysExceeded {
			..
		}
		| DatastoreError::QueryNotExecuted {
			..
		}
		| DatastoreError::CommitWithStatementRunning
		| DatastoreError::SequenceExhausted
		| DatastoreError::FeatureNotEnabled {
			..
		}
		| DatastoreError::FeatureLevelAboveRelease {
			..
		}
		| DatastoreError::FeatureLevelBelowFirst {
			..
		}
		| DatastoreError::FeatureLevelNodeBehind {
			..
		}
		| DatastoreError::FeatureLevelInUse {
			..
		}
		| DatastoreError::FeatureLevelUnset
		| DatastoreError::FeatureLevelMissing
		| DatastoreError::FeatureLevelPinInvalid
		| DatastoreError::StoreReadOnly {
			..
		}
		| DatastoreError::UpgradeFrom3xNotEnabled {
			..
		}
		| DatastoreError::StalenessAboveMaximum {
			..
		}
		| DatastoreError::IsolationNotSupported {
			..
		}
		| DatastoreError::SerializableStaleRead
		| DatastoreError::ReadSnapshotTooStale {
			..
		}
		| DatastoreError::GenerationRingFull {
			..
		}
		| DatastoreError::NoGeneration {
			..
		}
		| DatastoreError::FloorOutsideWindow {
			..
		}
		| DatastoreError::ConformanceStale {
			..
		}
		| DatastoreError::GenerationOccupied {
			..
		} => CLIENT,
		DatastoreError::CorruptedIndex(_)
		| DatastoreError::IndexAlreadyBuilding {
			..
		}
		| DatastoreError::IndexingBuildingCancelled {
			..
		}
		| DatastoreError::InvalidTimeout(_)
		| DatastoreError::QueryBeyondMemoryThreshold
		| DatastoreError::InvalidStorageVersion
		| DatastoreError::StoredModels {
			..
		}
		| DatastoreError::OutdatedStorageVersion {
			..
		}
		| DatastoreError::MigratedBeyondStorageVersion {
			..
		}
		| DatastoreError::MigrationTimedOut {
			..
		}
		| DatastoreError::NotAttachable {
			..
		} => INTERNAL,
	}
}

pub(crate) fn classify_iam_error(error: &crate::iam::Error) -> &'static str {
	use crate::iam::Error;
	match error {
		Error::ExpiredToken
		| Error::InvalidAuth
		| Error::UnexpectedAuth
		| Error::MissingUserOrPass
		| Error::NoSigninTarget
		| Error::InvalidPass
		| Error::TokenMakingFailed
		| Error::InvalidSignup
		| Error::AccessRecordNoSignup
		| Error::AccessRecordNoSignin => PERMISSION,
		Error::NoRecordFound
		| Error::AccessRecordSignupQueryFailed
		| Error::AccessRecordSigninQueryFailed => CLIENT,
		Error::AccessMethodMismatch
		| Error::AccessNotFound
		| Error::AccessInvalidDuration
		| Error::AccessInvalidExpiration
		| Error::AccessBearerMissingKey
		| Error::AccessGrantBearerInvalid => INTERNAL,
		Error::StorageUnavailable {
			retryable: true,
		} => CLIENT,
		Error::StorageUnavailable {
			retryable: false,
		} => INTERNAL,
	}
}

pub(crate) fn classify_capabilities_error(error: &crate::dbs::capabilities::Error) -> &'static str {
	use crate::dbs::capabilities::Error;
	match error {
		Error::ScriptingNotAllowed
		| Error::FunctionNotAllowed(_)
		| Error::NetTargetNotAllowed(_) => PERMISSION,
		Error::HttpDisabled => INTERNAL,
	}
}

pub(crate) fn classify_sort_error(error: &crate::dbs::SortError) -> &'static str {
	use crate::dbs::SortError;
	match error {
		SortError::Io(_) | SortError::OrderingError(_) => INTERNAL,
		SortError::Revision(_) => CLIENT,
	}
}

pub(crate) fn classify_parse_error(error: &crate::syn::ParseError) -> &'static str {
	use crate::syn::ParseError;
	match error {
		ParseError::QueryTooLarge => INTERNAL,
		ParseError::InvalidQuery(_) => PARSE,
	}
}
