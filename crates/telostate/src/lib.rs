pub mod custodian;
pub mod dialogue;
mod journal;
pub mod model;
pub mod protocol;
pub mod schema;
pub mod store;

pub use schema::{
    AdditionalPropertiesPolicy, IndexFieldSpec, IndexValueKind, PayloadSchema, ProjectedTargetKind,
    QueryBySchemaFieldRequest, SchemaProjectionMatch, SchemaScalarValue, SchemaSpec, SchemaTarget,
    SchemaValueType,
};
pub use store::{BlobPool, Store, StoredBlob};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum TelostateError {
    #[error("not_found: {0}")]
    NotFound(String),
    #[error("origin_immutable_in_epoch: use advance_epoch to seal a new S0 ({0})")]
    OriginImmutable(String),
    #[error("terminal_state: triad {id} is already {status}")]
    TerminalState { id: String, status: String },
    #[error("evidence_required: condition {0} cannot be satisfied without evidence_ref")]
    EvidenceRequired(String),
    #[error("baseline_regression: S0 invariants regressed on {0}")]
    BaselineRegression(String),
    #[error("unsatisfied_closure_conditions: {0:?}")]
    UnsatisfiedConditions(Vec<String>),
    #[error("revision_conflict: {resource} expected revision {expected}, actual {actual}")]
    RevisionConflict {
        resource: String,
        expected: u64,
        actual: u64,
    },
    #[error("invalid_state_transition: {resource} cannot transition from {from} to {to}")]
    InvalidStateTransition {
        resource: String,
        from: String,
        to: String,
    },
    #[error("schema_validation_failed: schema {schema_id} rejected {target}: {reason}")]
    SchemaValidation {
        schema_id: String,
        target: String,
        reason: String,
    },
    #[error("invalid_argument: {0}")]
    InvalidArgument(String),
    #[error("storage_error: {0}")]
    Storage(#[from] rusqlite::Error),
    #[error("io_error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization_error: {0}")]
    Serialization(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, TelostateError>;
