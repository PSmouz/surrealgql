//! GraphQL support for SurrealDB.
//!
//! This module implements a dynamic GraphQL schema that is generated from the
//! database's table definitions, field types, and access methods. The schema is
//! regenerated whenever the database configuration changes and cached per
//! namespace/database/config combination.
//!
//! ## Architecture
//!
//! The GraphQL subsystem is split into layers:
//!
//! - **Schema generation** ([`schema`]) -- the main entry point that orchestrates building a
//!   complete `async_graphql::dynamic::Schema` from database metadata.
//! - **Names** ([`naming`], [`registry`]) -- makes the names of the API and gives each to one
//!   owner. A definition that has no place in the API is left out and reported.
//! - **Table queries** ([`tables`]) -- generates Query root fields and Object types for each
//!   exposed table, including filter/order types and relation fields.
//! - **Columns** ([`columns`], [`kinds`], [`inputs`], [`ids`]) -- what the fields of a table, the
//!   objects inside it and the edges of a relation show, and what a client writes to them.
//! - **Connections** ([`connections`]) -- lists in pages, with cursors.
//! - **Mutations** ([`mutations`], [`writes`], [`closed`]) -- generates Mutation root fields
//!   (create, update, upsert, delete -- single and bulk).
//! - **Subscriptions** ([`subscriptions`]) -- LIVE queries as Subscription root fields.
//! - **Functions** ([`functions`]) -- exposes user-defined database functions as Query fields.
//! - **Authentication** ([`auth`]) -- generates `signIn` / `signUp` mutations from database access
//!   definitions.
//! - **Relations** ([`relations`]) -- discovers relation tables and provides data structures for
//!   relation field generation.
//! - **Caching** ([`cache`]) -- caches generated schemas keyed by namespace, database, and GraphQL
//!   configuration.
//! - **Execution** ([`exec`]) -- runs the requests of every transport: what happens to a document
//!   first ([`documents`]), the text of a persisted query ([`persisted`]), and the parts of a
//!   response that come later ([`defer`]), which start from what the resolvers have found before
//!   ([`answers`]). The directives the schema has for that are in [`directives`].
//! - **Error handling** ([`error`], [`field_errors`]) -- domain error type ([`GraphqlError`]) with
//!   helper constructors, and what a client learns about a field that failed.
//! - **Utilities** ([`utils`], [`ext`]) -- shared helpers for value conversion and `async_graphql`
//!   extensions.
//!
//! The HTTP layer lives in `surrealdb-server::graphql`, which wraps the schema in an
//! Axum service.
//!
//! ## WASM
//!
//! This module is excluded from WASM targets (`#![cfg(not(target_family = "wasm"))]`)
//! because `async_graphql` and the HTTP serving stack are not compatible with WASM.
#![cfg(not(target_family = "wasm"))]

mod answers;
mod auth;
pub mod cache;
mod closed;
mod columns;
#[cfg(test)]
mod conformance;
mod connections;
mod defer;
mod directives;
mod documents;
pub mod error;
pub mod exec;
mod ext;
mod field_errors;
mod functions;
mod ids;
mod inputs;
mod kinds;
mod mutations;
mod naming;
mod persisted;
mod registry;
mod relations;
pub mod schema;
mod subscriptions;
mod tables;
mod utils;
mod writes;

pub use cache::*;
pub use error::GraphqlError;
pub use exec::{Api, Operation, Part, execute_request};
pub use subscriptions::NotificationRouter;
