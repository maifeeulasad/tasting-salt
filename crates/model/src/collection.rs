//! Collection, Environment, and Assertion domain types.

use crate::RequestSpec;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Named environment variables (e.g., `dev`, `staging`, `prod`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Environment {
    pub name: String,
    #[serde(default)]
    pub variables: IndexMap<String, Value>,
}

/// Declarative collection of API requests for exploratory and CI testing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Collection {
    #[serde(default = "crate::default_api_version")]
    pub api_version: String,
    #[serde(default = "default_collection_kind")]
    pub kind: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub base_url: Option<String>,
    /// Optional max concurrency for independent requests (default: sequential).
    #[serde(default)]
    pub concurrency: Option<usize>,
    #[serde(default)]
    pub environments: IndexMap<String, IndexMap<String, Value>>,
    #[serde(default)]
    pub requests: Vec<RequestSpec>,
}

fn default_collection_kind() -> String {
    "Collection".to_string()
}

/// Latency threshold constraint used by [`Assertion::LatencyMs`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyConstraint {
    #[serde(default)]
    pub lt: Option<u64>,
    #[serde(default)]
    pub gt: Option<u64>,
}

/// Structured assertion evaluated against a [`crate::RawResponse`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Assertion {
    /// Assert exact HTTP status code: `{ status: 200 }`.
    Status { status: u16 },
    /// Assert a header value (case-insensitive header name): `{ header: "content-type", equals: "application/json" }`.
    Header { header: String, equals: String },
    /// Assert a JSONPath value equals or matches a regex: `{ jsonpath: "$.user.id", equals: 42 }`.
    JsonPath {
        jsonpath: String,
        #[serde(default)]
        equals: Option<Value>,
        #[serde(default)]
        matches: Option<String>,
        #[serde(default)]
        exists: Option<bool>,
    },
    /// Assert response latency bounds: `{ latency_ms: { lt: 500 } }`.
    LatencyMs { latency_ms: LatencyConstraint },
    /// Assert a Rhai boolean expression: `{ expr: "response.status == 200" }`.
    Expr { expr: String },
}

/// Outcome of evaluating a single [`Assertion`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssertionOutcome {
    pub description: String,
    pub passed: bool,
    #[serde(default)]
    pub message: Option<String>,
}
