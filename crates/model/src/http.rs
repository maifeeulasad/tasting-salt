//! Pure HTTP request and response models with zero I/O dependencies.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Supported HTTP methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum HttpMethod {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
}

impl HttpMethod {
    /// Returns the uppercase HTTP verb string.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
            Self::Head => "HEAD",
            Self::Options => "OPTIONS",
        }
    }
}

/// Authentication strategy attached to a request or collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Auth {
    #[default]
    None,
    Basic {
        username: String,
        password: String,
    },
    Bearer {
        token: String,
    },
    ApiKey {
        key: String,
        value: String,
        #[serde(default)]
        in_query: bool,
    },
    /// OAuth2 client-credentials grant. At execute time the HTTP executor
    /// POSTs `grant_type=client_credentials&...` to `token_url`, caches the
    /// resulting `access_token` by `(token_url, client_id, scope)` until it
    /// nears expiry, and attaches it as `Authorization: Bearer <token>`.
    OAuth2ClientCredentials {
        token_url: String,
        client_id: String,
        client_secret: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        /// Optional `audience` parameter — Auth0 and some other providers
        /// require it alongside client-credentials.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
    },
}

/// HTTP request payload representation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Body {
    #[default]
    None,
    Json(Value),
    Form(IndexMap<String, String>),
    Raw(String),
    /// GraphQL request. Serialized on the wire as
    /// `{"query": ..., "variables": ..., "operationName": ...}` with
    /// `Content-Type: application/json`.
    Graphql(GraphqlBody),
    /// `multipart/form-data` body. Each [`MultipartField`] becomes one part.
    Multipart(Vec<MultipartField>),
}

/// A single part of a [`Body::Multipart`] payload. Either text or a byte blob
/// (base64-encoded on the wire so YAML/JSON authoring is safe).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MultipartField {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// Base64-encoded raw bytes. Takes precedence over `value` when both are set.
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "bytes_base64")]
    pub bytes_base64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "content_type")]
    pub content_type: Option<String>,
}

/// Payload of a [`Body::Graphql`] request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphqlBody {
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variables: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "operationName")]
    pub operation_name: Option<String>,
}

/// Author-facing HTTP request specification (may contain `{{ expr }}` templates).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RequestSpec {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub method: HttpMethod,
    pub url: String,
    #[serde(default)]
    pub headers: IndexMap<String, String>,
    #[serde(default)]
    pub query: IndexMap<String, String>,
    #[serde(default)]
    pub auth: Auth,
    #[serde(default)]
    pub body: Body,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub pre_script: Option<String>,
    #[serde(default)]
    pub post_script: Option<String>,
    #[serde(default)]
    pub assertions: Vec<crate::Assertion>,
}

/// Fully interpolated, ready-to-send HTTP request produced before `HttpExecutor::execute`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PreparedRequest {
    pub method: HttpMethod,
    pub url: String,
    pub headers: IndexMap<String, String>,
    pub query: IndexMap<String, String>,
    pub auth: Auth,
    pub body: Body,
    pub timeout_ms: u64,
}

/// Raw HTTP response returned by `HttpExecutor::execute`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawResponse {
    pub status: u16,
    pub headers: IndexMap<String, String>,
    pub body: String,
    pub latency_ms: u64,
}

impl RawResponse {
    /// Attempts to parse the response body as JSON, returning `Value::Null` on failure.
    pub fn json_or_null(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or(Value::Null)
    }
}
