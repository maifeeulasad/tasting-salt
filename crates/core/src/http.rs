//! Async HTTP execution trait, `reqwest` implementation, and deterministic mock.

use crate::policy::{AllowAllPolicy, PolicyEnforcer};
use async_trait::async_trait;
use indexmap::IndexMap;
use reqwest::Method;
use salt_error::{Result, SaltError};
use base64::Engine;
use salt_model::{
    Auth, Body, GraphqlBody, HttpMethod, MultipartField, PreparedRequest, RawResponse,
};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Abstraction over outbound HTTP transport so tests can swap in [`MockHttpExecutor`].
#[async_trait]
pub trait HttpExecutor: Send + Sync {
    /// Executes a [`PreparedRequest`] and returns a [`RawResponse`].
    async fn execute(&self, req: &PreparedRequest) -> Result<RawResponse>;
}

/// Production [`HttpExecutor`] backed by `reqwest::Client` and a [`PolicyEnforcer`].
pub struct ReqwestExecutor {
    client: reqwest::Client,
    policy: Arc<dyn PolicyEnforcer>,
    oauth_cache: Mutex<HashMap<OauthKey, OauthToken>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OauthKey {
    token_url: String,
    client_id: String,
    scope: Option<String>,
    audience: Option<String>,
}

#[derive(Debug, Clone)]
struct OauthToken {
    access_token: String,
    expires_at: Instant,
}

impl Default for ReqwestExecutor {
    fn default() -> Self {
        Self::new(Arc::new(AllowAllPolicy))
    }
}

impl ReqwestExecutor {
    /// Constructs a new [`ReqwestExecutor`] enforcing `policy` on every request.
    pub fn new(policy: Arc<dyn PolicyEnforcer>) -> Self {
        let client = reqwest::Client::builder()
            .user_agent("tasting-salt/0.1")
            .build()
            .expect("reqwest client builds");
        Self {
            client,
            policy,
            oauth_cache: Mutex::new(HashMap::new()),
        }
    }

    /// Fetches an OAuth2 client-credentials token, caching it by key until a
    /// 60-second safety margin before its reported expiry.
    async fn oauth_client_credentials(
        &self,
        token_url: &str,
        client_id: &str,
        client_secret: &str,
        scope: Option<&str>,
        audience: Option<&str>,
    ) -> Result<String> {
        let key = OauthKey {
            token_url: token_url.to_string(),
            client_id: client_id.to_string(),
            scope: scope.map(str::to_string),
            audience: audience.map(str::to_string),
        };
        if let Ok(guard) = self.oauth_cache.lock() {
            if let Some(tok) = guard.get(&key) {
                if tok.expires_at > Instant::now() {
                    return Ok(tok.access_token.clone());
                }
            }
        }
        // Token-fetch requests are also egress — enforce the policy on them.
        self.policy.check_egress(token_url)?;

        let mut form: Vec<(&str, &str)> = vec![
            ("grant_type", "client_credentials"),
            ("client_id", client_id),
            ("client_secret", client_secret),
        ];
        if let Some(s) = scope {
            form.push(("scope", s));
        }
        if let Some(a) = audience {
            form.push(("audience", a));
        }
        let resp = self
            .client
            .post(token_url)
            .form(&form)
            .send()
            .await
            .map_err(|e| SaltError::network(format!("oauth2 token fetch to `{token_url}` failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .map_err(|e| SaltError::network(format!("oauth2 read body: {e}")))?;
        if !(200..=299).contains(&status) {
            return Err(SaltError::network(format!(
                "oauth2 token fetch `{token_url}` returned {status}: {body}"
            )));
        }
        let parsed: serde_json::Value = serde_json::from_str(&body)
            .map_err(|e| SaltError::network(format!("oauth2 decode token body: {e}")))?;
        let access_token = parsed
            .get("access_token")
            .and_then(|v| v.as_str())
            .ok_or_else(|| SaltError::network("oauth2 response missing `access_token`"))?
            .to_string();
        let expires_in = parsed.get("expires_in").and_then(|v| v.as_u64()).unwrap_or(300);
        // 60s safety margin so a request in flight doesn't race the expiry.
        let margin = expires_in.saturating_sub(60).max(30);
        let expires_at = Instant::now() + Duration::from_secs(margin);
        if let Ok(mut guard) = self.oauth_cache.lock() {
            guard.insert(
                key,
                OauthToken {
                    access_token: access_token.clone(),
                    expires_at,
                },
            );
        }
        Ok(access_token)
    }
}

#[async_trait]
impl HttpExecutor for ReqwestExecutor {
    async fn execute(&self, req: &PreparedRequest) -> Result<RawResponse> {
        self.policy.check_egress(&req.url)?;

        let method = match req.method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
            HttpMethod::Put => Method::PUT,
            HttpMethod::Patch => Method::PATCH,
            HttpMethod::Delete => Method::DELETE,
            HttpMethod::Head => Method::HEAD,
            HttpMethod::Options => Method::OPTIONS,
        };

        let mut builder = self
            .client
            .request(method, &req.url)
            .timeout(Duration::from_millis(req.timeout_ms));

        for (k, v) in &req.headers {
            builder = builder.header(k.as_str(), v.as_str());
        }

        if !req.query.is_empty() {
            let pairs: Vec<(&str, &str)> = req
                .query
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            builder = builder.query(&pairs);
        }

        match &req.auth {
            Auth::None => {}
            Auth::Basic { username, password } => {
                builder = builder.basic_auth(username, Some(password));
            }
            Auth::Bearer { token } => {
                builder = builder.bearer_auth(token);
            }
            Auth::ApiKey {
                key,
                value,
                in_query,
            } => {
                if *in_query {
                    builder = builder.query(&[(key.as_str(), value.as_str())]);
                } else {
                    builder = builder.header(key.as_str(), value.as_str());
                }
            }
            Auth::OAuth2ClientCredentials {
                token_url,
                client_id,
                client_secret,
                scope,
                audience,
            } => {
                let token = self
                    .oauth_client_credentials(
                        token_url,
                        client_id,
                        client_secret,
                        scope.as_deref(),
                        audience.as_deref(),
                    )
                    .await?;
                builder = builder.bearer_auth(token);
            }
            _ => {}
        }

        builder = match &req.body {
            Body::None => builder,
            Body::Json(val) => builder.json(val),
            Body::Form(form) => builder.form(form),
            Body::Raw(raw) => builder.body(raw.clone()),
            Body::Graphql(gql) => builder.json(&graphql_payload(gql)),
            Body::Multipart(fields) => builder.multipart(build_multipart(fields)?),
            _ => builder,
        };

        let start = Instant::now();
        let resp = builder.send().await.map_err(|e| {
            if e.is_timeout() {
                SaltError::timeout(format!("request to `{}` timed out: {e}", req.url))
            } else {
                SaltError::network(format!("request to `{}` failed: {e}", req.url))
            }
        })?;

        let status = resp.status().as_u16();
        let mut headers = IndexMap::new();
        for (name, val) in resp.headers() {
            if let Ok(s) = val.to_str() {
                headers.insert(name.as_str().to_ascii_lowercase(), s.to_string());
            }
        }

        let body = resp
            .text()
            .await
            .map_err(|e| SaltError::network(format!("failed reading response body: {e}")))?;
        let latency_ms = start.elapsed().as_millis() as u64;

        Ok(RawResponse {
            status,
            headers,
            body,
            latency_ms,
        })
    }
}

/// Serializes a [`GraphqlBody`] into the on-wire JSON shape, omitting
/// `variables` and `operationName` when unset so servers that reject unknown
/// fields (or treat `null` as a legitimate value) stay happy.
fn graphql_payload(gql: &GraphqlBody) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("query".into(), serde_json::Value::String(gql.query.clone()));
    if let Some(vars) = &gql.variables {
        obj.insert("variables".into(), vars.clone());
    }
    if let Some(op) = &gql.operation_name {
        obj.insert("operationName".into(), serde_json::Value::String(op.clone()));
    }
    serde_json::Value::Object(obj)
}

/// Builds a `reqwest::multipart::Form` from author-friendly [`MultipartField`]s.
///
/// Each field becomes one part. `bytes_base64` takes precedence over `value`
/// so a field with both set is treated as a binary upload (base64 is decoded
/// before sending). `filename` promotes a text part to a file part and
/// `content_type` overrides the default.
fn build_multipart(fields: &[MultipartField]) -> Result<reqwest::multipart::Form> {
    let mut form = reqwest::multipart::Form::new();
    for f in fields {
        let mut part = if let Some(encoded) = &f.bytes_base64 {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded.as_bytes())
                .map_err(|e| SaltError::config(format!("multipart field `{}` base64: {e}", f.name)))?;
            reqwest::multipart::Part::bytes(bytes)
        } else {
            reqwest::multipart::Part::text(f.value.clone().unwrap_or_default())
        };
        if let Some(fname) = &f.filename {
            part = part.file_name(fname.clone());
        }
        if let Some(ct) = &f.content_type {
            part = part
                .mime_str(ct)
                .map_err(|e| SaltError::config(format!("multipart field `{}` content_type: {e}", f.name)))?;
        }
        form = form.part(f.name.clone(), part);
    }
    Ok(form)
}

/// Deterministic FIFO mock [`HttpExecutor`] for unit & integration tests.
#[derive(Default)]
pub struct MockHttpExecutor {
    responses: Mutex<VecDeque<Result<RawResponse>>>,
    recorded_requests: Mutex<Vec<PreparedRequest>>,
}

impl MockHttpExecutor {
    /// Creates an empty [`MockHttpExecutor`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueues a [`RawResponse`] to be returned on the next `execute` call.
    pub fn push_response(&self, resp: RawResponse) {
        self.responses
            .lock()
            .expect("lock responses")
            .push_back(Ok(resp));
    }

    /// Enqueues an error to be returned on the next `execute` call.
    pub fn push_error(&self, err: SaltError) {
        self.responses
            .lock()
            .expect("lock responses")
            .push_back(Err(err));
    }

    /// Returns all [`PreparedRequest`]s observed so far.
    pub fn recorded_requests(&self) -> Vec<PreparedRequest> {
        self.recorded_requests
            .lock()
            .expect("lock recorded")
            .clone()
    }
}

#[async_trait]
impl HttpExecutor for MockHttpExecutor {
    async fn execute(&self, req: &PreparedRequest) -> Result<RawResponse> {
        self.recorded_requests
            .lock()
            .expect("lock recorded")
            .push(req.clone());

        self.responses
            .lock()
            .expect("lock responses")
            .pop_front()
            .unwrap_or_else(|| {
                Err(SaltError::internal(
                    "MockHttpExecutor queue exhausted (no response enqueued)",
                ))
            })
    }
}

/// Offline [`HttpExecutor`] that replays recorded [`RawResponse`]s from a prior run.
pub struct ReplayHttpExecutor {
    responses: Mutex<VecDeque<RawResponse>>,
}

impl ReplayHttpExecutor {
    /// Constructs a [`ReplayHttpExecutor`] from an ordered list of recorded responses.
    pub fn from_responses(responses: Vec<RawResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().collect()),
        }
    }

    /// Extracts recorded HTTP responses from a saved [`salt_model::RunResult`].
    pub fn from_run_result(result: &salt_model::RunResult) -> Self {
        let responses = result
            .steps
            .iter()
            .filter_map(|s| s.response.clone())
            .collect();
        Self::from_responses(responses)
    }
}

#[async_trait]
impl HttpExecutor for ReplayHttpExecutor {
    async fn execute(&self, req: &PreparedRequest) -> Result<RawResponse> {
        self.responses
            .lock()
            .expect("lock replay responses")
            .pop_front()
            .ok_or_else(|| {
                SaltError::internal(format!(
                    "replay log exhausted before request `{}` {}",
                    req.method.as_str(),
                    req.url
                ))
            })
    }
}

#[cfg(test)]
mod graphql_tests {
    use super::*;

    #[test]
    fn graphql_payload_shape_matches_spec() {
        let gql = GraphqlBody {
            query: "query Q { me { id } }".into(),
            variables: Some(serde_json::json!({"x": 1})),
            operation_name: Some("Q".into()),
        };
        let v = graphql_payload(&gql);
        assert_eq!(v["query"], "query Q { me { id } }");
        assert_eq!(v["variables"], serde_json::json!({"x": 1}));
        assert_eq!(v["operationName"], "Q");
    }

    #[test]
    fn graphql_payload_omits_unset_fields() {
        let gql = GraphqlBody {
            query: "{ ping }".into(),
            variables: None,
            operation_name: None,
        };
        let v = graphql_payload(&gql);
        let obj = v.as_object().unwrap();
        assert!(!obj.contains_key("variables"));
        assert!(!obj.contains_key("operationName"));
    }
}

#[cfg(test)]
mod multipart_tests {
    use super::*;

    #[test]
    fn multipart_text_field_builds() {
        let fields = vec![MultipartField {
            name: "username".into(),
            value: Some("alice".into()),
            bytes_base64: None,
            filename: None,
            content_type: None,
        }];
        let form = build_multipart(&fields).expect("build");
        // Form itself isn't readable here, but consuming it must not panic.
        drop(form);
    }

    #[test]
    fn multipart_rejects_bad_base64() {
        let fields = vec![MultipartField {
            name: "file".into(),
            value: None,
            bytes_base64: Some("not*valid*base64".into()),
            filename: Some("a.bin".into()),
            content_type: None,
        }];
        let err = build_multipart(&fields).unwrap_err();
        assert!(err.to_string().contains("base64"), "got {err}");
    }

    #[test]
    fn multipart_rejects_bad_mime() {
        let fields = vec![MultipartField {
            name: "f".into(),
            value: Some("x".into()),
            bytes_base64: None,
            filename: None,
            content_type: Some("not a mime".into()),
        }];
        let err = build_multipart(&fields).unwrap_err();
        assert!(err.to_string().contains("content_type"), "got {err}");
    }
}

#[cfg(test)]
mod oauth_tests {
    use super::*;

    #[test]
    fn cache_returns_fresh_token_within_expiry() {
        let exec = ReqwestExecutor::new(Arc::new(AllowAllPolicy));
        let key = OauthKey {
            token_url: "https://example.test/token".into(),
            client_id: "cid".into(),
            scope: None,
            audience: None,
        };
        let token = OauthToken {
            access_token: "abc".into(),
            expires_at: Instant::now() + Duration::from_secs(60),
        };
        exec.oauth_cache.lock().unwrap().insert(key.clone(), token);
        // Lookup hits the cache — expiration in the future keeps it valid.
        let got = exec.oauth_cache.lock().unwrap().get(&key).unwrap().clone();
        assert_eq!(got.access_token, "abc");
        assert!(got.expires_at > Instant::now());
    }

    #[test]
    fn cache_entries_are_scoped_by_client_scope_and_audience() {
        let base = OauthKey {
            token_url: "https://example.test/token".into(),
            client_id: "cid".into(),
            scope: None,
            audience: None,
        };
        let with_scope = OauthKey {
            scope: Some("read".into()),
            ..base.clone()
        };
        let with_aud = OauthKey {
            audience: Some("api://foo".into()),
            ..base.clone()
        };
        assert_ne!(base, with_scope);
        assert_ne!(base, with_aud);
        assert_ne!(with_scope, with_aud);
    }
}
