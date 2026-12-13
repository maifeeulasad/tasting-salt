//! Request preparation: interpolates `{{ expr }}` templates and resolves `secret:` references.

use crate::secrets::SecretStore;
use indexmap::IndexMap;
use salt_error::Result;
use salt_expr::{EvalScope, ScriptEngine};
use salt_model::{Auth, Body, PreparedRequest, RequestSpec};
use serde_json::Value;

/// Default HTTP request timeout (30 seconds).
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;

/// Interpolates a [`RequestSpec`] against `scope` and `secrets` to produce a [`PreparedRequest`].
pub fn prepare_request(
    spec: &RequestSpec,
    scope: &EvalScope,
    engine: &dyn ScriptEngine,
    secrets: &dyn SecretStore,
) -> Result<PreparedRequest> {
    let url = interpolate_with_secrets(&spec.url, scope, engine, secrets)?;

    let mut headers = IndexMap::with_capacity(spec.headers.len());
    for (k, v) in &spec.headers {
        headers.insert(
            k.clone(),
            interpolate_with_secrets(v, scope, engine, secrets)?,
        );
    }

    let mut query = IndexMap::with_capacity(spec.query.len());
    for (k, v) in &spec.query {
        query.insert(
            k.clone(),
            interpolate_with_secrets(v, scope, engine, secrets)?,
        );
    }

    let auth = match &spec.auth {
        Auth::None => Auth::None,
        Auth::Basic { username, password } => Auth::Basic {
            username: interpolate_with_secrets(username, scope, engine, secrets)?,
            password: interpolate_with_secrets(password, scope, engine, secrets)?,
        },
        Auth::Bearer { token } => Auth::Bearer {
            token: interpolate_with_secrets(token, scope, engine, secrets)?,
        },
        Auth::ApiKey {
            key,
            value,
            in_query,
        } => Auth::ApiKey {
            key: key.clone(),
            value: interpolate_with_secrets(value, scope, engine, secrets)?,
            in_query: *in_query,
        },
        other => other.clone(),
    };

    let body = match &spec.body {
        Body::None => Body::None,
        Body::Json(val) => Body::Json(interpolate_json(val, scope, engine, secrets)?),
        Body::Form(form) => {
            let mut out = IndexMap::with_capacity(form.len());
            for (k, v) in form {
                out.insert(
                    k.clone(),
                    interpolate_with_secrets(v, scope, engine, secrets)?,
                );
            }
            Body::Form(out)
        }
        Body::Raw(raw) => Body::Raw(interpolate_with_secrets(raw, scope, engine, secrets)?),
        other => other.clone(),
    };

    Ok(PreparedRequest {
        method: spec.method,
        url,
        headers,
        query,
        auth,
        body,
        timeout_ms: spec.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS),
    })
}

fn interpolate_with_secrets(
    input: &str,
    scope: &EvalScope,
    engine: &dyn ScriptEngine,
    secrets: &dyn SecretStore,
) -> Result<String> {
    if let Some(secret_key) = input.strip_prefix("secret:") {
        return Ok(secrets.resolve(secret_key.trim())?.expose().to_string());
    }
    engine.interpolate(input, scope)
}

fn interpolate_json(
    val: &Value,
    scope: &EvalScope,
    engine: &dyn ScriptEngine,
    secrets: &dyn SecretStore,
) -> Result<Value> {
    match val {
        Value::String(s) => Ok(Value::String(interpolate_with_secrets(
            s, scope, engine, secrets,
        )?)),
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                out.push(interpolate_json(item, scope, engine, secrets)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), interpolate_json(v, scope, engine, secrets)?);
            }
            Ok(Value::Object(out))
        }
        other => Ok(other.clone()),
    }
}
