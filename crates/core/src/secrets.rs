//! Secret resolution trait and built-in implementations.

use salt_error::{Result, SaltError};
use salt_model::SecretString;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Resolves secret references (e.g. `API_TOKEN` or `vault:prod/stripe`) at runtime.
pub trait SecretStore: Send + Sync {
    /// Resolves a secret by key, returning a [`SecretString`].
    fn resolve(&self, key: &str) -> Result<SecretString>;
}

/// Resolves secrets from process environment variables (`std::env::var`).
#[derive(Debug, Default, Clone, Copy)]
pub struct EnvSecretStore;

impl SecretStore for EnvSecretStore {
    fn resolve(&self, key: &str) -> Result<SecretString> {
        std::env::var(key)
            .map(SecretString::new)
            .map_err(|_| SaltError::secret(format!("environment secret `{key}` is not set")))
    }
}

/// In-memory [`SecretStore`] for deterministic unit and integration tests.
#[derive(Debug, Default, Clone)]
pub struct MemorySecretStore {
    secrets: HashMap<String, String>,
}

impl MemorySecretStore {
    /// Creates an empty [`MemorySecretStore`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces a secret entry.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.secrets.insert(key.into(), value.into());
    }
}

impl SecretStore for MemorySecretStore {
    fn resolve(&self, key: &str) -> Result<SecretString> {
        self.secrets
            .get(key)
            .cloned()
            .map(SecretString::new)
            .ok_or_else(|| SaltError::secret(format!("secret `{key}` not found")))
    }
}

/// Tracks resolved secret values and scrubs them from logs, events, and JSON payloads.
#[derive(Debug, Default)]
pub struct SecretRedactor {
    values: RwLock<Vec<String>>,
}

impl SecretRedactor {
    /// Creates an empty [`SecretRedactor`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a secret plaintext to be redacted from future outputs.
    pub fn register(&self, secret: &SecretString) {
        let raw = secret.expose();
        if raw.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.values.write() {
            if !guard.iter().any(|s| s == raw) {
                guard.push(raw.to_string());
            }
        }
    }

    /// Replaces all registered secret substrings with `[REDACTED]`.
    pub fn redact_str(&self, input: &str) -> String {
        let Ok(guard) = self.values.read() else {
            return input.to_string();
        };
        let mut out = input.to_string();
        for secret in guard.iter() {
            if out.contains(secret.as_str()) {
                out = out.replace(secret.as_str(), "[REDACTED]");
            }
        }
        out
    }

    /// Recursively redacts registered secrets inside a JSON [`Value`].
    pub fn redact_json(&self, val: &mut Value) {
        match val {
            Value::String(s) => *s = self.redact_str(s),
            Value::Array(arr) => {
                for item in arr {
                    self.redact_json(item);
                }
            }
            Value::Object(map) => {
                for (_, v) in map.iter_mut() {
                    self.redact_json(v);
                }
            }
            _ => {}
        }
    }
}

/// Decorator [`SecretStore`] that records every resolved secret into a [`SecretRedactor`].
pub struct RedactingSecretStore {
    inner: Arc<dyn SecretStore>,
    redactor: Arc<SecretRedactor>,
}

impl RedactingSecretStore {
    /// Wraps `inner` so all resolved secrets are automatically registered in `redactor`.
    pub fn new(inner: Arc<dyn SecretStore>, redactor: Arc<SecretRedactor>) -> Self {
        Self { inner, redactor }
    }
}

impl SecretStore for RedactingSecretStore {
    fn resolve(&self, key: &str) -> Result<SecretString> {
        let secret = self.inner.resolve(key)?;
        self.redactor.register(&secret);
        Ok(secret)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redacting_secret_store_scrubs_resolved_secrets() {
        let mut mem = MemorySecretStore::new();
        mem.insert("STRIPE_KEY", "sk_live_12345");
        let redactor = Arc::new(SecretRedactor::new());
        let store = RedactingSecretStore::new(Arc::new(mem), redactor.clone());

        let resolved = store.resolve("STRIPE_KEY").expect("resolve");
        assert_eq!(resolved.expose(), "sk_live_12345");

        let scrubbed = redactor.redact_str("Bearer sk_live_12345 failed");
        assert_eq!(scrubbed, "Bearer [REDACTED] failed");

        let mut payload = json!({"headers": {"auth": "sk_live_12345"}, "ok": true});
        redactor.redact_json(&mut payload);
        assert_eq!(payload["headers"]["auth"], "[REDACTED]");
    }
}
