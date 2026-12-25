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

/// File-backed [`SecretStore`] reading `KEY=VALUE` lines from a dotenv-style file.
///
/// Lines beginning with `#` and blank lines are ignored. Values may be optionally
/// double-quoted. The file is loaded once at construction time; mutations after
/// that are not observed. Intended for local development and CI, not production.
#[derive(Debug)]
pub struct FileSecretStore {
    entries: HashMap<String, String>,
}

impl FileSecretStore {
    /// Loads a dotenv-style file from `path`.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let raw = std::fs::read_to_string(path.as_ref()).map_err(|e| {
            SaltError::secret(format!(
                "failed to read secrets file `{}`: {e}",
                path.as_ref().display()
            ))
        })?;
        let mut entries = HashMap::new();
        for (lineno, line) in raw.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let Some((k, v)) = trimmed.split_once('=') else {
                return Err(SaltError::secret(format!(
                    "malformed secret on line {} of `{}`",
                    lineno + 1,
                    path.as_ref().display()
                )));
            };
            let value = v.trim().trim_matches('"').to_string();
            entries.insert(k.trim().to_string(), value);
        }
        Ok(Self { entries })
    }
}

impl SecretStore for FileSecretStore {
    fn resolve(&self, key: &str) -> Result<SecretString> {
        self.entries
            .get(key)
            .cloned()
            .map(SecretString::new)
            .ok_or_else(|| SaltError::secret(format!("secret `{key}` not found in file store")))
    }
}

/// [`SecretStore`] that routes keys to a backing store by prefix.
///
/// Examples:
///
/// - `env:STRIPE_KEY` → env backend, looked up as `STRIPE_KEY`
/// - `vault:prod/stripe` → vault backend, looked up as `prod/stripe`
/// - `STRIPE_KEY` (no prefix) → the `default` backend
///
/// Mirrors the `{{ secrets.* }}` reference style documented in Step 25
/// of agents/xioami-mimo.reasoning.md.
pub struct PrefixedSecretStore {
    default: Arc<dyn SecretStore>,
    backends: HashMap<String, Arc<dyn SecretStore>>,
}

impl PrefixedSecretStore {
    /// Creates a new dispatcher that forwards unprefixed keys to `default`.
    pub fn new(default: Arc<dyn SecretStore>) -> Self {
        Self {
            default,
            backends: HashMap::new(),
        }
    }

    /// Registers a backend for a given prefix (e.g. `"vault"`).
    pub fn with_backend(mut self, prefix: impl Into<String>, backend: Arc<dyn SecretStore>) -> Self {
        self.backends.insert(prefix.into(), backend);
        self
    }
}

impl SecretStore for PrefixedSecretStore {
    fn resolve(&self, key: &str) -> Result<SecretString> {
        if let Some((prefix, rest)) = key.split_once(':') {
            match self.backends.get(prefix) {
                Some(backend) => backend.resolve(rest),
                None => Err(SaltError::secret(format!(
                    "no secret backend registered for prefix `{prefix}:`"
                ))),
            }
        } else {
            self.default.resolve(key)
        }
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

    #[test]
    fn prefixed_secret_store_routes_by_prefix() {
        let mut env = MemorySecretStore::new();
        env.insert("TOKEN", "env-value");
        let mut vault = MemorySecretStore::new();
        vault.insert("prod/stripe", "sk_vault_xyz");

        let store = PrefixedSecretStore::new(Arc::new(env))
            .with_backend("vault", Arc::new(vault));

        assert_eq!(store.resolve("TOKEN").unwrap().expose(), "env-value");
        assert_eq!(
            store.resolve("vault:prod/stripe").unwrap().expose(),
            "sk_vault_xyz"
        );
        let missing = store.resolve("unknown:thing").unwrap_err();
        assert!(format!("{missing}").contains("unknown"));
    }

    fn unique_tmp_path(label: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "salt-core-secrets-{}-{}-{}.env",
            label,
            std::process::id(),
            n
        ))
    }

    #[test]
    fn file_secret_store_parses_dotenv_syntax() {
        let path = unique_tmp_path("dotenv");
        std::fs::write(
            &path,
            "# comment\nTOKEN=plain-value\nQUOTED=\"with space\"\n\n",
        )
        .unwrap();

        let store = FileSecretStore::load(&path).expect("load");
        assert_eq!(store.resolve("TOKEN").unwrap().expose(), "plain-value");
        assert_eq!(store.resolve("QUOTED").unwrap().expose(), "with space");
        assert!(store.resolve("MISSING").is_err());

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn file_secret_store_rejects_malformed_line() {
        let path = unique_tmp_path("malformed");
        std::fs::write(&path, "GOOD=1\nnot-a-kv-line\n").unwrap();
        let err = FileSecretStore::load(&path).unwrap_err();
        assert!(format!("{err}").contains("malformed"));
        let _ = std::fs::remove_file(path);
    }
}
