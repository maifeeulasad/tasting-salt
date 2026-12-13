//! Secret resolution trait and built-in implementations.

use salt_error::{Result, SaltError};
use salt_model::SecretString;
use std::collections::HashMap;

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
