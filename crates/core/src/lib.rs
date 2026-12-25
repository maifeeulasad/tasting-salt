//! Core execution primitives (`salt-core`): HTTP transport, SSRF policy enforcement,
//! secret resolution, request preparation, and assertion evaluation.

pub mod assertion;
pub mod http;
pub mod policy;
pub mod request;
pub mod secrets;

pub use assertion::{resolve_jsonpath, AssertionEvaluator, DefaultAssertionEvaluator};
pub use http::{HttpExecutor, MockHttpExecutor, ReplayHttpExecutor, ReqwestExecutor};
pub use policy::{AllowAllPolicy, PolicyEnforcer, SsrfPolicyEnforcer};
pub use request::{prepare_request, DEFAULT_TIMEOUT_MS};
pub use secrets::{
    EnvSecretStore, FileSecretStore, MemorySecretStore, PrefixedSecretStore, RedactingSecretStore,
    SecretRedactor, SecretStore,
};
