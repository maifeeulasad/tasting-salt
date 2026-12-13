//! Structured error definitions, machine-readable error codes (`TS-1000`..`TS-1899`),
//! and deterministic CLI exit codes for Tasting Salt.

use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

/// Machine-readable error code for diagnostics, logs, and API responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ErrorCode(pub &'static str);

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

/// Well-known error codes across all Tasting Salt subsystems.
pub mod codes {
    use super::ErrorCode;

    pub const CONFIG_PARSE: ErrorCode = ErrorCode("TS-1001");
    pub const IO_ERROR: ErrorCode = ErrorCode("TS-1002");
    pub const VALIDATION_FAILED: ErrorCode = ErrorCode("TS-1101");
    pub const CYCLE_DETECTED: ErrorCode = ErrorCode("TS-1102");
    pub const EXPR_COMPILE: ErrorCode = ErrorCode("TS-1201");
    pub const EXPR_EVAL: ErrorCode = ErrorCode("TS-1202");
    pub const HTTP_TRANSPORT: ErrorCode = ErrorCode("TS-1301");
    pub const HTTP_TIMEOUT: ErrorCode = ErrorCode("TS-1302");
    pub const ASSERTION_FAILED: ErrorCode = ErrorCode("TS-1401");
    pub const SECRET_NOT_FOUND: ErrorCode = ErrorCode("TS-1501");
    pub const POLICY_SSRF: ErrorCode = ErrorCode("TS-1601");
    pub const STORAGE_ERROR: ErrorCode = ErrorCode("TS-1701");
    pub const INTERNAL: ErrorCode = ErrorCode("TS-1801");
}

/// Deterministic process exit codes for CI/CD integration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ExitCode {
    Success = 0,
    AssertionFailed = 1,
    ConfigOrValidation = 2,
    NetworkOrPolicy = 3,
    SecretError = 4,
    InternalOrStorage = 5,
}

impl ExitCode {
    /// Returns the numeric `i32` exit code for `std::process::exit`.
    pub fn as_i32(self) -> i32 {
        self as i32
    }
}

/// Unified error type across the Tasting Salt workspace.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SaltError {
    #[error("[{code}] configuration error: {message}")]
    Config {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] validation error: {message}")]
    Validation {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] expression error: {message}")]
    Expression {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] network error: {message}")]
    Network {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] assertion failed: {message}")]
    Assertion {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] secret error: {message}")]
    Secret {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] policy violation: {message}")]
    Policy {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] storage error: {message}")]
    Storage {
        code: ErrorCode,
        message: String,
    },

    #[error("[{code}] internal error: {message}")]
    Internal {
        code: ErrorCode,
        message: String,
    },
}

impl SaltError {
    /// Returns the machine-readable [`ErrorCode`] for this error.
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::Config { code, .. }
            | Self::Validation { code, .. }
            | Self::Expression { code, .. }
            | Self::Network { code, .. }
            | Self::Assertion { code, .. }
            | Self::Secret { code, .. }
            | Self::Policy { code, .. }
            | Self::Storage { code, .. }
            | Self::Internal { code, .. } => *code,
        }
    }

    /// Maps this error to its deterministic CLI [`ExitCode`].
    pub fn exit_code(&self) -> ExitCode {
        match self {
            Self::Assertion { .. } => ExitCode::AssertionFailed,
            Self::Config { .. } | Self::Validation { .. } | Self::Expression { .. } => {
                ExitCode::ConfigOrValidation
            }
            Self::Network { .. } | Self::Policy { .. } => ExitCode::NetworkOrPolicy,
            Self::Secret { .. } => ExitCode::SecretError,
            Self::Storage { .. } | Self::Internal { .. } => ExitCode::InternalOrStorage,
        }
    }

    pub fn config(msg: impl Into<String>) -> Self {
        Self::Config {
            code: codes::CONFIG_PARSE,
            message: msg.into(),
        }
    }

    pub fn validation(msg: impl Into<String>) -> Self {
        Self::Validation {
            code: codes::VALIDATION_FAILED,
            message: msg.into(),
        }
    }

    pub fn cycle(msg: impl Into<String>) -> Self {
        Self::Validation {
            code: codes::CYCLE_DETECTED,
            message: msg.into(),
        }
    }

    pub fn expr_compile(msg: impl Into<String>) -> Self {
        Self::Expression {
            code: codes::EXPR_COMPILE,
            message: msg.into(),
        }
    }

    pub fn expr_eval(msg: impl Into<String>) -> Self {
        Self::Expression {
            code: codes::EXPR_EVAL,
            message: msg.into(),
        }
    }

    pub fn network(msg: impl Into<String>) -> Self {
        Self::Network {
            code: codes::HTTP_TRANSPORT,
            message: msg.into(),
        }
    }

    pub fn timeout(msg: impl Into<String>) -> Self {
        Self::Network {
            code: codes::HTTP_TIMEOUT,
            message: msg.into(),
        }
    }

    pub fn assertion(msg: impl Into<String>) -> Self {
        Self::Assertion {
            code: codes::ASSERTION_FAILED,
            message: msg.into(),
        }
    }

    pub fn secret(msg: impl Into<String>) -> Self {
        Self::Secret {
            code: codes::SECRET_NOT_FOUND,
            message: msg.into(),
        }
    }

    pub fn policy(msg: impl Into<String>) -> Self {
        Self::Policy {
            code: codes::POLICY_SSRF,
            message: msg.into(),
        }
    }

    pub fn storage(msg: impl Into<String>) -> Self {
        Self::Storage {
            code: codes::STORAGE_ERROR,
            message: msg.into(),
        }
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self::Internal {
            code: codes::INTERNAL,
            message: msg.into(),
        }
    }
}

/// Convenience `Result` alias used across all Tasting Salt crates.
pub type Result<T> = std::result::Result<T, SaltError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_and_exit_codes_map_deterministically() {
        let e1 = SaltError::config("bad yaml");
        assert_eq!(e1.code(), codes::CONFIG_PARSE);
        assert_eq!(e1.exit_code(), ExitCode::ConfigOrValidation);
        assert_eq!(e1.exit_code().as_i32(), 2);

        let e2 = SaltError::assertion("status 500 != 200");
        assert_eq!(e2.code(), codes::ASSERTION_FAILED);
        assert_eq!(e2.exit_code(), ExitCode::AssertionFailed);
        assert_eq!(e2.exit_code().as_i32(), 1);

        let e3 = SaltError::policy("SSRF blocked 127.0.0.1");
        assert_eq!(e3.code(), codes::POLICY_SSRF);
        assert_eq!(e3.exit_code(), ExitCode::NetworkOrPolicy);
        assert_eq!(e3.exit_code().as_i32(), 3);

        let e4 = SaltError::secret("missing API_KEY");
        assert_eq!(e4.code(), codes::SECRET_NOT_FOUND);
        assert_eq!(e4.exit_code(), ExitCode::SecretError);
        assert_eq!(e4.exit_code().as_i32(), 4);

        let e5 = SaltError::storage("disk full");
        assert_eq!(e5.code(), codes::STORAGE_ERROR);
        assert_eq!(e5.exit_code(), ExitCode::InternalOrStorage);
        assert_eq!(e5.exit_code().as_i32(), 5);
    }

    #[test]
    fn error_display_includes_code() {
        let err = SaltError::cycle("step_a -> step_b -> step_a");
        let rendered = err.to_string();
        assert!(rendered.contains("TS-1102"));
        assert!(rendered.contains("step_a -> step_b -> step_a"));
    }
}
