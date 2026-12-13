//! Assertion evaluation trait and default implementation (status, header, JSONPath, latency, expr).

use regex::Regex;
use salt_expr::{EvalScope, ScriptEngine};
use salt_model::{Assertion, AssertionOutcome, RawResponse};
use serde_json::Value;
use std::sync::Arc;

/// Evaluates [`Assertion`] rules against a [`RawResponse`] and [`EvalScope`].
pub trait AssertionEvaluator: Send + Sync {
    /// Evaluates a single [`Assertion`] and returns an [`AssertionOutcome`].
    fn eval(&self, assertion: &Assertion, resp: &RawResponse, scope: &EvalScope) -> AssertionOutcome;
}

/// Default [`AssertionEvaluator`] supporting status, headers, JSONPath, latency, and Rhai expressions.
pub struct DefaultAssertionEvaluator {
    engine: Arc<dyn ScriptEngine>,
}

impl DefaultAssertionEvaluator {
    /// Creates a new [`DefaultAssertionEvaluator`] using `engine` for `Assertion::Expr`.
    pub fn new(engine: Arc<dyn ScriptEngine>) -> Self {
        Self { engine }
    }
}

impl AssertionEvaluator for DefaultAssertionEvaluator {
    fn eval(&self, assertion: &Assertion, resp: &RawResponse, scope: &EvalScope) -> AssertionOutcome {
        match assertion {
            Assertion::Status { status } => {
                let passed = resp.status == *status;
                AssertionOutcome {
                    description: format!("status == {status}"),
                    passed,
                    message: (!passed).then(|| format!("expected status {status}, got {}", resp.status)),
                }
            }
            Assertion::Header { header, equals } => {
                let needle = header.to_ascii_lowercase();
                let actual = resp
                    .headers
                    .iter()
                    .find(|(k, _)| k.to_ascii_lowercase() == needle)
                    .map(|(_, v)| v.as_str());
                let passed = actual == Some(equals.as_str());
                AssertionOutcome {
                    description: format!("header[{header}] == {equals}"),
                    passed,
                    message: (!passed).then(|| match actual {
                        Some(v) => format!("expected header `{header}` to be `{equals}`, got `{v}`"),
                        None => format!("header `{header}` was missing"),
                    }),
                }
            }
            Assertion::JsonPath {
                jsonpath,
                equals,
                matches,
                exists,
            } => eval_jsonpath(jsonpath, equals.as_ref(), matches.as_deref(), *exists, resp),
            Assertion::LatencyMs { latency_ms } => {
                let mut passed = true;
                let mut reasons = Vec::new();
                if let Some(lt) = latency_ms.lt {
                    if resp.latency_ms >= lt {
                        passed = false;
                        reasons.push(format!("{}ms >= {lt}ms", resp.latency_ms));
                    }
                }
                if let Some(gt) = latency_ms.gt {
                    if resp.latency_ms <= gt {
                        passed = false;
                        reasons.push(format!("{}ms <= {gt}ms", resp.latency_ms));
                    }
                }
                AssertionOutcome {
                    description: format!("latency_ms ({}ms)", resp.latency_ms),
                    passed,
                    message: (!passed).then(|| reasons.join("; ")),
                }
            }
            Assertion::Expr { expr } => match self.engine.eval_bool(expr, scope) {
                Ok(true) => AssertionOutcome {
                    description: format!("expr: {expr}"),
                    passed: true,
                    message: None,
                },
                Ok(false) => AssertionOutcome {
                    description: format!("expr: {expr}"),
                    passed: false,
                    message: Some(format!("expression `{expr}` evaluated to false")),
                },
                Err(e) => AssertionOutcome {
                    description: format!("expr: {expr}"),
                    passed: false,
                    message: Some(e.to_string()),
                },
            },
        }
    }
}

fn eval_jsonpath(
    path: &str,
    equals: Option<&Value>,
    matches: Option<&str>,
    exists: Option<bool>,
    resp: &RawResponse,
) -> AssertionOutcome {
    let root = resp.json_or_null();
    let resolved = resolve_jsonpath(&root, path);

    if let Some(expected_exists) = exists {
        let actual_exists = resolved.is_some();
        if actual_exists != expected_exists {
            return AssertionOutcome {
                description: format!("jsonpath({path}) exists={expected_exists}"),
                passed: false,
                message: Some(format!(
                    "expected exists={expected_exists} for `{path}`, got {actual_exists}"
                )),
            };
        }
    }

    if let Some(expected_val) = equals {
        let passed = resolved == Some(expected_val);
        return AssertionOutcome {
            description: format!("jsonpath({path}) == {expected_val}"),
            passed,
            message: (!passed).then(|| {
                format!(
                    "expected `{path}` == {expected_val}, got {}",
                    resolved.map(|v| v.to_string()).unwrap_or_else(|| "<missing>".into())
                )
            }),
        };
    }

    if let Some(pattern) = matches {
        let re = match Regex::new(pattern) {
            Ok(r) => r,
            Err(e) => {
                return AssertionOutcome {
                    description: format!("jsonpath({path}) matches /{pattern}/"),
                    passed: false,
                    message: Some(format!("invalid regex `{pattern}`: {e}")),
                };
            }
        };
        let text = match resolved {
            Some(Value::String(s)) => s.clone(),
            Some(other) => other.to_string(),
            None => {
                return AssertionOutcome {
                    description: format!("jsonpath({path}) matches /{pattern}/"),
                    passed: false,
                    message: Some(format!("jsonpath `{path}` not found")),
                };
            }
        };
        let passed = re.is_match(&text);
        return AssertionOutcome {
            description: format!("jsonpath({path}) matches /{pattern}/"),
            passed,
            message: (!passed).then(|| format!("`{text}` did not match /{pattern}/")),
        };
    }

    AssertionOutcome {
        description: format!("jsonpath({path})"),
        passed: resolved.is_some(),
        message: resolved.is_none().then(|| format!("jsonpath `{path}` not found")),
    }
}

/// Minimal deterministic JSONPath resolver supporting `$.a.b[0].c` syntax.
pub fn resolve_jsonpath<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let trimmed = path.strip_prefix('$').unwrap_or(path);
    if trimmed.is_empty() {
        return Some(root);
    }

    let mut current = root;
    for segment in trimmed.split('.').filter(|s| !s.is_empty()) {
        if let Some(bracket_idx) = segment.find('[') {
            let field = &segment[..bracket_idx];
            if !field.is_empty() {
                current = current.get(field)?;
            }
            let rest = &segment[bracket_idx..];
            for part in rest.split('[').filter(|p| !p.is_empty()) {
                let idx_str = part.strip_suffix(']')?;
                let idx: usize = idx_str.parse().ok()?;
                current = current.get(idx)?;
            }
        } else {
            current = current.get(segment)?;
        }
    }
    Some(current)
}

#[cfg(test)]
mod tests {
    use super::*;
    use indexmap::IndexMap;
    use salt_expr::RhaiEngine;
    use salt_model::LatencyConstraint;
    use serde_json::json;

    #[test]
    fn assertions_evaluate_status_header_jsonpath_and_latency() {
        let engine = Arc::new(RhaiEngine::new());
        let eval = DefaultAssertionEvaluator::new(engine);
        let mut headers = IndexMap::new();
        headers.insert("content-type".into(), "application/json".into());

        let resp = RawResponse {
            status: 201,
            headers,
            body: r#"{"user":{"id":42,"roles":["admin","dev"]}}"#.into(),
            latency_ms: 120,
        };
        let scope = EvalScope::default();

        assert!(eval.eval(&Assertion::Status { status: 201 }, &resp, &scope).passed);
        assert!(eval
            .eval(
                &Assertion::Header {
                    header: "Content-Type".into(),
                    equals: "application/json".into(),
                },
                &resp,
                &scope
            )
            .passed);
        assert!(eval
            .eval(
                &Assertion::JsonPath {
                    jsonpath: "$.user.roles[0]".into(),
                    equals: Some(json!("admin")),
                    matches: None,
                    exists: None,
                },
                &resp,
                &scope
            )
            .passed);
        assert!(eval
            .eval(
                &Assertion::LatencyMs {
                    latency_ms: LatencyConstraint { lt: Some(500), gt: None }
                },
                &resp,
                &scope
            )
            .passed);
    }
}
