//! Sandboxed expression & scripting engine (`salt-expr`).
//!
//! Defines the [`ScriptEngine`] trait (Strategy pattern) and the default [`RhaiEngine`]
//! implementation with operation budgets, depth limits, AST caching, and `{{ expr }}`
//! template interpolation.

use indexmap::IndexMap;
use regex::Regex;
use rhai::serde::{from_dynamic, to_dynamic};
use rhai::{Dynamic, Engine, Map, Scope, AST};
use salt_error::{Result, SaltError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

/// Layered execution scope exposed to Rhai expressions and scripts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EvalScope {
    /// Workflow input parameters (`inputs.*`).
    pub inputs: IndexMap<String, Value>,
    /// Active environment variables (`env.*`).
    pub env: IndexMap<String, Value>,
    /// Mutable runtime variables set by pre/post/script steps (`vars.*`).
    pub vars: IndexMap<String, Value>,
    /// Outputs of completed steps (`steps.<id>.*`).
    pub steps: IndexMap<String, Value>,
    /// Active loop iteration metadata (`loop_ctx.item`, `loop_ctx.index`).
    pub loop_ctx: Option<Value>,
    /// Workflow run metadata (`workflow.run_id`, etc.).
    pub workflow: IndexMap<String, Value>,
    /// Current HTTP response when evaluating request assertions or post-scripts (`response.*`).
    pub response: Option<Value>,
}

impl EvalScope {
    /// Converts this layered scope into a `rhai::Scope`.
    fn to_rhai_scope(&self) -> Result<Scope<'static>> {
        let mut scope = Scope::new();
        scope.push_dynamic("inputs", value_map_to_dynamic(&self.inputs)?);
        scope.push_dynamic("env", value_map_to_dynamic(&self.env)?);
        scope.push_dynamic("vars", value_map_to_dynamic(&self.vars)?);
        scope.push_dynamic("steps", value_map_to_dynamic(&self.steps)?);
        scope.push_dynamic("workflow", value_map_to_dynamic(&self.workflow)?);

        if let Some(ref lctx) = self.loop_ctx {
            scope.push_dynamic("loop_ctx", json_to_dynamic(lctx)?);
        } else {
            scope.push_dynamic("loop_ctx", Dynamic::UNIT);
        }

        if let Some(ref resp) = self.response {
            scope.push_dynamic("response", json_to_dynamic(resp)?);
        } else {
            scope.push_dynamic("response", Dynamic::UNIT);
        }

        Ok(scope)
    }

    /// Syncs mutable `vars` back from a `rhai::Scope` after script execution.
    fn sync_vars_from_rhai(&mut self, scope: &Scope<'_>) -> Result<()> {
        if let Some(vars_dyn) = scope.get_value::<Dynamic>("vars") {
            let val: Value = from_dynamic(&vars_dyn)
                .map_err(|e| SaltError::expr_eval(format!("failed to read vars: {e}")))?;
            if let Value::Object(map) = val {
                self.vars = map.into_iter().collect();
            }
        }
        Ok(())
    }
}

/// Strategy trait for evaluating expressions, scripts, and string templates.
pub trait ScriptEngine: Send + Sync {
    /// Validates syntax without executing the expression.
    fn compile_check(&self, expr: &str) -> Result<()>;

    /// Evaluates an expression to a JSON [`Value`].
    fn eval_value(&self, expr: &str, scope: &EvalScope) -> Result<Value>;

    /// Evaluates an expression and coerces the result to `bool`.
    fn eval_bool(&self, expr: &str, scope: &EvalScope) -> Result<bool>;

    /// Runs a multi-statement script, allowing mutations to `scope.vars`.
    fn eval_script(&self, script: &str, scope: &mut EvalScope) -> Result<Value>;

    /// Interpolates `{{ expr }}` placeholders inside a template string.
    fn interpolate(&self, template: &str, scope: &EvalScope) -> Result<String>;
}

/// Sandboxed Rhai implementation of [`ScriptEngine`] with AST caching.
pub struct RhaiEngine {
    engine: Engine,
    cache: RwLock<HashMap<String, Arc<AST>>>,
}

impl Default for RhaiEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl RhaiEngine {
    /// Creates a new sandboxed [`RhaiEngine`] with conservative resource limits.
    pub fn new() -> Self {
        let mut engine = Engine::new();
        engine.set_max_operations(100_000);
        engine.set_max_expr_depths(32, 64);
        engine.set_max_string_size(1_000_000);
        engine.set_max_array_size(100_000);
        engine.set_max_map_size(100_000);
        engine.set_fail_on_invalid_map_property(false);

        engine.register_fn("contains_str", |haystack: &str, needle: &str| -> bool {
            haystack.contains(needle)
        });
        engine.register_fn("json_stringify", |val: Dynamic| -> String {
            dynamic_to_json(&val)
                .map(|v| v.to_string())
                .unwrap_or_else(|_| "null".to_string())
        });
        engine.register_fn("parse_csv", parse_csv_to_dynamic);

        // Loop iterable helpers — users reach for `range(n)` or `1..=n` all the time,
        // and serde_json cannot serialize Rhai's `Range` / `RangeInclusive` types
        // directly. These helpers return plain `Array`s so they round-trip cleanly
        // into `loop.over`.
        engine.register_fn("range", |n: i64| -> rhai::Array {
            if n <= 0 {
                return rhai::Array::new();
            }
            (0..n).map(|i| Dynamic::from(i)).collect()
        });
        engine.register_fn("range", |start: i64, end: i64| -> rhai::Array {
            if end <= start {
                return rhai::Array::new();
            }
            (start..end).map(|i| Dynamic::from(i)).collect()
        });
        engine.register_fn("range_inclusive", |start: i64, end: i64| -> rhai::Array {
            if end < start {
                return rhai::Array::new();
            }
            (start..=end).map(|i| Dynamic::from(i)).collect()
        });

        Self {
            engine,
            cache: RwLock::new(HashMap::new()),
        }
    }

    fn get_or_compile(&self, src: &str) -> Result<Arc<AST>> {
        if let Ok(guard) = self.cache.read() {
            if let Some(ast) = guard.get(src) {
                return Ok(Arc::clone(ast));
            }
        }

        let compiled = self
            .engine
            .compile(src)
            .map_err(|e| SaltError::expr_compile(format!("syntax error in `{src}`: {e}")))?;
        let arc = Arc::new(compiled);

        if let Ok(mut guard) = self.cache.write() {
            guard.insert(src.to_string(), Arc::clone(&arc));
        }
        Ok(arc)
    }
}

impl ScriptEngine for RhaiEngine {
    fn compile_check(&self, expr: &str) -> Result<()> {
        self.get_or_compile(expr).map(|_| ())
    }

    fn eval_value(&self, expr: &str, scope: &EvalScope) -> Result<Value> {
        let ast = self.get_or_compile(expr)?;
        let mut rhai_scope = scope.to_rhai_scope()?;
        let dyn_val: Dynamic = self
            .engine
            .eval_ast_with_scope(&mut rhai_scope, &ast)
            .map_err(|e| SaltError::expr_eval(format!("failed evaluating `{expr}`: {e}")))?;
        dynamic_to_json(&dyn_val)
    }

    fn eval_bool(&self, expr: &str, scope: &EvalScope) -> Result<bool> {
        let val = self.eval_value(expr, scope)?;
        match val {
            Value::Bool(b) => Ok(b),
            Value::Null => Ok(false),
            Value::Number(n) => Ok(n.as_f64().unwrap_or(0.0) != 0.0),
            Value::String(s) => Ok(!s.is_empty()),
            _ => Err(SaltError::expr_eval(format!(
                "expression `{expr}` did not evaluate to a boolean (got {val})"
            ))),
        }
    }

    fn eval_script(&self, script: &str, scope: &mut EvalScope) -> Result<Value> {
        let ast = self.get_or_compile(script)?;
        let mut rhai_scope = scope.to_rhai_scope()?;
        let dyn_val: Dynamic = self
            .engine
            .eval_ast_with_scope(&mut rhai_scope, &ast)
            .map_err(|e| SaltError::expr_eval(format!("script execution failed: {e}")))?;
        scope.sync_vars_from_rhai(&rhai_scope)?;
        dynamic_to_json(&dyn_val)
    }

    fn interpolate(&self, template: &str, scope: &EvalScope) -> Result<String> {
        if !template.contains("{{") {
            return Ok(template.to_string());
        }

        let re = template_regex();
        let mut out = String::with_capacity(template.len());
        let mut last = 0;

        for cap in re.captures_iter(template) {
            let full = cap.get(0).expect("full match");
            let inner = cap.get(1).expect("inner expr").as_str().trim();
            out.push_str(&template[last..full.start()]);

            let val = self.eval_value(inner, scope)?;
            match val {
                Value::String(s) => out.push_str(&s),
                Value::Null => {}
                other => out.push_str(&other.to_string()),
            }
            last = full.end();
        }
        out.push_str(&template[last..]);
        Ok(out)
    }
}

fn template_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\{\{\s*(.+?)\s*\}\}").expect("valid template regex"))
}

fn value_map_to_dynamic(map: &IndexMap<String, Value>) -> Result<Dynamic> {
    let mut rhai_map = Map::new();
    for (k, v) in map {
        rhai_map.insert(k.as_str().into(), json_to_dynamic(v)?);
    }
    Ok(Dynamic::from_map(rhai_map))
}

fn json_to_dynamic(val: &Value) -> Result<Dynamic> {
    to_dynamic(val).map_err(|e| SaltError::expr_eval(format!("value conversion error: {e}")))
}

fn dynamic_to_json(val: &Dynamic) -> Result<Value> {
    if val.is_unit() {
        return Ok(Value::Null);
    }
    // Rhai `Range` / `RangeInclusive` have no `Serialize` impl, so `from_dynamic`
    // bails out. Materialise them into a JSON array so `loop.over`, `parse_csv`
    // output, and other iterable slots behave the same whether the user wrote
    // `[1, 2, 3]`, `1..=3`, `range(3)`, or `0..3`.
    //
    // A hard cap guards against degenerate ranges — in particular, `1..=inputs.x`
    // with an unbound `inputs.x` produces `1..=i64::MIN` under Rhai's default
    // coercion, which would otherwise try to allocate ~18 EB and abort the
    // process with "capacity overflow".
    const MAX_RANGE_LEN: usize = 1_000_000;
    if let Some(r) = val.clone().try_cast::<std::ops::Range<i64>>() {
        return range_to_json_array(r.start, r.end, false);
    }
    if let Some(r) = val.clone().try_cast::<std::ops::RangeInclusive<i64>>() {
        return range_to_json_array(*r.start(), *r.end(), true);
    }
    return from_dynamic(val).map_err(|e| SaltError::expr_eval(format!("result conversion error: {e}")));

    fn range_to_json_array(start: i64, end: i64, inclusive: bool) -> Result<Value> {
        if end < start {
            return Ok(Value::Array(Vec::new()));
        }
        let len = (end as i128) - (start as i128) + if inclusive { 1 } else { 0 };
        if len > MAX_RANGE_LEN as i128 {
            return Err(SaltError::expr_eval(format!(
                "range `{start}..{} {end}` would expand to {len} elements, exceeding the {MAX_RANGE_LEN} element cap (did you reference an unbound identifier?)",
                if inclusive { "=" } else { "" }
            )));
        }
        let mut out = Vec::with_capacity(len as usize);
        if inclusive {
            for i in start..=end {
                out.push(Value::from(i));
            }
        } else {
            for i in start..end {
                out.push(Value::from(i));
            }
        }
        Ok(Value::Array(out))
    }
}

fn parse_csv_to_dynamic(csv: &str) -> rhai::Array {
    let mut lines = csv.lines().map(str::trim).filter(|l| !l.is_empty());
    let Some(header_line) = lines.next() else {
        return rhai::Array::new();
    };
    let headers: Vec<&str> = header_line.split(',').map(str::trim).collect();
    let mut rows = rhai::Array::new();

    for line in lines {
        let cols: Vec<&str> = line.split(',').map(str::trim).collect();
        let mut map = Map::new();
        for (idx, h) in headers.iter().enumerate() {
            let val = cols.get(idx).copied().unwrap_or("");
            map.insert((*h).into(), Dynamic::from(val.to_string()));
        }
        rows.push(Dynamic::from_map(map));
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn interpolate_resolves_nested_paths() {
        let engine = RhaiEngine::new();
        let mut scope = EvalScope::default();
        scope
            .env
            .insert("base_url".into(), json!("https://api.example.com"));
        scope.inputs.insert("user_id".into(), json!(42));

        let rendered = engine
            .interpolate("{{ env.base_url }}/users/{{ inputs.user_id }}", &scope)
            .expect("interpolate");
        assert_eq!(rendered, "https://api.example.com/users/42");
    }

    #[test]
    fn eval_bool_checks_step_outputs() {
        let engine = RhaiEngine::new();
        let mut scope = EvalScope::default();
        scope.steps.insert(
            "fetch_user".into(),
            json!({ "response": { "status": 200, "json": { "active": true } } }),
        );

        assert!(engine
            .eval_bool(
                "steps.fetch_user.response.status == 200 && steps.fetch_user.response.json.active",
                &scope
            )
            .expect("eval_bool"));
    }

    #[test]
    fn eval_script_mutates_vars_in_scope() {
        let engine = RhaiEngine::new();
        let mut scope = EvalScope::default();
        scope.env.insert("prefix".into(), json!("Bearer"));

        let out = engine
            .eval_script(
                r#"
                vars.token = env.prefix + " abc123";
                vars.token
                "#,
                &mut scope,
            )
            .expect("eval_script");

        assert_eq!(out, json!("Bearer abc123"));
        assert_eq!(scope.vars.get("token"), Some(&json!("Bearer abc123")));
    }

    #[test]
    fn sandbox_enforces_operation_budget() {
        let engine = RhaiEngine::new();
        let mut scope = EvalScope::default();
        let err = engine
            .eval_script("loop { }", &mut scope)
            .expect_err("infinite loop must hit op limit");
        assert!(err.to_string().contains("TS-1202"));
    }

    #[test]
    fn compile_check_rejects_syntax_errors_and_handles_missing_keys() {
        let engine = RhaiEngine::new();
        let err = engine
            .compile_check("let x = ;")
            .expect_err("syntax error");
        assert!(err.to_string().contains("TS-1201"));

        let scope = EvalScope::default();
        let val = engine.eval_value("env.nonexistent", &scope).expect("missing key");
        assert_eq!(val, Value::Null);
    }

    #[test]
    fn utility_helpers_work_in_expressions() {
        let engine = RhaiEngine::new();
        let scope = EvalScope::default();
        assert!(engine
            .eval_bool(r#"contains_str("hello world", "world")"#, &scope)
            .expect("contains_str"));
        let s = engine
            .eval_value(r#"json_stringify(#{ a: 1 })"#, &scope)
            .expect("json_stringify");
        assert!(s.as_str().unwrap().contains("\"a\":1"));
    }

    #[test]
    fn parse_csv_parses_headers_and_rows() {
        let engine = RhaiEngine::new();
        let mut scope = EvalScope::default();
        scope
            .inputs
            .insert("csv".into(), json!("email,role\nalice@ex.com,admin\nbob@ex.com,user"));

        let rows = engine
            .eval_value("parse_csv(inputs.csv)", &scope)
            .expect("parse_csv");
        assert_eq!(rows[0]["email"], json!("alice@ex.com"));
        assert_eq!(rows[1]["role"], json!("user"));
    }

    #[test]
    fn range_helper_returns_json_array() {
        let engine = RhaiEngine::new();
        let scope = EvalScope::default();

        let v0 = engine.eval_value("range(0)", &scope).unwrap();
        assert_eq!(v0, json!([]));

        let v3 = engine.eval_value("range(3)", &scope).unwrap();
        assert_eq!(v3, json!([0, 1, 2]));

        let v_pair = engine.eval_value("range(2, 5)", &scope).unwrap();
        assert_eq!(v_pair, json!([2, 3, 4]));

        let v_incl = engine.eval_value("range_inclusive(1, 3)", &scope).unwrap();
        assert_eq!(v_incl, json!([1, 2, 3]));
    }

    #[test]
    fn range_literals_round_trip_as_arrays() {
        let engine = RhaiEngine::new();
        let scope = EvalScope::default();

        // Bare `1..=3` previously failed with a `RangeInclusive<i64>` serde error.
        let incl = engine.eval_value("1..=3", &scope).unwrap();
        assert_eq!(incl, json!([1, 2, 3]));

        let half = engine.eval_value("0..3", &scope).unwrap();
        assert_eq!(half, json!([0, 1, 2]));
    }

    #[test]
    fn range_with_unbound_identifier_errors_instead_of_oom() {
        // `inputs.missing` is unset; Rhai coerces unit to i64::MIN, producing
        // the range `1..=i64::MIN`. Before the cap, this allocated ~1e19
        // elements and aborted with "capacity overflow".
        let engine = RhaiEngine::new();
        let scope = EvalScope::default();
        let err = engine
            .eval_value("1..=inputs.missing", &scope)
            .unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("exceeding"), "{msg}");
    }

    #[test]
    fn range_from_input_variable() {
        let engine = RhaiEngine::new();
        let mut scope = EvalScope::default();
        scope.inputs.insert("item_count".into(), json!(4));

        let v = engine.eval_value("range(inputs.item_count)", &scope).unwrap();
        assert_eq!(v, json!([0, 1, 2, 3]));

        let v2 = engine
            .eval_value("1..=inputs.item_count", &scope)
            .unwrap();
        assert_eq!(v2, json!([1, 2, 3, 4]));
    }
}

