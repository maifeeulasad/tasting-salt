//! Pure OpenAPI 3.0 / 3.1 import and export for [`Collection`]s.

use crate::{Assertion, Auth, Body, Collection, HttpMethod, RequestSpec};
use indexmap::IndexMap;
use salt_error::{Result, SaltError};
use serde_json::{json, Map, Value};

/// Imports an OpenAPI 3.0 / 3.1 JSON or YAML specification into a [`Collection`].
pub fn import_openapi(raw: &str) -> Result<Collection> {
    let doc: Value = serde_yaml::from_str(raw)
        .map_err(|e| SaltError::config(format!("failed parsing OpenAPI spec: {e}")))?;

    let version = doc
        .get("openapi")
        .and_then(|v| v.as_str())
        .ok_or_else(|| SaltError::validation("OpenAPI spec missing `openapi` version field"))?;
    if !version.starts_with("3.") {
        return Err(SaltError::validation(format!(
            "unsupported OpenAPI version `{version}` (expected 3.x)"
        )));
    }

    let info = doc.get("info").and_then(|v| v.as_object());
    let name = info
        .and_then(|i| i.get("title"))
        .and_then(|v| v.as_str())
        .unwrap_or("Imported OpenAPI")
        .to_string();
    let description = info
        .and_then(|i| i.get("description"))
        .and_then(|v| v.as_str())
        .map(ToString::to_string);

    let base_url = doc
        .get("servers")
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|s| s.get("url"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim_end_matches('/').to_string());

    let mut environments = IndexMap::new();
    if let Some(ref base) = base_url {
        let mut def = IndexMap::new();
        def.insert("base_url".into(), Value::String(base.clone()));
        environments.insert("default".into(), def);
    }

    let security_schemes = doc
        .get("components")
        .and_then(|c| c.get("securitySchemes"))
        .and_then(|s| s.as_object());

    let global_auth = doc
        .get("security")
        .and_then(|s| s.as_array())
        .and_then(|arr| resolve_auth(arr, security_schemes))
        .unwrap_or(Auth::None);

    let mut requests = Vec::new();
    if let Some(paths) = doc.get("paths").and_then(|p| p.as_object()) {
        for (path_key, path_item) in paths {
            let Some(item_obj) = path_item.as_object() else {
                continue;
            };
            for (method_key, op_val) in item_obj {
                let Some(method) = parse_http_method(method_key) else {
                    continue;
                };
                let Some(op) = op_val.as_object() else {
                    continue;
                };

                let id = op
                    .get("operationId")
                    .and_then(|v| v.as_str())
                    .map(sanitize_id)
                    .unwrap_or_else(|| sanitize_id(&format!("{}_{}", method.as_str(), path_key)));

                let req_name = op
                    .get("summary")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);

                let mut headers = IndexMap::new();
                let mut query = IndexMap::new();
                if let Some(params) = op.get("parameters").and_then(|p| p.as_array()) {
                    for p in params {
                        let Some(p_obj) = p.as_object() else {
                            continue;
                        };
                        let pname = p_obj.get("name").and_then(|v| v.as_str()).unwrap_or("");
                        let loc = p_obj.get("in").and_then(|v| v.as_str()).unwrap_or("");
                        let example_val = p_obj
                            .get("example")
                            .or_else(|| p_obj.get("schema").and_then(|s| s.get("default")))
                            .map(json_scalar_to_string)
                            .unwrap_or_else(|| format!("{{{{ env.{pname} }}}}"));

                        match loc {
                            "query" if !pname.is_empty() => {
                                query.insert(pname.to_string(), example_val);
                            }
                            "header" if !pname.is_empty() => {
                                headers.insert(pname.to_string(), example_val);
                            }
                            _ => {}
                        }
                    }
                }

                let body = extract_request_body(op);
                let auth = op
                    .get("security")
                    .and_then(|s| s.as_array())
                    .and_then(|arr| resolve_auth(arr, security_schemes))
                    .unwrap_or_else(|| global_auth.clone());

                let assertions = extract_assertions(op);
                let normalized_path = normalize_openapi_path(path_key);
                let url = if base_url.is_some() {
                    format!("{{{{ env.base_url }}}}{normalized_path}")
                } else {
                    normalized_path
                };

                requests.push(RequestSpec {
                    id,
                    name: req_name,
                    method,
                    url,
                    headers,
                    query,
                    auth,
                    body,
                    timeout_ms: None,
                    pre_script: None,
                    post_script: None,
                    assertions,
                });
            }
        }
    }

    Ok(Collection {
        api_version: crate::API_VERSION.to_string(),
        kind: "Collection".to_string(),
        name,
        description,
        base_url,
        concurrency: None,
        environments,
        requests,
    })
}

/// Exports a [`Collection`] as an OpenAPI `3.0.3` JSON [`Value`].
pub fn export_openapi(col: &Collection) -> Value {
    let mut paths: Map<String, Value> = Map::new();
    let mut security_schemes: Map<String, Value> = Map::new();

    for req in &col.requests {
        let raw_path = strip_base_url_prefix(&req.url);
        let openapi_path = to_openapi_path(&raw_path);
        let method_lower = req.method.as_str().to_ascii_lowercase();

        let mut op = Map::new();
        op.insert("operationId".into(), Value::String(req.id.clone()));
        if let Some(ref summary) = req.name {
            op.insert("summary".into(), Value::String(summary.clone()));
        }

        let mut params = Vec::new();
        for (k, v) in &req.query {
            params.push(json!({
                "name": k,
                "in": "query",
                "required": false,
                "schema": { "type": "string" },
                "example": v,
            }));
        }
        for (k, v) in &req.headers {
            params.push(json!({
                "name": k,
                "in": "header",
                "required": false,
                "schema": { "type": "string" },
                "example": v,
            }));
        }
        if !params.is_empty() {
            op.insert("parameters".into(), Value::Array(params));
        }

        match &req.body {
            Body::None => {}
            Body::Json(val) => {
                op.insert(
                    "requestBody".into(),
                    json!({
                        "required": true,
                        "content": {
                            "application/json": {
                                "example": val
                            }
                        }
                    }),
                );
            }
            Body::Form(form) => {
                op.insert(
                    "requestBody".into(),
                    json!({
                        "required": true,
                        "content": {
                            "application/x-www-form-urlencoded": {
                                "example": form
                            }
                        }
                    }),
                );
            }
            Body::Raw(raw) => {
                op.insert(
                    "requestBody".into(),
                    json!({
                        "required": true,
                        "content": {
                            "text/plain": {
                                "example": raw
                            }
                        }
                    }),
                );
            }
            _ => {}
        }

        match &req.auth {
            Auth::Bearer { .. } => {
                security_schemes.insert(
                    "bearerAuth".into(),
                    json!({ "type": "http", "scheme": "bearer" }),
                );
                op.insert("security".into(), json!([{ "bearerAuth": [] }]));
            }
            Auth::Basic { .. } => {
                security_schemes.insert(
                    "basicAuth".into(),
                    json!({ "type": "http", "scheme": "basic" }),
                );
                op.insert("security".into(), json!([{ "basicAuth": [] }]));
            }
            Auth::ApiKey { key, in_query, .. } => {
                let loc = if *in_query { "query" } else { "header" };
                security_schemes.insert(
                    "apiKeyAuth".into(),
                    json!({ "type": "apiKey", "name": key, "in": loc }),
                );
                op.insert("security".into(), json!([{ "apiKeyAuth": [] }]));
            }
            _ => {}
        }

        let mut responses = Map::new();
        for a in &req.assertions {
            if let Assertion::Status { status } = a {
                responses.insert(status.to_string(), json!({ "description": "Expected response" }));
            }
        }
        if responses.is_empty() {
            responses.insert("200".into(), json!({ "description": "OK" }));
        }
        op.insert("responses".into(), Value::Object(responses));

        let path_entry = paths
            .entry(openapi_path)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(obj) = path_entry.as_object_mut() {
            obj.insert(method_lower, Value::Object(op));
        }
    }

    let mut info = Map::new();
    info.insert("title".into(), Value::String(col.name.clone()));
    info.insert("version".into(), Value::String("1.0.0".into()));
    if let Some(ref desc) = col.description {
        info.insert("description".into(), Value::String(desc.clone()));
    }

    let mut doc = Map::new();
    doc.insert("openapi".into(), Value::String("3.0.3".into()));
    doc.insert("info".into(), Value::Object(info));

    let base = col.base_url.clone().or_else(|| {
        col.environments
            .get("default")
            .and_then(|e| e.get("base_url"))
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
    });
    if let Some(url) = base {
        doc.insert("servers".into(), json!([{ "url": url }]));
    }

    doc.insert("paths".into(), Value::Object(paths));
    if !security_schemes.is_empty() {
        doc.insert(
            "components".into(),
            json!({ "securitySchemes": security_schemes }),
        );
    }

    Value::Object(doc)
}

/// Exports a [`Collection`] as an OpenAPI `3.0.3` YAML string.
pub fn export_openapi_yaml(col: &Collection) -> Result<String> {
    let val = export_openapi(col);
    serde_yaml::to_string(&val)
        .map_err(|e| SaltError::internal(format!("failed serializing OpenAPI YAML: {e}")))
}

fn parse_http_method(m: &str) -> Option<HttpMethod> {
    match m.to_ascii_lowercase().as_str() {
        "get" => Some(HttpMethod::Get),
        "post" => Some(HttpMethod::Post),
        "put" => Some(HttpMethod::Put),
        "patch" => Some(HttpMethod::Patch),
        "delete" => Some(HttpMethod::Delete),
        "head" => Some(HttpMethod::Head),
        "options" => Some(HttpMethod::Options),
        _ => None,
    }
}

fn sanitize_id(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('_')
        .to_string()
}

fn normalize_openapi_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    let mut chars = path.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '{' {
            let mut name = String::new();
            for inner in chars.by_ref() {
                if inner == '}' {
                    break;
                }
                name.push(inner);
            }
            out.push_str(&format!("{{{{ env.{name} }}}}"));
        } else {
            out.push(c);
        }
    }
    out
}

fn strip_base_url_prefix(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("{{ env.base_url }}") {
        return rest.to_string();
    }
    if let Some(rest) = url.strip_prefix("{{env.base_url}}") {
        return rest.to_string();
    }
    if let Some(idx) = url.find("://") {
        if let Some(slash) = url[idx + 3..].find('/') {
            return url[idx + 3 + slash..].to_string();
        }
        return "/".to_string();
    }
    url.to_string()
}

fn to_openapi_path(path: &str) -> String {
    let mut out = path.to_string();
    while let Some(start) = out.find("{{") {
        let Some(end_rel) = out[start + 2..].find("}}") else {
            break;
        };
        let end = start + 2 + end_rel + 2;
        let inner = out[start + 2..start + 2 + end_rel].trim();
        let param = inner.strip_prefix("env.").unwrap_or(inner);
        out.replace_range(start..end, &format!("{{{param}}}"));
    }
    if out.is_empty() {
        "/".to_string()
    } else {
        out
    }
}

fn json_scalar_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn extract_request_body(op: &Map<String, Value>) -> Body {
    let Some(content) = op
        .get("requestBody")
        .and_then(|rb| rb.get("content"))
        .and_then(|c| c.as_object())
    else {
        return Body::None;
    };

    if let Some(json_mt) = content.get("application/json").and_then(|v| v.as_object()) {
        if let Some(example) = json_mt.get("example") {
            return Body::Json(example.clone());
        }
        if let Some(schema) = json_mt.get("schema") {
            return Body::Json(synthesize_example(schema));
        }
        return Body::Json(json!({}));
    }

    if let Some(form_mt) = content
        .get("application/x-www-form-urlencoded")
        .and_then(|v| v.as_object())
    {
        if let Some(example) = form_mt.get("example").and_then(|e| e.as_object()) {
            let mut map = IndexMap::new();
            for (k, v) in example {
                map.insert(k.clone(), json_scalar_to_string(v));
            }
            return Body::Form(map);
        }
    }

    Body::None
}

fn synthesize_example(schema: &Value) -> Value {
    if let Some(ex) = schema.get("example") {
        return ex.clone();
    }
    match schema.get("type").and_then(|t| t.as_str()) {
        Some("object") => {
            let mut map = Map::new();
            if let Some(props) = schema.get("properties").and_then(|p| p.as_object()) {
                for (k, v) in props {
                    map.insert(k.clone(), synthesize_example(v));
                }
            }
            Value::Object(map)
        }
        Some("array") => {
            let item = schema
                .get("items")
                .map(synthesize_example)
                .unwrap_or(Value::Null);
            Value::Array(vec![item])
        }
        Some("integer") | Some("number") => json!(0),
        Some("boolean") => json!(false),
        _ => json!(""),
    }
}

fn resolve_auth(
    security_arr: &[Value],
    schemes: Option<&Map<String, Value>>,
) -> Option<Auth> {
    let first = security_arr.first()?.as_object()?;
    let scheme_name = first.keys().next()?;
    let scheme_obj = schemes?.get(scheme_name)?.as_object()?;

    match scheme_obj.get("type").and_then(|v| v.as_str()) {
        Some("http") => match scheme_obj.get("scheme").and_then(|v| v.as_str()) {
            Some("bearer") => Some(Auth::Bearer {
                token: "secret:API_TOKEN".into(),
            }),
            Some("basic") => Some(Auth::Basic {
                username: "{{ env.username }}".into(),
                password: "secret:PASSWORD".into(),
            }),
            _ => None,
        },
        Some("apiKey") => {
            let key = scheme_obj
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("X-API-Key")
                .to_string();
            let in_query = scheme_obj.get("in").and_then(|v| v.as_str()) == Some("query");
            Some(Auth::ApiKey {
                key,
                value: "secret:API_KEY".into(),
                in_query,
            })
        }
        _ => None,
    }
}

fn extract_assertions(op: &Map<String, Value>) -> Vec<Assertion> {
    let mut assertions = Vec::new();
    if let Some(responses) = op.get("responses").and_then(|r| r.as_object()) {
        for code_str in responses.keys() {
            if let Ok(code) = code_str.parse::<u16>() {
                if (200..300).contains(&code) {
                    assertions.push(Assertion::Status { status: code });
                    break;
                }
            }
        }
    }
    assertions
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_and_export_openapi_round_trip() {
        let openapi_yaml = r#"
openapi: 3.0.3
info:
  title: Petstore Mini
  description: Sample OpenAPI spec
servers:
  - url: https://api.petstore.local/v1
components:
  securitySchemes:
    bearerAuth:
      type: http
      scheme: bearer
security:
  - bearerAuth: []
paths:
  /pets/{petId}:
    get:
      operationId: getPet
      summary: Fetch pet by ID
      parameters:
        - name: expand
          in: query
          example: "owner"
      responses:
        "200":
          description: OK
  /pets:
    post:
      operationId: createPet
      requestBody:
        content:
          application/json:
            schema:
              type: object
              properties:
                name:
                  type: string
                  example: "Fluffy"
      responses:
        "201":
          description: Created
"#;

        let col = import_openapi(openapi_yaml).expect("import openapi");
        assert_eq!(col.name, "Petstore Mini");
        assert_eq!(col.base_url.as_deref(), Some("https://api.petstore.local/v1"));
        assert_eq!(col.requests.len(), 2);

        let get_pet = col.requests.iter().find(|r| r.id == "getPet").unwrap();
        assert_eq!(get_pet.url, "{{ env.base_url }}/pets/{{ env.petId }}");
        assert_eq!(get_pet.query.get("expand").map(String::as_str), Some("owner"));
        assert!(matches!(get_pet.auth, Auth::Bearer { .. }));
        assert_eq!(get_pet.assertions, vec![Assertion::Status { status: 200 }]);

        let create_pet = col.requests.iter().find(|r| r.id == "createPet").unwrap();
        assert_eq!(create_pet.body, Body::Json(json!({ "name": "Fluffy" })));
        assert_eq!(create_pet.assertions, vec![Assertion::Status { status: 201 }]);

        let exported = export_openapi_yaml(&col).expect("export openapi yaml");
        let reimported = import_openapi(&exported).expect("re-import exported");
        assert_eq!(reimported.name, col.name);
        assert_eq!(reimported.requests.len(), 2);
    }
}
