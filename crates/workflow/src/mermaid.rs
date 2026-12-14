//! Mermaid-flowchart export for [`Workflow`]s.
//!
//! Lossless-enough representation: every step becomes a node shape that
//! reflects its kind, and every declared [`Edge`] becomes an arrow. Branch
//! guards (`if: ...`) and loops render through dedicated shapes so a reader
//! can follow the DAG at a glance. The output is `mermaid` 10.x `flowchart`
//! syntax and renders in GitHub, Obsidian, VS Code, and the Mermaid Live
//! Editor without a preamble.

use salt_model::{StepKind, Workflow};
use std::fmt::Write;

/// Convert a [`Workflow`] into a mermaid `flowchart TD` document.
///
/// The returned string is self-contained — the caller may wrap it in a
/// ```` ```mermaid ```` fence if embedding into Markdown.
pub fn to_mermaid(wf: &Workflow) -> String {
    let mut out = String::new();
    writeln!(out, "flowchart TD").ok();
    if !wf.name.is_empty() {
        writeln!(out, "    %% workflow: {}", escape_comment(&wf.name)).ok();
    }

    // Virtual entry and exit nodes make the diagram readable even for
    // single-step workflows and single-source DAGs.
    writeln!(out, "    __start__([start])").ok();
    writeln!(out, "    __end__([end])").ok();

    // Steps become nodes shaped by kind.
    for step in &wf.steps {
        let (open, close) = shape_for(&step.kind);
        let label = step_label(step);
        writeln!(
            out,
            "    {id}{open}\"{label}\"{close}",
            id = node_id(&step.id),
            open = open,
            close = close,
            label = escape_label(&label),
        )
        .ok();
    }

    // Declared edges — guards render on the arrow.
    for edge in &wf.edges {
        let arrow = match &edge.guard {
            Some(g) if !g.trim().is_empty() => format!("-- \"{}\" -->", escape_label(g)),
            _ => "-->".to_string(),
        };
        writeln!(
            out,
            "    {from} {arrow} {to}",
            from = node_id(&edge.from),
            arrow = arrow,
            to = node_id(&edge.to),
        )
        .ok();
    }

    // Branches without an explicit edge still have logical then/else targets.
    for step in &wf.steps {
        if let StepKind::Branch(b) = &step.kind {
            writeln!(
                out,
                "    {} -- \"then\" --> {}",
                node_id(&step.id),
                node_id(&b.then_step)
            )
            .ok();
            if let Some(else_id) = &b.else_step {
                writeln!(
                    out,
                    "    {} -- \"else\" --> {}",
                    node_id(&step.id),
                    node_id(else_id)
                )
                .ok();
            }
        }
    }

    // Wire start -> sources and sinks -> end so orphan nodes still connect.
    let (sources, sinks) = sources_and_sinks(wf);
    for s in sources {
        writeln!(out, "    __start__ --> {}", node_id(&s)).ok();
    }
    for s in sinks {
        writeln!(out, "    {} --> __end__", node_id(&s)).ok();
    }

    // Optional: style by kind so it reads at a glance.
    writeln!(out).ok();
    writeln!(
        out,
        "    classDef request fill:#bfdbfe,stroke:#1e40af,color:#000"
    )
    .ok();
    writeln!(
        out,
        "    classDef script fill:#fde68a,stroke:#a16207,color:#000"
    )
    .ok();
    writeln!(
        out,
        "    classDef control fill:#fecaca,stroke:#991b1b,color:#000"
    )
    .ok();
    writeln!(
        out,
        "    classDef io fill:#bbf7d0,stroke:#166534,color:#000"
    )
    .ok();
    for step in &wf.steps {
        let class = class_for(&step.kind);
        writeln!(out, "    class {} {}", node_id(&step.id), class).ok();
    }

    out
}

fn sources_and_sinks(wf: &Workflow) -> (Vec<String>, Vec<String>) {
    use std::collections::HashSet;
    let ids: HashSet<&str> = wf.steps.iter().map(|s| s.id.as_str()).collect();
    let mut has_incoming: HashSet<&str> = HashSet::new();
    let mut has_outgoing: HashSet<&str> = HashSet::new();
    for e in &wf.edges {
        if ids.contains(e.from.as_str()) {
            has_outgoing.insert(e.from.as_str());
        }
        if ids.contains(e.to.as_str()) {
            has_incoming.insert(e.to.as_str());
        }
    }
    for s in &wf.steps {
        if let StepKind::Branch(b) = &s.kind {
            has_outgoing.insert(s.id.as_str());
            if ids.contains(b.then_step.as_str()) {
                has_incoming.insert(b.then_step.as_str());
            }
            if let Some(e) = &b.else_step {
                if ids.contains(e.as_str()) {
                    has_incoming.insert(e.as_str());
                }
            }
        }
    }
    let sources: Vec<String> = wf
        .steps
        .iter()
        .filter(|s| !has_incoming.contains(s.id.as_str()))
        .map(|s| s.id.clone())
        .collect();
    let sinks: Vec<String> = wf
        .steps
        .iter()
        .filter(|s| !has_outgoing.contains(s.id.as_str()))
        .map(|s| s.id.clone())
        .collect();
    (sources, sinks)
}

fn shape_for(kind: &StepKind) -> (&'static str, &'static str) {
    match kind {
        StepKind::Request(_) => ("[", "]"),
        StepKind::Script(_) => ("[/", "/]"),
        StepKind::Branch(_) => ("{", "}"),
        StepKind::Loop(_) => ("[[", "]]"),
        StepKind::Parallel(_) => ("[(", ")]"),
        StepKind::Delay(_) => ("((", "))"),
        StepKind::WaitFor(_) => ("[\\", "\\]"),
        StepKind::Assert(_) => ("{{", "}}"),
        StepKind::Checkpoint(_) => (">", "]"),
        StepKind::SubWorkflow(_) => ("[[", "]]"),
        StepKind::Webhook(_) => ("[/", "\\]"),
        _ => ("[", "]"),
    }
}

fn class_for(kind: &StepKind) -> &'static str {
    match kind {
        StepKind::Request(_) | StepKind::WaitFor(_) | StepKind::Webhook(_) => "request",
        StepKind::Script(_) | StepKind::Assert(_) => "script",
        StepKind::Branch(_) | StepKind::Loop(_) | StepKind::Parallel(_) => "control",
        StepKind::Delay(_) | StepKind::Checkpoint(_) | StepKind::SubWorkflow(_) => "io",
        _ => "io",
    }
}

fn step_label(step: &salt_model::Step) -> String {
    let base = step.name.clone().unwrap_or_else(|| step.id.clone());
    let kind = match &step.kind {
        StepKind::Request(r) => format!(
            "{} {}",
            format!("{:?}", r.request.method).to_uppercase(),
            r.request.url
        ),
        StepKind::Script(_) => "script".into(),
        StepKind::Branch(b) => format!("if {}", b.condition),
        StepKind::Loop(l) => match (&l.over, &l.while_expr) {
            (Some(o), _) => format!("for {o}"),
            (_, Some(w)) => format!("while {w}"),
            _ => "loop".into(),
        },
        StepKind::Parallel(p) => match p.count {
            Some(c) => format!("parallel x{c}"),
            None => "parallel".into(),
        },
        StepKind::Delay(d) => format!("delay {}ms", d.duration_ms),
        StepKind::WaitFor(w) => format!("wait until {}", w.until),
        StepKind::Assert(_) => "assert".into(),
        StepKind::Checkpoint(c) => match &c.label {
            Some(l) => format!("checkpoint: {l}"),
            None => "checkpoint".into(),
        },
        StepKind::SubWorkflow(s) => format!("subworkflow {}", s.workflow.id),
        StepKind::Webhook(_) => "webhook".into(),
        _ => "step".into(),
    };
    format!("{base}\n{kind}")
}

/// Mermaid identifiers must match `[A-Za-z0-9_]+`; sanitize step ids.
fn node_id(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 1);
    out.push('s');
    for c in raw.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            out.push(c);
        } else {
            out.push('_');
        }
    }
    out
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "<br/>")
}

fn escape_comment(s: &str) -> String {
    s.replace('\n', " ").replace('\r', " ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_model::{Edge, HttpMethod, RequestSpec, Step, Workflow};

    fn ws(ty: StepKind, id: &str) -> Step {
        Step {
            id: id.into(),
            name: None,
            on_error: Default::default(),
            timeout_ms: None,
            kind: ty,
        }
    }

    fn req(url: &str) -> StepKind {
        StepKind::Request(salt_model::RequestStep {
            request: RequestSpec {
                id: "r".into(),
                name: None,
                method: HttpMethod::Get,
                url: url.into(),
                headers: Default::default(),
                query: Default::default(),
                auth: Default::default(),
                body: Default::default(),
                timeout_ms: None,
                pre_script: None,
                post_script: None,
                assertions: vec![],
            },
        })
    }

    #[test]
    fn empty_workflow_still_produces_start_and_end() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "wf".into(),
            name: "empty".into(),
            version: 1,
            inputs: vec![],
            environments: Default::default(),
            steps: vec![],
            edges: vec![],
            outputs: Default::default(),
            budget_ms: None,
        };
        let m = to_mermaid(&wf);
        assert!(m.contains("flowchart TD"));
        assert!(m.contains("__start__"));
        assert!(m.contains("__end__"));
    }

    #[test]
    fn linear_workflow_renders_edges_and_classes() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "wf".into(),
            name: "linear".into(),
            version: 1,
            inputs: vec![],
            environments: Default::default(),
            steps: vec![
                ws(req("https://a.example"), "a"),
                ws(req("https://b.example"), "b"),
            ],
            edges: vec![Edge {
                from: "a".into(),
                to: "b".into(),
                guard: None,
            }],
            outputs: Default::default(),
            budget_ms: None,
        };
        let m = to_mermaid(&wf);
        assert!(m.contains("sa["));
        assert!(m.contains("sb["));
        assert!(m.contains("sa --> sb"));
        // Virtual start wires to the source; sink wires to end.
        assert!(m.contains("__start__ --> sa"));
        assert!(m.contains("sb --> __end__"));
        assert!(m.contains("class sa request"));
    }

    #[test]
    fn branch_renders_then_else_arrows() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "wf".into(),
            name: "branching".into(),
            version: 1,
            inputs: vec![],
            environments: Default::default(),
            steps: vec![
                ws(
                    StepKind::Branch(salt_model::BranchStep {
                        condition: "x == 1".into(),
                        then_step: "yes".into(),
                        else_step: Some("no".into()),
                    }),
                    "pick",
                ),
                ws(req("https://y.example"), "yes"),
                ws(req("https://n.example"), "no"),
            ],
            edges: vec![],
            outputs: Default::default(),
            budget_ms: None,
        };
        let m = to_mermaid(&wf);
        assert!(m.contains("spick{\""));
        assert!(m.contains("\"then\" --> syes"));
        assert!(m.contains("\"else\" --> sno"));
    }

    #[test]
    fn node_ids_sanitize_non_alnum() {
        assert_eq!(node_id("foo"), "sfoo");
        assert_eq!(node_id("foo-bar"), "sfoo_bar");
        assert_eq!(node_id("a.b.c"), "sa_b_c");
    }

    #[test]
    fn labels_escape_quotes() {
        assert_eq!(escape_label("she said \"hi\""), "she said \\\"hi\\\"");
        assert_eq!(escape_label("a\nb"), "a<br/>b");
    }
}
