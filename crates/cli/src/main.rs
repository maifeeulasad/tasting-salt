//! `salt` CLI binary — validates, executes, and replays Tasting Salt collections and workflows.

use clap::{Parser, Subcommand};
use indexmap::IndexMap;
use salt_core::{
    AllowAllPolicy, DefaultAssertionEvaluator, EnvSecretStore, PolicyEnforcer,
    RedactingSecretStore, ReplayHttpExecutor, ReqwestExecutor, SecretRedactor, SsrfPolicyEnforcer,
};
use salt_error::{ExitCode, Result, SaltError};
use salt_executor::{EventSink, RedactingEventSink, StdoutEventSink, VecEventSink};
use salt_expr::RhaiEngine;
use salt_model::{export_openapi, export_openapi_yaml, import_openapi, RunResult};
use salt_runner::{compute_latency_stats, parse_artifact_yaml, to_junit_xml, Artifact, Runner};
use salt_storage::FsStorage;
use serde_json::Value;
use std::path::PathBuf;
use std::process;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(name = "salt", version, about = "Tasting Salt API testing & workflow CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Execute a collection (.api.yaml) or workflow (.wf.yaml) file.
    Run {
        /// Path to the YAML file.
        file: PathBuf,
        /// Named environment to activate.
        #[arg(long, short = 'e')]
        env: Option<String>,
        /// JSON object of workflow input parameters.
        #[arg(long, default_value = "{}")]
        inputs: String,
        /// Enforce SSRF policy (blocks localhost, RFC1918, and metadata IPs).
        #[arg(long)]
        strict_ssrf: bool,
        /// Emit full RunResult JSON to stdout.
        #[arg(long)]
        json: bool,
        /// Write a JUnit XML report to the given path.
        #[arg(long)]
        junit: Option<PathBuf>,
        /// Print latency percentile summary (p50/p95/p99, error rate).
        #[arg(long)]
        summary: bool,
        /// Print verbose step progress.
        #[arg(long, short = 'v')]
        verbose: bool,
        /// Directory for persisting run history.
        #[arg(long, default_value = ".salt")]
        state_dir: PathBuf,
    },
    /// Replay a collection or workflow offline using HTTP responses recorded in a RunResult JSON.
    Replay {
        /// Path to the YAML file.
        file: PathBuf,
        /// Path to the recorded RunResult JSON file (e.g. `.salt/local/runs/<id>.json`).
        run_file: PathBuf,
        /// Named environment to activate.
        #[arg(long, short = 'e')]
        env: Option<String>,
        /// JSON object of workflow input parameters.
        #[arg(long, default_value = "{}")]
        inputs: String,
        /// Emit full RunResult JSON to stdout.
        #[arg(long)]
        json: bool,
        /// Write a JUnit XML report to the given path.
        #[arg(long)]
        junit: Option<PathBuf>,
        /// Print latency percentile summary (p50/p95/p99, error rate).
        #[arg(long)]
        summary: bool,
        /// Print verbose step progress.
        #[arg(long, short = 'v')]
        verbose: bool,
        /// Directory for persisting replay run history.
        #[arg(long, default_value = ".salt")]
        state_dir: PathBuf,
    },
    /// Validate a collection or workflow YAML file without sending HTTP requests.
    Validate {
        /// Path to the YAML file.
        file: PathBuf,
    },
    /// Export a workflow YAML file as a mermaid flowchart (prints to stdout or `--out`).
    Mermaid {
        /// Path to the workflow (.wf.yaml) file.
        file: PathBuf,
        /// Write the diagram to this path instead of stdout.
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        /// Wrap the output in a ```mermaid Markdown fence.
        #[arg(long)]
        fenced: bool,
    },
    /// Import an OpenAPI 3.0 / 3.1 (YAML or JSON) specification into a Collection YAML.
    ImportOpenapi {
        /// Path to the OpenAPI spec file.
        file: PathBuf,
        /// Write the resulting `.api.yaml` to this path instead of stdout.
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
    },
    /// Export a Collection (.api.yaml) as an OpenAPI 3.0.3 specification.
    ExportOpenapi {
        /// Path to the Collection `.api.yaml` file.
        file: PathBuf,
        /// Write the OpenAPI spec to this path instead of stdout.
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        /// Emit JSON instead of YAML.
        #[arg(long)]
        json: bool,
    },
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    let code = match run_cli(cli).await {
        Ok(c) => c,
        Err(err) => {
            eprintln!("error: {err}");
            err.exit_code()
        }
    };
    process::exit(code.as_i32());
}

async fn run_cli(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Commands::Validate { file } => {
            let yaml = std::fs::read_to_string(&file)
                .map_err(|e| SaltError::config(format!("failed reading `{}`: {e}", file.display())))?;
            let engine = Arc::new(RhaiEngine::new());
            let runner = Runner::new(
                Arc::new(ReqwestExecutor::default()),
                Arc::new(FsStorage::new(".salt")),
                engine.clone(),
                Arc::new(EnvSecretStore),
                Arc::new(DefaultAssertionEvaluator::new(engine)),
                Arc::new(VecEventSink::new()),
                "local",
            );
            let warnings = runner.validate_yaml(&yaml)?;
            for w in warnings {
                eprintln!("warning: {w}");
            }
            println!("✓ `{}` is valid", file.display());
            Ok(ExitCode::Success)
        }
        Commands::Run {
            file,
            env,
            inputs,
            strict_ssrf,
            json,
            junit,
            summary,
            verbose,
            state_dir,
        } => {
            let yaml = std::fs::read_to_string(&file)
                .map_err(|e| SaltError::config(format!("failed reading `{}`: {e}", file.display())))?;
            let parsed_inputs: IndexMap<String, Value> = serde_json::from_str(&inputs)
                .map_err(|e| SaltError::config(format!("invalid --inputs JSON: {e}")))?;

            let policy: Arc<dyn PolicyEnforcer> = if strict_ssrf {
                Arc::new(SsrfPolicyEnforcer)
            } else {
                Arc::new(AllowAllPolicy)
            };
            let redactor = Arc::new(SecretRedactor::new());
            let secrets = Arc::new(RedactingSecretStore::new(
                Arc::new(EnvSecretStore),
                redactor.clone(),
            ));
            let base_sink: Arc<dyn EventSink> = if json {
                Arc::new(VecEventSink::new())
            } else {
                Arc::new(StdoutEventSink { verbose })
            };
            let sink = Arc::new(RedactingEventSink::new(base_sink, redactor));

            let engine = Arc::new(RhaiEngine::new());
            let runner = Runner::new(
                Arc::new(ReqwestExecutor::new(policy)),
                Arc::new(FsStorage::new(state_dir)),
                engine.clone(),
                secrets,
                Arc::new(DefaultAssertionEvaluator::new(engine)),
                sink,
                "local",
            );

            let result = runner.run_yaml(&yaml, env.as_deref(), &parsed_inputs).await?;
            emit_reports(&result, json, junit.as_deref())?;
            if summary {
                let s = compute_latency_stats(&result);
                eprintln!(
                    "Summary: {}/{} passed (error_rate={:.1}%) | latency min={}ms p50={}ms p95={}ms p99={}ms max={}ms",
                    s.passed,
                    s.total_steps,
                    s.error_rate * 100.0,
                    s.min_ms,
                    s.p50_ms,
                    s.p95_ms,
                    s.p99_ms,
                    s.max_ms
                );
            }
            Ok(if result.is_success() {
                ExitCode::Success
            } else {
                ExitCode::AssertionFailed
            })
        }
        Commands::Replay {
            file,
            run_file,
            env,
            inputs,
            json,
            junit,
            summary,
            verbose,
            state_dir,
        } => {
            let yaml = std::fs::read_to_string(&file)
                .map_err(|e| SaltError::config(format!("failed reading `{}`: {e}", file.display())))?;
            let run_raw = std::fs::read_to_string(&run_file).map_err(|e| {
                SaltError::config(format!("failed reading `{}`: {e}", run_file.display()))
            })?;
            let recorded: RunResult = serde_json::from_str(&run_raw)
                .map_err(|e| SaltError::config(format!("invalid RunResult JSON: {e}")))?;
            let parsed_inputs: IndexMap<String, Value> = serde_json::from_str(&inputs)
                .map_err(|e| SaltError::config(format!("invalid --inputs JSON: {e}")))?;

            let redactor = Arc::new(SecretRedactor::new());
            let secrets = Arc::new(RedactingSecretStore::new(
                Arc::new(EnvSecretStore),
                redactor.clone(),
            ));
            let base_sink: Arc<dyn EventSink> = if json {
                Arc::new(VecEventSink::new())
            } else {
                Arc::new(StdoutEventSink { verbose })
            };
            let sink = Arc::new(RedactingEventSink::new(base_sink, redactor));

            let engine = Arc::new(RhaiEngine::new());
            let runner = Runner::new(
                Arc::new(ReplayHttpExecutor::from_run_result(&recorded)),
                Arc::new(FsStorage::new(state_dir)),
                engine.clone(),
                secrets,
                Arc::new(DefaultAssertionEvaluator::new(engine)),
                sink,
                "local",
            );

            let result = runner.run_yaml(&yaml, env.as_deref(), &parsed_inputs).await?;
            emit_reports(&result, json, junit.as_deref())?;
            if summary {
                let s = compute_latency_stats(&result);
                eprintln!(
                    "Summary: {}/{} passed (error_rate={:.1}%) | latency min={}ms p50={}ms p95={}ms p99={}ms max={}ms",
                    s.passed,
                    s.total_steps,
                    s.error_rate * 100.0,
                    s.min_ms,
                    s.p50_ms,
                    s.p95_ms,
                    s.p99_ms,
                    s.max_ms
                );
            }
            Ok(if result.is_success() {
                ExitCode::Success
            } else {
                ExitCode::AssertionFailed
            })
        }
        Commands::Mermaid { file, out, fenced } => {
            let yaml = std::fs::read_to_string(&file)
                .map_err(|e| SaltError::config(format!("failed reading `{}`: {e}", file.display())))?;
            let wf: salt_model::Workflow = serde_yaml::from_str(&yaml)
                .map_err(|e| SaltError::config(format!("parse workflow: {e}")))?;
            let mut diagram = salt_workflow::to_mermaid(&wf);
            if fenced {
                diagram = format!("```mermaid\n{diagram}```\n");
            }
            match out {
                Some(path) => {
                    std::fs::write(&path, &diagram).map_err(|e| {
                        SaltError::storage(format!("write `{}`: {e}", path.display()))
                    })?;
                    eprintln!("✓ wrote mermaid diagram to {}", path.display());
                }
                None => print!("{diagram}"),
            }
            Ok(ExitCode::Success)
        }
        Commands::ImportOpenapi { file, out } => {
            let raw = std::fs::read_to_string(&file).map_err(|e| {
                SaltError::config(format!("failed reading `{}`: {e}", file.display()))
            })?;
            let col = import_openapi(&raw)?;
            let rendered = serde_yaml::to_string(&col)
                .map_err(|e| SaltError::internal(format!("yaml encode failed: {e}")))?;
            match out {
                Some(path) => {
                    std::fs::write(&path, &rendered).map_err(|e| {
                        SaltError::storage(format!("failed writing `{}`: {e}", path.display()))
                    })?;
                }
                None => print!("{rendered}"),
            }
            Ok(ExitCode::Success)
        }
        Commands::ExportOpenapi { file, out, json } => {
            let raw = std::fs::read_to_string(&file).map_err(|e| {
                SaltError::config(format!("failed reading `{}`: {e}", file.display()))
            })?;
            let col = match parse_artifact_yaml(&raw)? {
                Artifact::Collection(c) => c,
                Artifact::Workflow(_) => {
                    return Err(SaltError::validation(
                        "`export-openapi` requires a Collection (.api.yaml), not a Workflow",
                    ));
                }
            };
            let rendered = if json {
                serde_json::to_string_pretty(&export_openapi(&col))
                    .map_err(|e| SaltError::internal(format!("json encode failed: {e}")))?
            } else {
                export_openapi_yaml(&col)?
            };
            match out {
                Some(path) => {
                    std::fs::write(&path, &rendered).map_err(|e| {
                        SaltError::storage(format!("failed writing `{}`: {e}", path.display()))
                    })?;
                }
                None => print!("{rendered}"),
            }
            Ok(ExitCode::Success)
        }
    }
}

fn emit_reports(result: &RunResult, json: bool, junit: Option<&std::path::Path>) -> Result<()> {
    if json {
        let rendered = serde_json::to_string_pretty(result)
            .map_err(|e| SaltError::internal(format!("json encode failed: {e}")))?;
        println!("{rendered}");
    }
    if let Some(path) = junit {
        let xml = to_junit_xml(result);
        std::fs::write(path, xml)
            .map_err(|e| SaltError::storage(format!("failed writing `{}`: {e}", path.display())))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_run_replay_and_validate() {
        let c1 = Cli::try_parse_from(["salt", "validate", "examples/hello.api.yaml"]).unwrap();
        assert!(matches!(c1.command, Commands::Validate { .. }));

        let c2 = Cli::try_parse_from([
            "salt",
            "run",
            "examples/signup_e2e.wf.yaml",
            "--env",
            "dev",
            "--strict-ssrf",
            "--json",
            "--junit",
            "report.xml",
        ])
        .unwrap();
        assert!(matches!(
            c2.command,
            Commands::Run {
                strict_ssrf: true,
                json: true,
                junit: Some(_),
                ..
            }
        ));

        let c3 = Cli::try_parse_from([
            "salt",
            "replay",
            "examples/hello.api.yaml",
            "run.json",
            "--junit",
            "out.xml",
        ])
        .unwrap();
        assert!(matches!(c3.command, Commands::Replay { .. }));

        let c4 = Cli::try_parse_from([
            "salt",
            "mermaid",
            "examples/signup_e2e.wf.yaml",
            "--out",
            "signup.mmd",
            "--fenced",
        ])
        .unwrap();
        assert!(matches!(
            c4.command,
            Commands::Mermaid {
                out: Some(_),
                fenced: true,
                ..
            }
        ));

        let c5 = Cli::try_parse_from(["salt", "import-openapi", "petstore.yaml"]).unwrap();
        assert!(matches!(c5.command, Commands::ImportOpenapi { .. }));

        let c6 = Cli::try_parse_from([
            "salt",
            "export-openapi",
            "examples/hello.api.yaml",
            "--json",
        ])
        .unwrap();
        assert!(matches!(c6.command, Commands::ExportOpenapi { json: true, .. }));
    }
}
