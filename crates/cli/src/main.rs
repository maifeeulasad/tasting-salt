//! `salt` CLI binary — validates and executes Tasting Salt collections and workflows.

use clap::{Parser, Subcommand};
use indexmap::IndexMap;
use salt_core::{
    AllowAllPolicy, DefaultAssertionEvaluator, EnvSecretStore, PolicyEnforcer, ReqwestExecutor,
    SsrfPolicyEnforcer,
};
use salt_error::{ExitCode, Result, SaltError};
use salt_executor::{EventSink, StdoutEventSink, VecEventSink};
use salt_expr::RhaiEngine;
use salt_runner::Runner;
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
        /// Print verbose step progress.
        #[arg(long, short = 'v')]
        verbose: bool,
        /// Directory for persisting run history.
        #[arg(long, default_value = ".salt")]
        state_dir: PathBuf,
    },
    /// Validate a collection or workflow YAML file without sending HTTP requests.
    Validate {
        /// Path to the YAML file.
        file: PathBuf,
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
            let sink: Arc<dyn EventSink> = if json {
                Arc::new(VecEventSink::new())
            } else {
                Arc::new(StdoutEventSink { verbose })
            };

            let engine = Arc::new(RhaiEngine::new());
            let runner = Runner::new(
                Arc::new(ReqwestExecutor::new(policy)),
                Arc::new(FsStorage::new(state_dir)),
                engine.clone(),
                Arc::new(EnvSecretStore),
                Arc::new(DefaultAssertionEvaluator::new(engine)),
                sink,
                "local",
            );

            let result = runner.run_yaml(&yaml, env.as_deref(), &parsed_inputs).await?;
            if json {
                let rendered = serde_json::to_string_pretty(&result)
                    .map_err(|e| SaltError::internal(format!("json encode failed: {e}")))?;
                println!("{rendered}");
            }

            if result.is_success() {
                Ok(ExitCode::Success)
            } else {
                Ok(ExitCode::AssertionFailed)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_run_and_validate() {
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
        ])
        .unwrap();
        assert!(matches!(c2.command, Commands::Run { strict_ssrf: true, json: true, .. }));
    }
}
