//! Tauri v2 desktop entrypoint for `salt-desktop`.

#[cfg(feature = "tauri-app")]
mod app {
    use indexmap::IndexMap;
    use salt_core::ReqwestExecutor;
    use salt_desktop::DesktopBridge;
    use salt_model::RunResult;
    use salt_storage::FsStorage;
    use serde_json::Value;
    use std::sync::Arc;

    type ProdBridge = DesktopBridge<ReqwestExecutor, FsStorage>;

    #[tauri::command]
    fn validate_yaml(state: tauri::State<'_, ProdBridge>, yaml: String) -> Result<Vec<String>, String> {
        state.validate_yaml(&yaml).map_err(|e| e.to_string())
    }

    #[tauri::command]
    fn workflow_mermaid(state: tauri::State<'_, ProdBridge>, yaml: String) -> Result<String, String> {
        state.workflow_mermaid(&yaml).map_err(|e| e.to_string())
    }

    #[tauri::command]
    async fn run_yaml(
        state: tauri::State<'_, ProdBridge>,
        yaml: String,
        env_name: Option<String>,
        inputs: IndexMap<String, Value>,
    ) -> Result<RunResult, String> {
        state
            .run_yaml(&yaml, env_name.as_deref(), &inputs)
            .await
            .map_err(|e| e.to_string())
    }

    #[tauri::command]
    fn import_openapi(state: tauri::State<'_, ProdBridge>, spec: String) -> Result<String, String> {
        state.import_openapi_spec(&spec).map_err(|e| e.to_string())
    }

    #[tauri::command]
    fn export_openapi(
        state: tauri::State<'_, ProdBridge>,
        yaml: String,
        json: bool,
    ) -> Result<String, String> {
        state
            .export_openapi_spec(&yaml, json)
            .map_err(|e| e.to_string())
    }

    pub fn run() {
        let bridge = DesktopBridge::new(
            Arc::new(ReqwestExecutor::default()),
            Arc::new(FsStorage::new(".salt-desktop")),
        );
        tauri::Builder::default()
            .manage(bridge)
            .invoke_handler(tauri::generate_handler![
                validate_yaml,
                workflow_mermaid,
                run_yaml,
                import_openapi,
                export_openapi
            ])
            .run(tauri::generate_context!())
            .expect("error running Tasting Salt desktop");
    }
}

fn main() {
    #[cfg(feature = "tauri-app")]
    app::run();

    #[cfg(not(feature = "tauri-app"))]
    eprintln!("Build with `--features tauri-app` (requires system WebKit/GTK libraries) to launch the Tauri GUI.");
}
