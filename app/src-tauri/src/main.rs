#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

#[tauri::command]
fn hub_version() -> String {
    let defaults = hub_core::HubConfig::default();
    format!(
        "{} (protocol v{}, default port {})",
        env!("CARGO_PKG_VERSION"),
        hub_proto::PROTOCOL_VERSION,
        defaults.port
    )
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![hub_version])
        .run(tauri::generate_context!())
        .expect("error while running RD Agent Hub");
}
