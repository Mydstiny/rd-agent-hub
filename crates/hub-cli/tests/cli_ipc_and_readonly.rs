use hub_core::ipc::start_ipc_server;
use hub_core::paths::HubPaths;
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::storage::{Database, now_ms};
use hub_proto::OpState;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::process::Command;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p =
            std::env::temp_dir().join(format!("rdhub-cli-{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn hub_cli_readonly_commands_via_ipc_and_offline_never_corrupt_running_receipts() {
    let tmp = TempDir::new("p0-07-cli");
    let data_dir = tmp.path().join("hub");
    let paths = HubPaths::from_root(&data_dir);
    let cli_bin = env!("CARGO_BIN_EXE_hub-cli");

    let rt = HubRuntime::start(
        paths.clone(),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
    )
    .await
    .unwrap();
    let ipc = start_ipc_server(Arc::clone(&rt)).unwrap();

    // Insert an in-flight running receipt
    assert!(
        rt.db
            .insert_running_receipt("dev_cli", "op_cli_1", "turn.send", "h1", now_ms())
            .unwrap()
    );

    // 1. Run `hub-cli status --json` while daemon runs -> talks over local IPC, preserves running receipt!
    let status_out = Command::new(cli_bin)
        .args(["status", "--json", "--data-dir"])
        .arg(&data_dir)
        .output()
        .await
        .expect("run hub-cli status");
    assert!(
        status_out.status.success(),
        "hub-cli status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["running"], true);
    assert_eq!(status_json["instance"], rt.pki.instance_id());

    // 2. Run `hub-cli storage --json` while daemon runs -> succeeds via IPC, preserves running receipt!
    let storage_out = Command::new(cli_bin)
        .args(["storage", "--json", "--data-dir"])
        .arg(&data_dir)
        .output()
        .await
        .expect("run hub-cli storage");
    assert!(
        storage_out.status.success(),
        "hub-cli storage failed: {}",
        String::from_utf8_lossy(&storage_out.stderr)
    );

    // 3. Run `hub-cli export-diagnostics` while daemon runs -> succeeds via IPC!
    let diag_file = tmp.path().join("diag-live.json");
    let diag_out = Command::new(cli_bin)
        .args(["export-diagnostics"])
        .arg(&diag_file)
        .arg("--data-dir")
        .arg(&data_dir)
        .output()
        .await
        .expect("run hub-cli export-diagnostics");
    assert!(
        diag_out.status.success(),
        "hub-cli export-diagnostics failed: {}",
        String::from_utf8_lossy(&diag_out.stderr)
    );
    assert!(diag_file.exists());

    // 4. Mutating command `hub-cli pair` MUST be refused while daemon holds single-instance lock!
    let pair_out = Command::new(cli_bin)
        .args(["pair", "--data-dir"])
        .arg(&data_dir)
        .output()
        .await
        .expect("run hub-cli pair");
    assert!(
        !pair_out.status.success(),
        "hub-cli pair must fail while daemon is running"
    );

    // Verify in-flight receipt is STILL `running`!
    assert_eq!(
        rt.db
            .get_receipt("dev_cli", "op_cli_1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Running
    );

    // 5. Stop daemon -> offline `hub-cli status --json` and `storage --json` use read-only DB and STILL preserve running receipt!
    ipc.shutdown().await;
    drop(rt);

    let offline_status = Command::new(cli_bin)
        .args(["status", "--json", "--data-dir"])
        .arg(&data_dir)
        .output()
        .await
        .expect("run offline hub-cli status");
    assert!(
        offline_status.status.success(),
        "offline hub-cli status failed: {}",
        String::from_utf8_lossy(&offline_status.stderr)
    );
    let offline_json: serde_json::Value = serde_json::from_slice(&offline_status.stdout).unwrap();
    assert_eq!(offline_json["running"], false);

    let db_check = Database::open_read_only(&paths.db_file()).unwrap();
    assert_eq!(
        db_check
            .get_receipt("dev_cli", "op_cli_1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Running
    );
}
