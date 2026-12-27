//! `HubRuntime::harness_sign_in`: one at a time per harness, cancellable, re-probes afterwards.

use hub_adapters::testing::fake_proc::{FakeProcessSpawner, FixtureStep, parse_fixture_ndjson};
use hub_adapters::workbuddy::WorkBuddyAdapter;
use hub_core::{HubPaths, HubRuntime, RuntimeTuning};
use hub_proto::{HarnessId, HarnessState};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn script(finish: bool) -> Vec<FixtureStep> {
    let mut lines = vec![
        json!({"dir":"in","expect":{"request":{"subtype":"initialize"}}}),
        json!({"dir":"out","line":{"type":"control_response","response":{
            "subtype":"success","request_id":"$last_id","response":{}}}}),
        json!({"dir":"in","expect":{"request":{"subtype":"authenticate"}}}),
    ];
    if finish {
        lines.push(
            json!({"dir":"out","line":{"type":"control_response","response":{
            "subtype":"success","request_id":"$last_id","response":{"success":true}}}}),
        );
    }
    let text: Vec<String> = lines.iter().map(ToString::to_string).collect();
    parse_fixture_ndjson(&text.join("\n")).unwrap()
}

#[tokio::test]
async fn single_flight_cancel_and_reprobe() {
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "rdhub-signin-{}",
        hub_adapters::common::make_id("t")
    ));
    let data = dir.join("data");
    let auth = dir.join("auth").join("auth.info");
    let adapter = Arc::new(WorkBuddyAdapter::with_spawner(
        FakeProcessSpawner::from_multiple_scripts(vec![script(false), script(true)]),
        dir.join("config"),
        auth.clone(),
    ));
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![adapter],
    )
    .await
    .unwrap();
    let id = HarnessId::Workbuddy;
    assert!(rt.harness_supports_sign_in(id));
    assert!(!rt.harness_supports_sign_in(HarnessId::Codex));
    assert!(
        rt.harness_sign_in(HarnessId::Codex, Box::new(|_| {}))
            .await
            .is_err()
    );
    assert!(!rt.cancel_harness_sign_in(id));

    let running = tokio::spawn({
        let rt = Arc::clone(&rt);
        async move { rt.harness_sign_in(id, Box::new(|_| {})).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !rt.harness_sign_in_running(id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(rt.harness_sign_in(id, Box::new(|_| {})).await.is_err());
    // The refused second call must not end the first one.
    assert!(rt.harness_sign_in_running(id));
    assert!(rt.cancel_harness_sign_in(id));
    running.await.unwrap().unwrap();
    assert!(!rt.harness_sign_in_running(id));
    assert_eq!(
        rt.get_harness_info(id).await.unwrap().state,
        HarnessState::Error
    );

    std::fs::create_dir_all(auth.parent().unwrap()).unwrap();
    std::fs::write(&auth, "opaque").unwrap();
    rt.harness_sign_in(id, Box::new(|_| {})).await.unwrap();
    assert_eq!(
        rt.get_harness_info(id).await.unwrap().state,
        HarnessState::Ready
    );
    let _ = std::fs::remove_dir_all(&dir);
}
