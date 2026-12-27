use crate::common::{ProcessIo, ProcessSpawner, ProcessTerminator, SpawnRequest};
use crate::line_reader::LineReader;
use crate::{AdapterError, AdapterResult};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncWriteExt, duplex};

/// A single directive in a sanitized `.ndjson` adapter replay fixture (04-adapters.md section 7).
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "dir", rename_all = "snake_case")]
pub enum FixtureStep {
    /// Wait for a client stdin JSON line whose fields match the subset object in `expect`.
    /// `"$absent"` stands for a field that must not be there.
    /// Automatically captures top-level `id` or `request_id` into `$last_id` for substitution.
    In {
        #[serde(default)]
        expect: Value,
    },
    /// Emit a JSON line to stdout (substituting `"$last_id"` with the last captured id).
    Out { line: Value },
    /// Emit text to stderr (useful for testing `HARNESS_NOT_LOGGED_IN` / crash handling).
    Stderr { text: String },
    /// Pause briefly before the next step.
    SleepMs { ms: u64 },
    /// Close streams immediately to simulate process exit or crash.
    Exit {
        #[serde(default)]
        code: i32,
    },
}

struct FakeTerminator {
    task: Option<tokio::task::JoinHandle<()>>,
}

#[async_trait]
impl ProcessTerminator for FakeTerminator {
    async fn terminate(&mut self) {
        if let Some(handle) = self.task.take() {
            handle.abort();
        }
    }
}

/// Scripted fake subprocess spawner for deterministic offline replay tests.
pub struct FakeProcessSpawner {
    scripts: Mutex<Vec<Vec<FixtureStep>>>,
    captured_spawns: Arc<Mutex<Vec<SpawnRequest>>>,
}

impl FakeProcessSpawner {
    pub fn from_steps(steps: Vec<FixtureStep>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(vec![steps]),
            captured_spawns: Arc::new(Mutex::new(Vec::new())),
        })
    }

    pub fn from_ndjson_str(content: &str) -> AdapterResult<Arc<Self>> {
        let steps = parse_fixture_ndjson(content)?;
        Ok(Self::from_steps(steps))
    }

    pub fn from_fixture_file(path: &Path) -> AdapterResult<Arc<Self>> {
        let text = std::fs::read_to_string(path)?;
        Self::from_ndjson_str(&text)
    }

    pub fn from_multiple_scripts(scripts: Vec<Vec<FixtureStep>>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts),
            captured_spawns: Arc::new(Mutex::new(Vec::new())),
        })
    }

    pub fn captured_spawns(&self) -> Vec<SpawnRequest> {
        self.captured_spawns.lock().unwrap().clone()
    }
}

pub fn parse_fixture_ndjson(content: &str) -> AdapterResult<Vec<FixtureStep>> {
    let mut steps = Vec::new();
    for (idx, raw) in content.lines().enumerate() {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with("//") {
            continue;
        }
        let step: FixtureStep = serde_json::from_str(trimmed).map_err(|e| {
            AdapterError::Protocol(format!("invalid fixture step at line {}: {e}", idx + 1))
        })?;
        steps.push(step);
    }
    Ok(steps)
}

#[async_trait]
impl ProcessSpawner for FakeProcessSpawner {
    async fn spawn(&self, req: SpawnRequest) -> AdapterResult<ProcessIo> {
        self.captured_spawns.lock().unwrap().push(req);
        let steps = {
            let mut guard = self.scripts.lock().unwrap();
            if guard.is_empty() {
                return Err(AdapterError::SpawnFailed(
                    "no remaining fake_proc fixture scripts".to_string(),
                ));
            }
            guard.remove(0)
        };

        let (stdin_client, stdin_server) = duplex(128 * 1024);
        let (stdout_server, stdout_client) = duplex(128 * 1024);
        let (stderr_server, stderr_client) = duplex(32 * 1024);

        let task = tokio::spawn(async move {
            run_fixture_script(steps, stdin_server, stdout_server, stderr_server).await;
        });

        Ok(ProcessIo {
            stdin: Box::pin(stdin_client),
            stdout: Box::pin(stdout_client),
            stderr: Some(Box::pin(stderr_client)),
            terminator: Box::new(FakeTerminator { task: Some(task) }),
        })
    }
}

async fn run_fixture_script(
    steps: Vec<FixtureStep>,
    stdin_server: tokio::io::DuplexStream,
    mut stdout_server: tokio::io::DuplexStream,
    mut stderr_server: tokio::io::DuplexStream,
) {
    let mut reader = LineReader::new(stdin_server);
    let mut last_id: Value = Value::from(1);

    for step in steps {
        match step {
            FixtureStep::In { expect } => {
                // Read lines until one matches `expect` (or EOF)
                loop {
                    let Ok(Some(line)) = reader.next_line().await else {
                        return;
                    };
                    let Ok(parsed) = serde_json::from_str::<Value>(line.trim()) else {
                        continue;
                    };
                    if json_matches_subset(&parsed, &expect) {
                        if let Some(id) = parsed
                            .get("id")
                            .filter(|v| !v.is_null())
                            .or_else(|| parsed.get("request_id").filter(|v| !v.is_null()))
                        {
                            last_id = id.clone();
                        }
                        break;
                    }
                }
            }
            FixtureStep::Out { line } => {
                let substituted = substitute_vars(&line, &last_id);
                if let Ok(mut encoded) = serde_json::to_string(&substituted) {
                    encoded.push('\n');
                    if stdout_server.write_all(encoded.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = stdout_server.flush().await;
                }
            }
            FixtureStep::Stderr { text } => {
                let mut msg = text;
                if !msg.ends_with('\n') {
                    msg.push('\n');
                }
                let _ = stderr_server.write_all(msg.as_bytes()).await;
                let _ = stderr_server.flush().await;
            }
            FixtureStep::SleepMs { ms } => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            FixtureStep::Exit { code: _ } => {
                let _ = stdout_server.shutdown().await;
                let _ = stderr_server.shutdown().await;
                return;
            }
        }
    }

    // Keep pipes open until client disconnects so trailing events aren't truncated early.
    while let Ok(Some(_)) = reader.next_line().await {}
}

fn json_matches_subset(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (_, Value::Null) => true,
        (Value::Object(a), Value::Object(e)) => e.iter().all(|(k, ev)| match a.get(k) {
            Some(av) => json_matches_subset(av, ev),
            None => ev == "$absent",
        }),
        (a, e) => a == e,
    }
}

fn substitute_vars(val: &Value, last_id: &Value) -> Value {
    match val {
        Value::String(s) if s == "$last_id" => last_id.clone(),
        Value::Array(arr) => {
            Value::Array(arr.iter().map(|v| substitute_vars(v, last_id)).collect())
        }
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                out.insert(k.clone(), substitute_vars(v, last_id));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}
