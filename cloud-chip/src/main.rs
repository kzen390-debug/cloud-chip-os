use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{
    env,
    net::SocketAddr,
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::mpsc,
    time::timeout,
};
use tower_http::cors::CorsLayer;

const MAX_OUTPUT_BYTES: usize = 64 * 1024;

#[derive(Clone)]
struct AppState {
    api_key: String,
    started_at: Instant,
    workspace_dir: String,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    arch: &'static str,
    uptime_secs: u64,
    runtimes: Vec<&'static str>,
}

#[derive(Deserialize)]
struct ExecuteRequest {
    runtime: String,
    code: String,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    10_000
}

#[derive(Serialize)]
struct ExecuteResponse {
    stdout: String,
    stderr: String,
    exit_code: i32,
    duration_ms: u128,
}

#[derive(Deserialize)]
struct WsAuthQuery {
    token: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WsClientMsg {
    Run {
        runtime: String,
        code: String,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    Cancel,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WsServerMsg {
    Started { runtime: String },
    Stdout { line: String },
    Stderr { line: String },
    Done { exit_code: i32, duration_ms: u128 },
    Error { message: String },
}

#[tokio::main]
async fn main() {
    let api_key = env::var("CHIP_API_KEY").unwrap_or_else(|_| "dev-secret-key".to_string());
    let workspace_dir = env::var("WORKSPACE_DIR").unwrap_or_else(|_| "/workspace".to_string());
    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    let _ = std::fs::create_dir_all(&workspace_dir);

    let state = Arc::new(AppState {
        api_key,
        started_at: Instant::now(),
        workspace_dir,
    });

    let app = Router::new()
        .route("/health", get(health))
        .route("/v1/execute", post(execute_http))
        .route("/v1/ws", get(ws_handler))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("CloudChip v0.2 compute engine listening on http://{addr}");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind TCP listener");
    axum::serve(listener, app).await.expect("server error");
}

fn build_sandboxed_command(runtime: &str, code: &str, workspace_dir: &str) -> Result<Command, String> {
    let mut cmd = match runtime {
        "python" => {
            let mut c = Command::new("python3");
            c.arg("-u").arg("-c").arg(code);
            c
        }
        "sh" => {
            let mut c = Command::new("sh");
            c.arg("-c").arg(code);
            c
        }
        other => return Err(format!("Unsupported runtime: {other}. Use 'python' or 'sh'.")),
    };

    // Strip all host secrets (including CHIP_API_KEY) from child environment
    cmd.env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("HOME", workspace_dir)
        .env("PYTHONUNBUFFERED", "1")
        .current_dir(workspace_dir)
        .kill_on_drop(true);

    Ok(cmd)
}

fn check_bearer(headers: &HeaderMap, expected_key: &str) -> bool {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    auth == format!("Bearer {expected_key}")
}

fn truncate_bytes(bytes: &[u8]) -> String {
    if bytes.len() <= MAX_OUTPUT_BYTES {
        String::from_utf8_lossy(bytes).into_owned()
    } else {
        let mut s = String::from_utf8_lossy(&bytes[..MAX_OUTPUT_BYTES]).into_owned();
        s.push_str("\n...[output truncated at 64 KB]");
        s
    }
}

async fn health(State(state): State<Arc<AppState>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "online",
        version: "0.2.0",
        arch: std::env::consts::ARCH,
        uptime_secs: state.started_at.elapsed().as_secs(),
        runtimes: vec!["python", "sh"],
    })
}

async fn execute_http(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, (StatusCode, String)> {
    if !check_bearer(&headers, &state.api_key) {
        return Err((StatusCode::UNAUTHORIZED, "Invalid or missing API key".into()));
    }

    let clamped_ms = req.timeout_ms.clamp(500, 30_000);
    let started = Instant::now();

    let mut cmd = build_sandboxed_command(&req.runtime, &req.code, &state.workspace_dir)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;

    let output = match timeout(Duration::from_millis(clamped_ms), cmd.output()).await {
        Ok(Ok(out)) => out,
        Ok(Err(err)) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to spawn runtime: {err}"),
            ));
        }
        Err(_) => {
            return Ok(Json(ExecuteResponse {
                stdout: String::new(),
                stderr: format!("Execution timed out after {clamped_ms} ms"),
                exit_code: 124,
                duration_ms: started.elapsed().as_millis(),
            }));
        }
    };

    Ok(Json(ExecuteResponse {
        stdout: truncate_bytes(&output.stdout),
        stderr: truncate_bytes(&output.stderr),
        exit_code: output.status.code().unwrap_or(-1),
        duration_ms: started.elapsed().as_millis(),
    }))
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<WsAuthQuery>,
) -> impl IntoResponse {
    let authorized = check_bearer(&headers, &state.api_key)
        || query.token.as_deref() == Some(state.api_key.as_str());
    if !authorized {
        return (StatusCode::UNAUTHORIZED, "Invalid or missing API key").into_response();
    }
    ws.on_upgrade(move |socket| handle_ws(socket, state))
}

async fn handle_ws(socket: WebSocket, state: Arc<AppState>) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<WsServerMsg>(128);

    // Forward outgoing messages to WebSocket sink
    let send_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if let Ok(text) = serde_json::to_string(&msg) {
                if ws_tx.send(Message::Text(text)).await.is_err() {
                    break;
                }
            }
        }
    });

    let mut active_cancel: Option<tokio::sync::oneshot::Sender<()>> = None;

    while let Some(Ok(frame)) = ws_rx.next().await {
        if let Message::Text(text) = frame {
            match serde_json::from_str::<WsClientMsg>(&text) {
                Ok(WsClientMsg::Cancel) => {
                    if let Some(cancel) = active_cancel.take() {
                        let _ = cancel.send(());
                    }
                }
                Ok(WsClientMsg::Run {
                    runtime,
                    code,
                    timeout_ms,
                }) => {
                    if let Some(cancel) = active_cancel.take() {
                        let _ = cancel.send(());
                    }

                    let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();
                    active_cancel = Some(cancel_tx);

                    let out = out_tx.clone();
                    let workspace_dir = state.workspace_dir.clone();
                    let clamped_ms = timeout_ms.clamp(500, 60_000);

                    tokio::spawn(async move {
                        let started = Instant::now();
                        let mut cmd = match build_sandboxed_command(&runtime, &code, &workspace_dir) {
                            Ok(c) => c,
                            Err(e) => {
                                let _ = out.send(WsServerMsg::Error { message: e }).await;
                                return;
                            }
                        };

                        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
                        let mut child = match cmd.spawn() {
                            Ok(c) => c,
                            Err(e) => {
                                let _ = out
                                    .send(WsServerMsg::Error {
                                        message: format!("Spawn failed: {e}"),
                                    })
                                    .await;
                                return;
                            }
                        };

                        let _ = out.send(WsServerMsg::Started { runtime }).await;

                        let stdout = child.stdout.take();
                        let stderr = child.stderr.take();

                        let out_stdout = out.clone();
                        let stdout_task = tokio::spawn(async move {
                            if let Some(s) = stdout {
                                let mut lines = BufReader::new(s).lines();
                                let mut total = 0usize;
                                while let Ok(Some(line)) = lines.next_line().await {
                                    total += line.len();
                                    if total > MAX_OUTPUT_BYTES {
                                        let _ = out_stdout
                                            .send(WsServerMsg::Stderr {
                                                line: "...[stdout truncated at 64 KB]".into(),
                                            })
                                            .await;
                                        break;
                                    }
                                    if out_stdout.send(WsServerMsg::Stdout { line }).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        });

                        let out_stderr = out.clone();
                        let stderr_task = tokio::spawn(async move {
                            if let Some(s) = stderr {
                                let mut lines = BufReader::new(s).lines();
                                let mut total = 0usize;
                                while let Ok(Some(line)) = lines.next_line().await {
                                    total += line.len();
                                    if total > MAX_OUTPUT_BYTES {
                                        break;
                                    }
                                    if out_stderr.send(WsServerMsg::Stderr { line }).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        });

                        let exit_code = tokio::select! {
                            status = child.wait() => {
                                status.ok().and_then(|s| s.code()).unwrap_or(-1)
                            }
                            _ = &mut cancel_rx => {
                                let _ = child.kill().await;
                                let _ = out.send(WsServerMsg::Stderr { line: "Job cancelled by client.".into() }).await;
                                130
                            }
                            _ = tokio::time::sleep(Duration::from_millis(clamped_ms)) => {
                                let _ = child.kill().await;
                                let _ = out.send(WsServerMsg::Stderr { line: format!("Execution timed out after {clamped_ms} ms") }).await;
                                124
                            }
                        };

                        let _ = stdout_task.await;
                        let _ = stderr_task.await;

                        let _ = out
                            .send(WsServerMsg::Done {
                                exit_code,
                                duration_ms: started.elapsed().as_millis(),
                            })
                            .await;
                    });
                }
                Err(e) => {
                    let _ = out_tx
                        .send(WsServerMsg::Error {
                            message: format!("Malformed message: {e}"),
                        })
                        .await;
                }
            }
        }
    }

    if let Some(cancel) = active_cancel.take() {
        let _ = cancel.send(());
    }
    drop(out_tx);
    let _ = send_task.await;
}
