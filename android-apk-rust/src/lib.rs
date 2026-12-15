use eframe::egui;
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc,
};
use std::thread;
use std::time::Duration;
use tungstenite::Message;

#[derive(Deserialize, Debug, Clone)]
struct HealthResponse {
    status: String,
    version: String,
    arch: String,
    uptime_secs: u64,
    runtimes: Vec<String>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WsClientMsg {
    Run {
        runtime: String,
        code: String,
        timeout_ms: u64,
    },
    Cancel,
}

#[derive(Deserialize, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WsServerMsg {
    Started { runtime: String },
    Stdout { line: String },
    Stderr { line: String },
    Done { exit_code: i32, duration_ms: u128 },
    Error { message: String },
}

enum ChipEvent {
    Health(Result<HealthResponse, String>),
    StreamStarted(String),
    StreamStdout(String),
    StreamStderr(String),
    StreamDone { exit_code: i32, duration_ms: u128 },
    StreamError(String),
}

#[derive(Clone)]
struct JobRecord {
    runtime: String,
    snippet: String,
    stdout: Vec<String>,
    stderr: Vec<String>,
    exit_code: Option<i32>,
    duration_ms: u128,
}

pub struct CloudChipApp {
    endpoint: String,
    api_key: String,
    runtimes: Vec<String>,
    runtime: String,
    code: String,
    status: String,
    chip_info: String,
    is_running: bool,
    show_config: bool,
    history: Vec<JobRecord>,
    cancel_flag: Option<Arc<AtomicBool>>,
    tx: Sender<ChipEvent>,
    rx: Receiver<ChipEvent>,
}

impl CloudChipApp {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        cc.egui_ctx.set_visuals(egui::Visuals::dark());
        let (tx, rx) = mpsc::channel();
        Self {
            endpoint: "http://127.0.0.1:8080".to_string(),
            api_key: "dev-secret-key".to_string(),
            runtimes: vec!["python".to_string(), "sh".to_string()],
            runtime: "python".to_string(),
            code: "import platform, time\nprint('Connected to Cloud Chip:', platform.machine())\nfor i in range(1, 4):\n    print(f'Streaming step {i}/3...')\n    time.sleep(0.4)\nprint('Done!')".to_string(),
            status: "Idle — tap Ping or Run".to_string(),
            chip_info: "Not connected".to_string(),
            is_running: false,
            show_config: false,
            history: Vec::new(),
            cancel_flag: None,
            tx,
            rx,
        }
    }

    fn ws_url(&self) -> String {
        let base = self.endpoint.trim().trim_end_matches('/');
        let ws_base = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            format!("ws://{base}")
        };
        format!("{ws_base}/v1/ws?token={}", self.api_key.trim())
    }

    fn ping_chip(&mut self, ctx: &egui::Context) {
        self.status = "Discovering cloud chip...".to_string();
        let url = format!("{}/health", self.endpoint.trim().trim_end_matches('/'));
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        thread::spawn(move || {
            let agent = ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(5))
                .build();
            let res = match agent.get(&url).call() {
                Ok(resp) => resp
                    .into_json::<HealthResponse>()
                    .map_err(|e| format!("Invalid health JSON: {e}")),
                Err(e) => Err(format!("Connection failed: {e}")),
            };
            let _ = tx.send(ChipEvent::Health(res));
            ctx.request_repaint();
        });
    }

    fn cancel_running(&mut self) {
        if let Some(flag) = &self.cancel_flag {
            flag.store(true, Ordering::Relaxed);
            self.status = "Cancelling job...".to_string();
        }
    }

    fn execute_streaming(&mut self, ctx: &egui::Context) {
        if self.is_running || self.code.trim().is_empty() {
            return;
        }
        self.is_running = true;
        self.status = format!("Streaming on cloud chip ({})...", self.runtime);

        let snippet: String = self
            .code
            .lines()
            .next()
            .unwrap_or("")
            .chars()
            .take(44)
            .collect();

        self.history.insert(
            0,
            JobRecord {
                runtime: self.runtime.clone(),
                snippet,
                stdout: Vec::new(),
                stderr: Vec::new(),
                exit_code: None,
                duration_ms: 0,
            },
        );

        let ws_url = self.ws_url();
        let runtime = self.runtime.clone();
        let code = self.code.clone();
        let tx = self.tx.clone();
        let ctx = ctx.clone();
        let cancel_flag = Arc::new(AtomicBool::new(false));
        self.cancel_flag = Some(cancel_flag.clone());

        thread::spawn(move || {
            let mut socket = match tungstenite::connect(&ws_url) {
                Ok((ws, _)) => ws,
                Err(e) => {
                    let _ = tx.send(ChipEvent::StreamError(format!("WebSocket error: {e}")));
                    ctx.request_repaint();
                    return;
                }
            };

            let run_msg = WsClientMsg::Run {
                runtime,
                code,
                timeout_ms: 15_000,
            };
            if let Ok(payload) = serde_json::to_string(&run_msg) {
                if let Err(e) = socket.send(Message::Text(payload)) {
                    let _ = tx.send(ChipEvent::StreamError(format!("Send error: {e}")));
                    ctx.request_repaint();
                    return;
                }
            }

            let mut cancel_sent = false;
            loop {
                if !cancel_sent && cancel_flag.load(Ordering::Relaxed) {
                    if let Ok(payload) = serde_json::to_string(&WsClientMsg::Cancel) {
                        let _ = socket.send(Message::Text(payload));
                    }
                    cancel_sent = true;
                }

                match socket.read() {
                    Ok(Message::Text(text)) => {
                        if let Ok(msg) = serde_json::from_str::<WsServerMsg>(&text) {
                            match msg {
                                WsServerMsg::Started { runtime } => {
                                    let _ = tx.send(ChipEvent::StreamStarted(runtime));
                                }
                                WsServerMsg::Stdout { line } => {
                                    let _ = tx.send(ChipEvent::StreamStdout(line));
                                }
                                WsServerMsg::Stderr { line } => {
                                    let _ = tx.send(WsServerMsg::Stderr { line }.into());
                                }
                                WsServerMsg::Done {
                                    exit_code,
                                    duration_ms,
                                } => {
                                    let _ = tx.send(ChipEvent::StreamDone {
                                        exit_code,
                                        duration_ms,
                                    });
                                    ctx.request_repaint();
                                    break;
                                }
                                WsServerMsg::Error { message } => {
                                    let _ = tx.send(ChipEvent::StreamError(message));
                                    ctx.request_repaint();
                                    break;
                                }
                            }
                            ctx.request_repaint();
                        }
                    }
                    Ok(Message::Close(_)) => break,
                    Ok(_) => {}
                    Err(e) => {
                        let _ = tx.send(ChipEvent::StreamError(format!("Stream closed: {e}")));
                        ctx.request_repaint();
                        break;
                    }
                }
            }
            let _ = socket.close(None);
        });
    }

    fn poll_events(&mut self) {
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                ChipEvent::Health(Ok(info)) => {
                    self.chip_info = format!(
                        "v{} · {} · up {}s",
                        info.version, info.arch, info.uptime_secs
                    );
                    if !info.runtimes.is_empty() {
                        self.runtimes = info.runtimes;
                        if !self.runtimes.contains(&self.runtime) {
                            self.runtime = self.runtimes[0].clone();
                        }
                    }
                    self.status = format!("Chip Online ({})", info.status);
                }
                ChipEvent::Health(Err(err)) => {
                    self.chip_info = "Offline".to_string();
                    self.status = err;
                }
                ChipEvent::StreamStarted(rt) => {
                    self.status = format!("Live streaming ({rt})...");
                }
                ChipEvent::StreamStdout(line) => {
                    if let Some(job) = self.history.first_mut() {
                        job.stdout.push(line);
                    }
                }
                ChipEvent::StreamStderr(line) => {
                    if let Some(job) = self.history.first_mut() {
                        job.stderr.push(line);
                    }
                }
                ChipEvent::StreamDone {
                    exit_code,
                    duration_ms,
                } => {
                    self.is_running = false;
                    self.cancel_flag = None;
                    self.status = format!("Done (exit {exit_code}) in {duration_ms} ms");
                    if let Some(job) = self.history.first_mut() {
                        job.exit_code = Some(exit_code);
                        job.duration_ms = duration_ms;
                    }
                }
                ChipEvent::StreamError(err) => {
                    self.is_running = false;
                    self.cancel_flag = None;
                    self.status = err.clone();
                    if let Some(job) = self.history.first_mut() {
                        job.stderr.push(err);
                        job.exit_code = Some(-1);
                    }
                }
            }
        }
    }
}

impl From<WsServerMsg> for ChipEvent {
    fn from(msg: WsServerMsg) -> Self {
        match msg {
            WsServerMsg::Stderr { line } => ChipEvent::StreamStderr(line),
            WsServerMsg::Stdout { line } => ChipEvent::StreamStdout(line),
            WsServerMsg::Started { runtime } => ChipEvent::StreamStarted(runtime),
            WsServerMsg::Done {
                exit_code,
                duration_ms,
            } => ChipEvent::StreamDone {
                exit_code,
                duration_ms,
            },
            WsServerMsg::Error { message } => ChipEvent::StreamError(message),
        }
    }
}

impl eframe::App for CloudChipApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_events();

        egui::TopBottomPanel::top("top_bar").show(ctx, |ui| {
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                ui.heading("CloudChip OS");
                ui.label(egui::RichText::new(&self.chip_info).small().weak());
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("Config").clicked() {
                        self.show_config = !self.show_config;
                    }
                    if ui.button("Ping").clicked() {
                        self.ping_chip(ctx);
                    }
                });
            });
            ui.label(egui::RichText::new(&self.status).small().weak());
            ui.add_space(4.0);
        });

        egui::CentralPanel::default().show(ctx, |ui| {
            if self.show_config {
                egui::Frame::group(ui.style()).show(ui, |ui| {
                    ui.label(egui::RichText::new("Remote Chip Connection").strong());
                    ui.horizontal(|ui| {
                        ui.label("URL:");
                        ui.text_edit_singleline(&mut self.endpoint);
                    });
                    ui.horizontal(|ui| {
                        ui.label("Key:");
                        ui.add(egui::TextEdit::singleline(&mut self.api_key).password(true));
                    });
                });
                ui.add_space(8.0);
            }

            // Dynamic runtime tabs + Stream/Cancel buttons
            ui.horizontal(|ui| {
                for rt in self.runtimes.clone() {
                    let label = if rt == "python" { "Python 3" } else if rt == "sh" { "Shell" } else { &rt };
                    ui.selectable_value(&mut self.runtime, rt.clone(), label);
                }
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if self.is_running {
                        if ui.button("Cancel").clicked() {
                            self.cancel_running();
                        }
                    } else if ui.button("Run Stream").clicked() {
                        self.execute_streaming(ctx);
                    }
                });
            });

            // Quick presets
            ui.horizontal(|ui| {
                ui.label(egui::RichText::new("Presets:").small().weak());
                if ui.small_button("Sys Info").clicked() {
                    self.runtime = "sh".into();
                    self.code = "uname -a && nproc && free -h".into();
                }
                if ui.small_button("Py Stream").clicked() {
                    self.runtime = "python".into();
                    self.code = "import time\nfor i in range(1, 6):\n    print(f'Tick {i}/5 from cloud chip')\n    time.sleep(0.3)".into();
                }
                if ui.small_button("Clear Log").clicked() {
                    self.history.clear();
                }
            });

            ui.add_space(6.0);

            // Local code editor (GameActivity IME-enabled)
            egui::ScrollArea::vertical()
                .id_salt("code_scroll")
                .max_height(190.0)
                .show(ui, |ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut self.code)
                            .code_editor()
                            .desired_width(f32::INFINITY)
                            .desired_rows(7),
                    );
                });

            ui.add_space(8.0);
            ui.separator();
            ui.add_space(4.0);
            ui.label(egui::RichText::new("Live Cloud Chip Console").strong());

            egui::ScrollArea::vertical()
                .id_salt("output_scroll")
                .show(ui, |ui| {
                    if self.history.is_empty() {
                        ui.label(
                            egui::RichText::new("Tap 'Run Stream' to execute on your internet chip.")
                                .weak(),
                        );
                    }
                    for job in &self.history {
                        egui::Frame::group(ui.style()).show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(format!("[{}]", job.runtime))
                                        .monospace()
                                        .strong(),
                                );
                                ui.label(egui::RichText::new(&job.snippet).weak());
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        let meta = match job.exit_code {
                                            Some(code) => {
                                                format!("exit {code} · {} ms", job.duration_ms)
                                            }
                                            None => "streaming...".to_string(),
                                        };
                                        ui.label(egui::RichText::new(meta).small().weak());
                                    },
                                );
                            });
                            if !job.stdout.is_empty() {
                                ui.label(
                                    egui::RichText::new(job.stdout.join("\n"))
                                        .monospace()
                                        .color(egui::Color32::from_rgb(110, 231, 183)),
                                );
                            }
                            if !job.stderr.is_empty() {
                                ui.label(
                                    egui::RichText::new(job.stderr.join("\n"))
                                        .monospace()
                                        .color(egui::Color32::from_rgb(251, 113, 133)),
                                );
                            }
                        });
                        ui.add_space(6.0);
                    }
                });
        });
    }
}

#[cfg(target_os = "android")]
#[no_mangle]
fn android_main(app: android_activity::AndroidApp) {
    let options = eframe::NativeOptions {
        android_app: Some(app),
        ..Default::default()
    };
    let _ = eframe::run_native(
        "CloudChip OS",
        options,
        Box::new(|cc| Ok(Box::new(CloudChipApp::new(cc)))),
    );
}
