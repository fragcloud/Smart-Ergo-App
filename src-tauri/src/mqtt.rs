use crate::config::{AppConfig, Thresholds};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS, SubscribeFilter};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tauri::menu::MenuItem;
use tauri::tray::TrayIcon;
use tauri::{AppHandle, Emitter, Manager, Wry};
use tauri_plugin_notification::NotificationExt;
use tokio::sync::{watch, RwLock};

const NODE_TIMEOUT_MS: u64 = 5_000;
const ALARM_KEEPALIVE_MS: u64 = 3_000;
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(2);
const ALARM_WINDOW: &str = "alarm";

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BrokerState {
    Connecting,
    Connected,
    Reconnecting,
    Error,
}

#[derive(Debug, Clone, Serialize)]
pub struct MqttStatusSnapshot {
    pub state: BrokerState,
    pub host: String,
    pub port: u16,
    pub base_topic: String,
    pub client_id: String,
    pub alarm_enabled: bool,
    pub error: Option<String>,
    pub vital_online: bool,
    pub ergo_online: bool,
    pub vital_count: u64,
    pub ergo_count: u64,
    pub ack_count: u64,
    pub last_vital_ms: Option<u64>,
    pub last_ergo_ms: Option<u64>,
    pub last_vital_raw: Option<String>,
    pub last_ergo_raw: Option<String>,
    pub last_ack_raw: Option<String>,
}

impl MqttStatusSnapshot {
    fn from_config(cfg: &AppConfig) -> Self {
        Self {
            state: BrokerState::Connecting,
            host: cfg.broker_host.clone(),
            port: cfg.broker_port,
            base_topic: cfg.base_topic.clone(),
            client_id: cfg.client_id.clone(),
            alarm_enabled: cfg.alarm_enabled,
            error: None,
            vital_online: false,
            ergo_online: false,
            vital_count: 0,
            ergo_count: 0,
            ack_count: 0,
            last_vital_ms: None,
            last_ergo_ms: None,
            last_vital_raw: None,
            last_ergo_raw: None,
            last_ack_raw: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MqttMessageEvent {
    pub topic: String,
    pub kind: String,
    pub payload: String,
    pub ts_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AlarmPayload {
    pub active: bool,
    pub is_test: bool,
    pub alarm_enabled: bool,
    pub vital_online: bool,
    pub ergo_online: bool,
    pub broker_connected: bool,
    pub device: String,
    pub bpm: Option<f64>,
    pub spo2: Option<f64>,
    pub jarak: Option<f64>,
    pub accel_x: Option<f64>,
    pub bpm_bad: bool,
    pub spo2_bad: bool,
    pub jarak_bad: bool,
    pub accel_bad: bool,
    pub reason: String,
    pub triggered_ms: u64,
}

impl Default for AlarmPayload {
    fn default() -> Self {
        Self {
            active: false,
            is_test: false,
            alarm_enabled: true,
            vital_online: false,
            ergo_online: false,
            broker_connected: false,
            device: "Smart Ergo".to_string(),
            bpm: None,
            spo2: None,
            jarak: None,
            accel_x: None,
            bpm_bad: false,
            spo2_bad: false,
            jarak_bad: false,
            accel_bad: false,
            reason: "Parameter melewati ambang batas.".to_string(),
            triggered_ms: 0,
        }
    }
}

struct AlarmTracker {
    popup_open: bool,
    is_test: bool,
    alarm_active: bool,
    suppressed: bool,
    toast_sent_episode: bool,
    last_ack_ms: u64,
    last_alarm_cmd_ms: u64,
    last_bpm: Option<f64>,
    last_spo2: Option<f64>,
    last_jarak: Option<f64>,
    last_accel_x: Option<f64>,
    last_vital_device: String,
    last_ergo_device: String,
    current: AlarmPayload,
}

impl Default for AlarmTracker {
    fn default() -> Self {
        Self {
            popup_open: false,
            is_test: false,
            alarm_active: false,
            suppressed: false,
            toast_sent_episode: false,
            last_ack_ms: 0,
            last_alarm_cmd_ms: 0,
            last_bpm: None,
            last_spo2: None,
            last_jarak: None,
            last_accel_x: None,
            last_vital_device: "Node Vital".to_string(),
            last_ergo_device: "Node Ergo".to_string(),
            current: AlarmPayload::default(),
        }
    }
}

#[derive(Clone)]
pub struct TrayUi {
    pub tray: TrayIcon,
    pub status_item: MenuItem<Wry>,
}

impl TrayUi {
    pub fn sync(&self, snap: &MqttStatusSnapshot) {
        let alarm_tag = if snap.alarm_enabled { "" } else { " [Alarm OFF]" };
        let (menu_text, tooltip) = match snap.state {
            BrokerState::Connecting => (
                format!("Status: menghubungkan ke broker...{alarm_tag}"),
                format!("Smart Ergo — Menghubungkan ke {}:{}{alarm_tag}", snap.host, snap.port),
            ),
            BrokerState::Reconnecting => (
                format!("Status: menyambung ulang...{alarm_tag}"),
                format!("Smart Ergo — Menyambung ulang ke {}:{}{alarm_tag}", snap.host, snap.port),
            ),
            BrokerState::Error => (
                format!("Status: broker terputus{alarm_tag}"),
                format!(
                    "Smart Ergo — Terputus ({}){alarm_tag}",
                    snap.error.as_deref().unwrap_or("galat koneksi")
                ),
            ),
            BrokerState::Connected => match (snap.vital_online, snap.ergo_online) {
                (true, true) => (
                    format!("Status: terhubung · Vital & Ergo aktif{alarm_tag}"),
                    format!("Smart Ergo — Terhubung ({}:{}) · Vital & Ergo aktif{alarm_tag}", snap.host, snap.port),
                ),
                (true, false) => (
                    format!("Status: terhubung · Vital aktif{alarm_tag}"),
                    format!("Smart Ergo — Terhubung ({}:{}) · Hanya Vital aktif{alarm_tag}", snap.host, snap.port),
                ),
                (false, true) => (
                    format!("Status: terhubung · Ergo aktif{alarm_tag}"),
                    format!("Smart Ergo — Terhubung ({}:{}) · Hanya Ergo aktif{alarm_tag}", snap.host, snap.port),
                ),
                (false, false) => (
                    format!("Status: broker terhubung (menunggu node){alarm_tag}"),
                    format!("Smart Ergo — Broker terhubung ({}:{}), menunggu node{alarm_tag}", snap.host, snap.port),
                ),
            },
        };
        let _ = self.status_item.set_text(menu_text);
        let _ = self.tray.set_tooltip(Some(tooltip.as_str()));
    }
}

#[derive(Clone)]
pub struct MqttManager {
    config: Arc<RwLock<AppConfig>>,
    snapshot: Arc<RwLock<MqttStatusSnapshot>>,
    client: Arc<RwLock<Option<AsyncClient>>>,
    alarm: Arc<RwLock<AlarmTracker>>,
    reload_tx: watch::Sender<u64>,
}

impl MqttManager {
    pub fn new(initial: AppConfig) -> Self {
        let snap = MqttStatusSnapshot::from_config(&initial);
        let (reload_tx, _) = watch::channel(0u64);
        Self {
            config: Arc::new(RwLock::new(initial)),
            snapshot: Arc::new(RwLock::new(snap)),
            client: Arc::new(RwLock::new(None)),
            alarm: Arc::new(RwLock::new(AlarmTracker::default())),
            reload_tx,
        }
    }

    pub async fn get_config(&self) -> AppConfig {
        self.config.read().await.clone()
    }

    pub async fn get_status(&self) -> MqttStatusSnapshot {
        self.snapshot.read().await.clone()
    }

    pub async fn get_alarm_state(&self) -> AlarmPayload {
        self.alarm.read().await.current.clone()
    }

    pub async fn apply_config(&self, app: &AppHandle, tray_ui: &TrayUi, cfg: AppConfig, reconnect: bool) {
        {
            let mut w = self.config.write().await;
            *w = cfg.clone();
        }
        if reconnect {
            {
                let mut s = self.snapshot.write().await;
                *s = MqttStatusSnapshot::from_config(&cfg);
                emit_status(app, tray_ui, &s);
            }
            self.trigger_reconnect();
        } else {
            let mut s = self.snapshot.write().await;
            s.alarm_enabled = cfg.alarm_enabled;
            emit_status(app, tray_ui, &s);
        }
        self.evaluate_and_sync(app, now_ms()).await;
    }

    pub async fn apply_thresholds(&self, app: &AppHandle, thresholds: Thresholds) {
        {
            let mut w = self.config.write().await;
            w.thresholds = thresholds;
        }
        self.evaluate_and_sync(app, now_ms()).await;
    }

    pub fn trigger_reconnect(&self) {
        let next = self.reload_tx.borrow().wrapping_add(1);
        let _ = self.reload_tx.send(next);
    }

    pub async fn publish_cmd(&self, cmd: &str, val: serde_json::Value) -> Result<(), String> {
        validate_cmd(cmd, &val)?;

        let (client, base_topic, connected) = {
            let c = self.client.read().await.clone();
            let s = self.snapshot.read().await;
            (c, s.base_topic.clone(), s.state == BrokerState::Connected)
        };

        let client = match (client, connected) {
            (Some(c), true) => c,
            _ => return Err("Broker MQTT belum terhubung.".into()),
        };

        let payload = serde_json::json!({ "cmd": cmd, "val": val }).to_string();
        let topic = format!("{base_topic}/cmd");
        client
            .publish(topic, QoS::AtMostOnce, false, payload.into_bytes())
            .await
            .map_err(|e| format!("gagal mengirim perintah MQTT: {e}"))
    }

    pub async fn ack_alarm(&self, app: &AppHandle) -> Result<bool, String> {
        let (was_test, payload_after) = {
            let mut al = self.alarm.write().await;
            let was_test = al.is_test;
            al.popup_open = false;
            al.is_test = false;
            al.alarm_active = false;
            al.current.active = false;
            al.current.is_test = false;
            if !was_test {
                al.suppressed = true;
                al.last_ack_ms = now_ms();
                al.toast_sent_episode = false;
            }
            (was_test, al.current.clone())
        };

        hide_alarm_window(app, &payload_after);

        if was_test {
            return Ok(false);
        }

        let (ergo_online, broker_connected) = {
            let s = self.snapshot.read().await;
            (s.ergo_online, s.state == BrokerState::Connected)
        };

        if ergo_online && broker_connected {
            let _ = app.emit(
                "mqtt-cmd-sent",
                serde_json::json!({ "cmd": "ack_alarm", "val": 1 }),
            );
            let _ = self.publish_cmd("ack_alarm", serde_json::json!(1)).await;
            return Ok(true);
        }

        Ok(false)
    }

    pub async fn trigger_test_alarm(&self, app: &AppHandle) {
        let cfg = self.config.read().await.clone();
        let (vital_online, ergo_online, broker_connected) = {
            let s = self.snapshot.read().await;
            (s.vital_online, s.ergo_online, s.state == BrokerState::Connected)
        };

        let payload = {
            let mut al = self.alarm.write().await;
            al.popup_open = true;
            al.is_test = true;
            al.current = AlarmPayload {
                active: true,
                is_test: true,
                alarm_enabled: cfg.alarm_enabled,
                vital_online,
                ergo_online,
                broker_connected,
                device: "Uji Tray".to_string(),
                bpm: Some(112.0),
                spo2: Some(93.0),
                jarak: Some(18.5),
                accel_x: Some(2.45),
                bpm_bad: true,
                spo2_bad: true,
                jarak_bad: true,
                accel_bad: true,
                reason: "Simulasi uji pop-up alarm dari menu tray.".to_string(),
                triggered_ms: now_ms(),
            };
            al.current.clone()
        };

        show_alarm_window(app, &payload);
        send_toast(
            app,
            "Uji Alarm Smart Ergo",
            "Pop-up alarm dan notifikasi Windows aktif.",
        );
    }

    pub async fn shutdown_alarm(&self) {
        let _ = self.publish_cmd("alarm", serde_json::json!(0)).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    async fn ingest_vital_for_alarm(&self, app: &AppHandle, raw: &str, ts: u64) {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
            return;
        };
        let Some(bpm) = v.get("bpm").and_then(|x| x.as_f64()) else {
            return;
        };
        let Some(spo2) = v.get("spo2").and_then(|x| x.as_f64()) else {
            return;
        };
        if !bpm.is_finite() || !spo2.is_finite() || !(0.0..=300.0).contains(&bpm) || !(0.0..=100.0).contains(&spo2) {
            return;
        }
        let device = v
            .get("device")
            .and_then(|x| x.as_str())
            .unwrap_or("Node Vital")
            .to_string();

        {
            let mut al = self.alarm.write().await;
            al.last_bpm = Some(bpm);
            al.last_spo2 = Some(spo2);
            al.last_vital_device = device;
        }
        self.evaluate_and_sync(app, ts).await;
    }

    async fn ingest_ergo_for_alarm(&self, app: &AppHandle, raw: &str, ts: u64) {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
            return;
        };
        let Some(accel_x) = v.get("accel_x").and_then(|x| x.as_f64()) else {
            return;
        };
        if !accel_x.is_finite() || accel_x.abs() > 80.0 {
            return;
        }
        let jarak = match v.get("jarak") {
            Some(j) if j.is_null() => None,
            Some(j) => match j.as_f64() {
                Some(val) if val.is_finite() && val <= 500.0 => Some(val),
                _ => return,
            },
            None => return,
        };
        let device = v
            .get("device")
            .and_then(|x| x.as_str())
            .unwrap_or("Node Ergo")
            .to_string();
        let mcu_alarm = v.get("alarm").and_then(|x| x.as_bool()).unwrap_or(false);

        let resend_ack = {
            let mut al = self.alarm.write().await;
            al.last_accel_x = Some(accel_x);
            al.last_jarak = jarak;
            al.last_ergo_device = device;
            if al.suppressed && mcu_alarm && ts.saturating_sub(al.last_ack_ms) >= ALARM_KEEPALIVE_MS {
                al.last_ack_ms = ts;
                true
            } else {
                false
            }
        };

        if resend_ack {
            let _ = self.publish_cmd("ack_alarm", serde_json::json!(1)).await;
        }

        self.evaluate_and_sync(app, ts).await;
    }

    async fn handle_node_offline(&self, app: &AppHandle, vital_online: bool, ergo_online: bool) {
        {
            let mut al = self.alarm.write().await;
            if !vital_online {
                al.last_bpm = None;
                al.last_spo2 = None;
            }
            if !ergo_online {
                al.last_jarak = None;
                al.last_accel_x = None;
            }
        }
        self.evaluate_and_sync(app, now_ms()).await;
    }

    async fn evaluate_and_sync(&self, app: &AppHandle, ts: u64) {
        let cfg = self.config.read().await.clone();
        let snap = self.snapshot.read().await.clone();
        let broker_connected = snap.state == BrokerState::Connected;

        enum Action {
            None,
            Show { payload: AlarmPayload, toast: Option<String>, send_cmd: bool, emit_cmd: bool },
            Hide { payload: AlarmPayload, send_off: bool },
            KeepaliveCmd,
        }

        let action = {
            let mut al = self.alarm.write().await;

            if al.is_test && al.popup_open {
                al.current.alarm_enabled = cfg.alarm_enabled;
                al.current.vital_online = snap.vital_online;
                al.current.ergo_online = snap.ergo_online;
                al.current.broker_connected = broker_connected;
                emit_alarm_state(app, &al.current);
                return;
            }

            let th = &cfg.thresholds;
            let bpm_bad = al
                .last_bpm
                .is_some_and(|b| b > 0.0 && (b < th.bpm_min || b > th.bpm_max));
            let spo2_bad = al.last_spo2.is_some_and(|s| s > 0.0 && s < th.spo2);
            let jarak_bad = al.last_jarak.is_some_and(|j| j >= 0.0 && j < th.jarak);
            let accel_bad = al.last_accel_x.is_some_and(|ax| ax.abs() >= th.accel);
            let violated = bpm_bad || spo2_bad || jarak_bad || accel_bad;

            let mut parts = Vec::new();
            if bpm_bad {
                if let Some(b) = al.last_bpm {
                    parts.push(format!("BPM {b:.0}"));
                }
            }
            if spo2_bad {
                if let Some(s) = al.last_spo2 {
                    parts.push(format!("SpO₂ {s:.0}%"));
                }
            }
            if jarak_bad {
                if let Some(j) = al.last_jarak {
                    parts.push(format!("jarak {j:.1} cm"));
                }
            }
            if accel_bad {
                if let Some(ax) = al.last_accel_x {
                    parts.push(format!("kemiringan {:.2} m/s²", ax.abs()));
                }
            }

            let reason = if parts.is_empty() {
                "Semua parameter dalam rentang normal.".to_string()
            } else {
                format!("Terdeteksi {}.", parts.join(" · "))
            };

            let vital_bad = bpm_bad || spo2_bad;
            let ergo_bad = jarak_bad || accel_bad;
            let device = match (vital_bad, ergo_bad) {
                (true, true) => format!("{} & {}", al.last_vital_device, al.last_ergo_device),
                (true, false) => al.last_vital_device.clone(),
                (false, true) => al.last_ergo_device.clone(),
                (false, false) => "Smart Ergo".to_string(),
            };

            al.current.alarm_enabled = cfg.alarm_enabled;
            al.current.vital_online = snap.vital_online;
            al.current.ergo_online = snap.ergo_online;
            al.current.broker_connected = broker_connected;
            al.current.device = device;
            al.current.bpm = al.last_bpm;
            al.current.spo2 = al.last_spo2;
            al.current.jarak = al.last_jarak;
            al.current.accel_x = al.last_accel_x;
            al.current.bpm_bad = bpm_bad;
            al.current.spo2_bad = spo2_bad;
            al.current.jarak_bad = jarak_bad;
            al.current.accel_bad = accel_bad;
            al.current.reason = reason.clone();

            if !cfg.alarm_enabled {
                let was_active = al.alarm_active || al.popup_open;
                al.alarm_active = false;
                al.popup_open = false;
                al.suppressed = false;
                al.toast_sent_episode = false;
                al.current.active = false;
                if was_active {
                    Action::Hide {
                        payload: al.current.clone(),
                        send_off: true,
                    }
                } else {
                    Action::None
                }
            } else if !violated {
                let was_active = al.alarm_active || al.popup_open;
                al.suppressed = false;
                al.toast_sent_episode = false;
                al.alarm_active = false;
                al.popup_open = false;
                al.current.active = false;
                if was_active {
                    Action::Hide {
                        payload: al.current.clone(),
                        send_off: true,
                    }
                } else {
                    Action::None
                }
            } else if !al.suppressed {
                let newly_triggered = !al.alarm_active;
                al.alarm_active = true;
                al.popup_open = true;
                al.current.active = true;
                if newly_triggered {
                    al.current.triggered_ms = ts;
                }
                let toast = if !al.toast_sent_episode {
                    al.toast_sent_episode = true;
                    Some(reason)
                } else {
                    None
                };
                let send_cmd = newly_triggered || ts.saturating_sub(al.last_alarm_cmd_ms) >= ALARM_KEEPALIVE_MS;
                if send_cmd {
                    al.last_alarm_cmd_ms = ts;
                }
                if newly_triggered {
                    Action::Show {
                        payload: al.current.clone(),
                        toast,
                        send_cmd,
                        emit_cmd: true,
                    }
                } else {
                    emit_alarm_state(app, &al.current);
                    if send_cmd {
                        Action::KeepaliveCmd
                    } else {
                        Action::None
                    }
                }
            } else {
                al.alarm_active = false;
                al.popup_open = false;
                al.current.active = false;
                Action::None
            }
        };

        match action {
            Action::None => {}
            Action::Show { payload, toast, send_cmd, emit_cmd } => {
                show_alarm_window(app, &payload);
                if let Some(msg) = toast {
                    send_toast(app, "Alarm Smart Ergo", &msg);
                }
                if send_cmd && broker_connected && snap.ergo_online {
                    if emit_cmd {
                        let _ = app.emit(
                            "mqtt-cmd-sent",
                            serde_json::json!({ "cmd": "alarm", "val": 1 }),
                        );
                    }
                    let _ = self.publish_cmd("alarm", serde_json::json!(1)).await;
                }
            }
            Action::Hide { payload, send_off } => {
                hide_alarm_window(app, &payload);
                if send_off && broker_connected && snap.ergo_online {
                    let _ = self.publish_cmd("alarm", serde_json::json!(0)).await;
                }
            }
            Action::KeepaliveCmd => {
                if broker_connected && snap.ergo_online {
                    let _ = self.publish_cmd("alarm", serde_json::json!(1)).await;
                }
            }
        }
    }
}

fn validate_cmd(cmd: &str, val: &serde_json::Value) -> Result<(), String> {
    let n = val
        .as_i64()
        .ok_or_else(|| format!("nilai untuk '{cmd}' harus bilangan bulat"))?;
    match cmd {
        "led" | "buzzer" | "alarm" => {
            if n == 0 || n == 1 {
                Ok(())
            } else {
                Err(format!("nilai '{cmd}' harus 0 atau 1"))
            }
        }
        "thr_bpm" => {
            if (40..=200).contains(&n) {
                Ok(())
            } else {
                Err("ambang BPM harus antara 40 sampai 200".into())
            }
        }
        "interval" => {
            if (100..=2000).contains(&n) {
                Ok(())
            } else {
                Err("periode pengiriman harus antara 100 sampai 2000 ms".into())
            }
        }
        "ack_alarm" => {
            if n == 1 {
                Ok(())
            } else {
                Err("nilai 'ack_alarm' harus 1".into())
            }
        }
        _ => Err(format!("perintah '{cmd}' tidak dikenal")),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn emit_status(app: &AppHandle, tray_ui: &TrayUi, snap: &MqttStatusSnapshot) {
    tray_ui.sync(snap);
    let _ = app.emit("mqtt-status", snap);
}

fn emit_alarm_state(app: &AppHandle, payload: &AlarmPayload) {
    if let Some(w) = app.get_webview_window(ALARM_WINDOW) {
        let _ = w.emit("alarm-state", payload);
    }
}

fn show_alarm_window(app: &AppHandle, payload: &AlarmPayload) {
    if let Some(w) = app.get_webview_window(ALARM_WINDOW) {
        let _ = w.set_always_on_top(true);
        let _ = w.center();
        let _ = w.show();
        let _ = w.unminimize();
        let _ = w.set_focus();
        let _ = w.emit("alarm-state", payload);
    }
}

fn hide_alarm_window(app: &AppHandle, payload: &AlarmPayload) {
    if let Some(w) = app.get_webview_window(ALARM_WINDOW) {
        let _ = w.hide();
        let _ = w.emit("alarm-state", payload);
    }
}

fn send_toast(app: &AppHandle, title: &str, body: &str) {
    let _ = app.notification().builder().title(title).body(body).show();
}

pub fn spawn_worker(app: AppHandle, mgr: MqttManager, tray_ui: TrayUi) {
    tauri::async_runtime::spawn(async move {
        let mut reload_rx = mgr.reload_tx.subscribe();

        loop {
            let cfg = mgr.get_config().await;
            {
                let mut s = mgr.snapshot.write().await;
                s.state = BrokerState::Connecting;
                s.host = cfg.broker_host.clone();
                s.port = cfg.broker_port;
                s.base_topic = cfg.base_topic.clone();
                s.client_id = cfg.client_id.clone();
                s.alarm_enabled = cfg.alarm_enabled;
                s.error = None;
                emit_status(&app, &tray_ui, &s);
            }

            let mut opts = MqttOptions::new(
                cfg.client_id.clone(),
                cfg.broker_host.clone(),
                cfg.broker_port,
            );
            opts.set_keep_alive(Duration::from_secs(20));
            opts.set_clean_session(true);

            let (client, mut eventloop) = AsyncClient::new(opts, 64);
            {
                let mut w = mgr.client.write().await;
                *w = Some(client.clone());
            }

            let mut watchdog = tokio::time::interval(WATCHDOG_INTERVAL);
            watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let mut should_delay = false;

            loop {
                tokio::select! {
                    changed = reload_rx.changed() => {
                        if changed.is_ok() {
                            let _ = client.disconnect().await;
                            break;
                        }
                        return;
                    }
                    _ = watchdog.tick() => {
                        let now = now_ms();
                        let (dirty, vital_online, ergo_online) = {
                            let mut s = mgr.snapshot.write().await;
                            let mut dirty = false;
                            if s.vital_online && s.last_vital_ms.is_some_and(|t| now.saturating_sub(t) > NODE_TIMEOUT_MS) {
                                s.vital_online = false;
                                dirty = true;
                            }
                            if s.ergo_online && s.last_ergo_ms.is_some_and(|t| now.saturating_sub(t) > NODE_TIMEOUT_MS) {
                                s.ergo_online = false;
                                dirty = true;
                            }
                            if dirty {
                                emit_status(&app, &tray_ui, &s);
                            }
                            (dirty, s.vital_online, s.ergo_online)
                        };
                        if dirty {
                            mgr.handle_node_offline(&app, vital_online, ergo_online).await;
                        } else {
                            mgr.evaluate_and_sync(&app, now).await;
                        }
                    }
                    ev = eventloop.poll() => {
                        match ev {
                            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                                let filters = [
                                    SubscribeFilter::new(format!("{}/vital", cfg.base_topic), QoS::AtMostOnce),
                                    SubscribeFilter::new(format!("{}/ergo", cfg.base_topic), QoS::AtMostOnce),
                                    SubscribeFilter::new(format!("{}/ack", cfg.base_topic), QoS::AtMostOnce),
                                ];
                                if let Err(e) = client.subscribe_many(filters).await {
                                    let mut s = mgr.snapshot.write().await;
                                    s.state = BrokerState::Error;
                                    s.error = Some(format!("gagal subscribe: {e}"));
                                    emit_status(&app, &tray_ui, &s);
                                    should_delay = true;
                                    break;
                                }
                                let mut s = mgr.snapshot.write().await;
                                s.state = BrokerState::Connected;
                                s.error = None;
                                emit_status(&app, &tray_ui, &s);
                            }
                            Ok(Event::Incoming(Incoming::Publish(p))) => {
                                let ts = now_ms();
                                let payload = String::from_utf8_lossy(&p.payload).into_owned();
                                let kind = if p.topic.ends_with("/vital") {
                                    "vital"
                                } else if p.topic.ends_with("/ergo") {
                                    "ergo"
                                } else if p.topic.ends_with("/ack") {
                                    "ack"
                                } else {
                                    "other"
                                };

                                {
                                    let mut s = mgr.snapshot.write().await;
                                    let mut status_changed = false;
                                    match kind {
                                        "vital" => {
                                            s.vital_count += 1;
                                            s.last_vital_ms = Some(ts);
                                            s.last_vital_raw = Some(payload.clone());
                                            if !s.vital_online {
                                                s.vital_online = true;
                                                status_changed = true;
                                            }
                                        }
                                        "ergo" => {
                                            s.ergo_count += 1;
                                            s.last_ergo_ms = Some(ts);
                                            s.last_ergo_raw = Some(payload.clone());
                                            if !s.ergo_online {
                                                s.ergo_online = true;
                                                status_changed = true;
                                            }
                                        }
                                        "ack" => {
                                            s.ack_count += 1;
                                            s.last_ack_raw = Some(payload.clone());
                                        }
                                        _ => {}
                                    }
                                    if status_changed {
                                        emit_status(&app, &tray_ui, &s);
                                    }
                                }

                                if kind == "vital" {
                                    mgr.ingest_vital_for_alarm(&app, &payload, ts).await;
                                } else if kind == "ergo" {
                                    mgr.ingest_ergo_for_alarm(&app, &payload, ts).await;
                                }

                                let _ = app.emit(
                                    "mqtt-message",
                                    MqttMessageEvent {
                                        topic: p.topic,
                                        kind: kind.to_string(),
                                        payload,
                                        ts_ms: ts,
                                    },
                                );
                            }
                            Ok(_) => {}
                            Err(e) => {
                                {
                                    let mut s = mgr.snapshot.write().await;
                                    s.state = BrokerState::Error;
                                    s.error = Some(e.to_string());
                                    s.vital_online = false;
                                    s.ergo_online = false;
                                    emit_status(&app, &tray_ui, &s);
                                }
                                mgr.handle_node_offline(&app, false, false).await;
                                should_delay = true;
                                break;
                            }
                        }
                    }
                }
            }

            {
                let mut w = mgr.client.write().await;
                *w = None;
            }

            if should_delay {
                {
                    let mut s = mgr.snapshot.write().await;
                    s.state = BrokerState::Reconnecting;
                    emit_status(&app, &tray_ui, &s);
                }
                tokio::select! {
                    _ = tokio::time::sleep(RECONNECT_DELAY) => {}
                    changed = reload_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    });
}
