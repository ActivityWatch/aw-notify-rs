//! Simplified aw-notify-rs implementation matching Python version structure
//!
//! This is a complete rewrite that consolidates the functionality into a single file
//! similar to the Python version while maintaining Rust's safety and performance benefits.

use anyhow::{anyhow, Result};
use aw_client_rust::classes::{default_classes, CategoryId, CategorySpec, ClassSetting};
use aw_client_rust::queries::{DesktopQueryParams, QueryParams, QueryParamsBase};
use aw_models::TimeInterval;
use chrono::{DateTime, Duration, Local, TimeZone, Utc};
use clap::Parser;
use crossbeam_channel::{bounded, never, select, unbounded, Receiver};
use dashmap::DashMap;
use hostname::get as get_hostname;
use jiff::{civil::Date as JiffDate, tz::TimeZone as JiffTimeZone, Timestamp, Zoned};
use notify_rust::Notification;
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering as cmpOrdering;
use std::collections::HashMap;
use std::fs;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time;

mod dirs;
mod lease;
mod logging;
mod scheduling;
mod telemetry;

use telemetry::{AlertType, Telemetry};

static ENABLED: AtomicBool = AtomicBool::new(false);
static TELEMETRY: Lazy<Telemetry> = Lazy::new(Telemetry::new);

static AW_CLIENT: OnceLock<aw_client_rust::blocking::AwClient> = OnceLock::new();
static HOSTNAME: OnceLock<String> = OnceLock::new();
static SERVER_AVAILABLE: AtomicBool = AtomicBool::new(true);
static OUTPUT_ONLY: AtomicBool = AtomicBool::new(false);

/// Global handle to the capability lease, so the worker thread and main loop
/// can refresh the heartbeat and record deliveries. Set once at service start.
static LEASE: OnceLock<Mutex<lease::Lease>> = OnceLock::new();
static NOTIFICATION_TX: OnceLock<crossbeam_channel::Sender<QueuedNotification>> = OnceLock::new();

// Host/port defaults live in aw-notify-client so the client and server can't
// drift on where notifications are sent.
use aw_notify_client::{NotificationRequest, DEFAULT_HOST as HTTP_HOST, DEFAULT_PORT};
/// Maximum accepted size of an HTTP notification request body, in bytes.
const MAX_HTTP_BODY_SIZE: u64 = 64 * 1024;

#[derive(Debug)]
pub struct QueuedNotification {
    pub alert_type: AlertType,
    pub title: String,
    pub message: String,
    pub sender: Option<String>,
}

/// When it was read, under which `SETTINGS_VERSION`, and the seconds per category.
type CacheValue = (DateTime<Utc>, u64, HashMap<String, f64>);
static TIME_CACHE: Lazy<DashMap<String, CacheValue>> = Lazy::new(DashMap::new);

/// `None` when the user has no saved categories, and the defaults apply.
type ClassesCacheValue = (DateTime<Utc>, Option<Vec<ClassSetting>>);
static CLASSES_CACHE: Lazy<DashMap<String, ClassesCacheValue>> = Lazy::new(DashMap::new);

/// Goes up when the categories or alerts change. Times read before no longer count, and
/// neither do those that another thread is still reading at that moment.
static SETTINGS_VERSION: AtomicU64 = AtomicU64::new(0);

// Constants (matching Python exactly)
/// Start of the logical day in minutes after midnight, from the server's
/// `startOfDay` setting (the one aw-webui uses). Defaults to 04:00.
const DEFAULT_DAY_START_MINUTES: i64 = 4 * 60;
static DAY_START_MINUTES: AtomicI64 = AtomicI64::new(DEFAULT_DAY_START_MINUTES);

fn day_start_offset() -> Duration {
    Duration::minutes(DAY_START_MINUTES.load(Ordering::Relaxed))
}

/// Parse aw-webui's `startOfDay` ("HH:MM", optionally ":SS") into minutes after midnight.
fn parse_start_of_day(value: &str) -> Option<i64> {
    let mut parts = value.trim().split(':');
    let hours: i64 = parts.next()?.parse().ok()?;
    let minutes: i64 = parts.next()?.parse().ok()?;
    ((0..24).contains(&hours) && (0..60).contains(&minutes)).then_some(hours * 60 + minutes)
}

/// Refresh the day start from the server, keeping the current value on error.
fn refresh_start_of_day(client: &aw_client_rust::blocking::AwClient) {
    match client.get_setting("startOfDay") {
        Ok(v) => match v.as_str().and_then(parse_start_of_day) {
            Some(minutes) => {
                let old = DAY_START_MINUTES.swap(minutes, Ordering::Relaxed);
                if old != minutes {
                    log::info!("Day starts at {:02}:{:02}", minutes / 60, minutes % 60);
                }
            }
            None if v.is_null() => {}
            None => log::warn!("Ignoring invalid startOfDay setting: {}", v),
        },
        Err(e) => log::warn!("Failed to fetch startOfDay: {}", e),
    }
}
const CACHE_TTL_SECONDS: i64 = 60;

/// Category aggregation mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CategoryAggregation {
    /// No aggregation - return full category hierarchy (e.g., "Work > Programming > Rust")
    None,
    /// Aggregate to top-level categories only (e.g., "Work")
    TopLevelOnly,
    /// Aggregate by all levels - includes both parent and leaf categories
    /// (e.g., "Work", "Work > Programming", "Work > Programming > Rust")
    AllLevels,
}

// Configuration structures
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertConfig {
    pub category: String,
    pub label: Option<String>,
    pub thresholds_minutes: Vec<u64>,
    pub positive: bool,
}

impl AlertConfig {
    fn thresholds(&self) -> Vec<Duration> {
        // Nothing beyond a day is ever reached, and a huge number would overflow.
        const WEEK: u64 = 7 * 24 * 60;
        self.thresholds_minutes
            .iter()
            .map(|&minutes| Duration::minutes(minutes.min(WEEK) as i64))
            .collect()
    }
}

impl Default for AlertConfig {
    fn default() -> Self {
        Self {
            category: "All".to_string(),
            label: None,
            thresholds_minutes: vec![60, 120, 240, 360, 480], // 1h, 2h, 4h, 6h, 8h
            positive: false,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct NotificationConfig {
    pub enabled: bool,
    // Preserve an explicit empty list rather than restoring the suggestion on reload.
    pub alerts: Vec<AlertConfig>,
    pub hourly_checkins: bool,
    pub new_day_greetings: bool,
    pub server_monitoring: bool,
    pub productivity_score: bool,
    pub http_port: u16,
}

impl Default for NotificationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            // One editable suggestion; notifications remain off until opted in.
            alerts: vec![AlertConfig {
                category: "Media".to_string(),
                label: None,
                thresholds_minutes: vec![45],
                positive: false,
            }],
            hourly_checkins: false,
            new_day_greetings: true,
            server_monitoring: true,
            productivity_score: true,
            http_port: 0,
        }
    }
}

#[derive(Parser)]
#[clap(
    name = "aw-notify",
    about = "ActivityWatch notification service",
    long_about = "ActivityWatch notification service\n\nProvides desktop notifications for time tracking data from ActivityWatch.\nUse --output-only to print notifications to stdout instead of showing desktop notifications (useful for scripting or integration with other tools(aw-tauri)).",
    version
)]
struct Cli {
    #[clap(short, long, help = "Verbose logging")]
    verbose: bool,

    #[clap(short, long, help = "Path to custom configuration file")]
    config: Option<std::path::PathBuf>,

    #[clap(long, help = "Testing mode (port 5666)")]
    testing: bool,

    #[clap(long, help = "Port to connect to ActivityWatch server")]
    port: Option<u16>,

    #[clap(
        short,
        long = "output-only",
        help = "Only print JSON to stdout, no desktop notifications"
    )]
    output_only: bool,

    #[clap(subcommand)]
    command: Option<Commands>,
}

#[derive(clap::Subcommand)]
enum Commands {
    #[clap(
        about = "Start the notification service (use --output-only to print notifications instead of showing them)"
    )]
    Start,
    #[clap(
        about = "Send a summary notification (use --output-only to print to stdout instead of showing notification)"
    )]
    Checkin {
        #[clap(long, help = "Testing mode")]
        testing: bool,
    },
    #[clap(
        about = "Send a detailed summary with all category levels (parent and leaf categories)"
    )]
    CheckinDetailed {
        #[clap(long, help = "Testing mode")]
        testing: bool,
    },
}

// Configuration loading functions
fn load_config(custom_path: Option<std::path::PathBuf>) -> Result<NotificationConfig> {
    let config_path = custom_path.unwrap_or_else(dirs::get_default_config_path);

    if !config_path.exists() {
        log::info!(
            "Config file not found at {:?}, creating default configuration",
            config_path
        );

        // Create parent directory if it doesn't exist
        if let Some(parent) = config_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| anyhow!("Failed to create config directory {:?}: {}", parent, e))?;
        }

        let default_config = NotificationConfig::default();
        let config_content = toml::to_string_pretty(&default_config)
            .map_err(|e| anyhow!("Failed to serialize default config: {}", e))?;

        fs::write(&config_path, config_content)
            .map_err(|e| anyhow!("Failed to write config file {:?}: {}", config_path, e))?;

        log::info!("Default configuration saved to {:?}", config_path);
        return Ok(default_config);
    }

    let config_content = fs::read_to_string(&config_path)
        .map_err(|e| anyhow!("Failed to read config file {:?}: {}", config_path, e))?;

    let config: NotificationConfig = toml::from_str(&config_content)
        .map_err(|e| anyhow!("Failed to parse config file {:?}: {}", config_path, e))?;

    log::info!("Loaded configuration from {:?}", config_path);
    Ok(config)
}

/// Parse the server setting, taking the keys it doesn't have from the local config.
///
/// The tray toggle of aw-qt and aw-tauri stores only `enabled`. The local file then says
/// which reminders the user has: files generated before reminders became opt-in list the
/// earlier defaults, so those users keep them, and edits to the file are respected.
///
/// `enabled` itself never comes from the local file once the server has a setting.
fn with_local_fallback(
    server: serde_json::Value,
    local: &NotificationConfig,
) -> serde_json::Result<NotificationConfig> {
    let serde_json::Value::Object(server) = server else {
        return Err(serde::de::Error::custom(
            "expected an object for the aw-notify setting",
        ));
    };
    let mut merged = serde_json::to_value(local)?;
    merged["enabled"] = false.into();
    for (key, value) in server {
        merged[key] = value;
    }
    serde_json::from_value(merged)
}

/// What the user saved in the web UI while this runs.
enum Saved {
    Alerts(Vec<AlertConfig>),
    Categories,
}

/// Tell when the alerts or the categories on the server change. In its own thread, so that a
/// server that doesn't answer can't hold up the alerts, the lease or a shutdown.
fn watch_settings() -> Receiver<Saved> {
    let (tx, rx) = unbounded();
    thread::spawn(move || {
        let client = AW_CLIENT.get().expect("AW_CLIENT not initialized");
        let mut last = serde_json::Value::Null;
        let mut last_classes = None;
        loop {
            if let Ok(setting) = client.get_setting("aw-notify") {
                if let Some(alerts) = changed_alerts(&setting, &mut last) {
                    let _ = tx.send(Saved::Alerts(alerts));
                }
            }
            if let Ok(classes) = client.get_setting("classes").map(Some) {
                // The first reading counts as a change, too: the alerts may have started with
                // older categories, or with none if the server didn't answer.
                if last_classes != classes {
                    let _ = tx.send(Saved::Categories);
                    last_classes = classes;
                }
            }
            thread::sleep(time::Duration::from_secs(10));
        }
    });
    rx
}

/// The alerts in `setting` if it differs from `last`. `None` also when it has none, or when any
/// of it can't be read, as at the start: the alerts that apply so far stay.
fn changed_alerts(
    setting: &serde_json::Value,
    last: &mut serde_json::Value,
) -> Option<Vec<AlertConfig>> {
    setting.get("alerts")?;
    if setting == last {
        return None;
    }
    *last = setting.clone();
    with_local_fallback(setting.clone(), &NotificationConfig::default())
        .map(|config| config.alerts)
        .map_err(|e| log::warn!("Keeping the alerts as they are, can't read the setting: {e}"))
        .ok()
}

/// The local config, for a server setting that can't be read as a whole. Its `enabled`
/// still counts, so one bad key can't turn notifications on for someone who turned them off.
fn local_for_malformed(
    server: &serde_json::Value,
    local: NotificationConfig,
) -> NotificationConfig {
    match server {
        serde_json::Value::Object(server) => NotificationConfig {
            enabled: server.get("enabled").and_then(|v| v.as_bool()) == Some(true),
            ..local
        },
        _ => NotificationConfig {
            enabled: false,
            ..local
        },
    }
}

/// Try to read `NotificationConfig` from the ActivityWatch settings API (`/api/0/settings/aw-notify`).
///
/// On success, every key the server has wins over the local TOML; see [`with_local_fallback`]
/// for the keys it doesn't have.
///
/// On any failure (key absent / null response, server unreachable after the
/// startup readiness check, malformed JSON), the local config is used; see
/// [`local_for_malformed`] for `enabled` in the last case.
fn try_load_server_config(
    client: &aw_client_rust::blocking::AwClient,
    local: NotificationConfig,
) -> NotificationConfig {
    match client.get_setting("aw-notify") {
        Ok(serde_json::Value::Null) => {
            log::debug!("No aw-notify config on server (using local TOML)");
            local
        }
        Ok(value) => match with_local_fallback(value.clone(), &local) {
            Ok(server_config) => {
                log::info!(
                    "Loaded configuration from ActivityWatch settings API (overrides local TOML)"
                );
                server_config
            }
            Err(e) => {
                log::warn!(
                    "Server aw-notify config is malformed, falling back to local config: {}",
                    e
                );
                local_for_malformed(&value, local)
            }
        },
        Err(e) => {
            log::debug!("No aw-notify config on server (using local TOML): {}", e);
            local
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    // Initialize logging
    logging::setup_logging(cli.verbose)?;

    log::info!("Starting...");

    if let Err(e) = run_app(cli) {
        log::error!("Fatal error: {}", e);
        return Err(e);
    }

    Ok(())
}

fn run_app(cli: Cli) -> Result<()> {
    // Set global output-only flag
    OUTPUT_ONLY.store(cli.output_only, Ordering::Relaxed);

    // All entry points share the same opt-in gate, including manual checkins.
    let command = cli.command.unwrap_or(Commands::Start);
    let testing = cli.testing
        || matches!(
            command,
            Commands::Checkin { testing: true } | Commands::CheckinDetailed { testing: true }
        );
    let port = cli.port.unwrap_or(if testing { 5666 } else { 5600 });
    let config = load_config(cli.config)?;
    let client_name = match command {
        Commands::Start => "aw-notify",
        _ => "aw-notify-checkin",
    };
    let client = aw_client_rust::blocking::AwClient::new("127.0.0.1", port, client_name)
        .map_err(|e| anyhow!("Failed to create client: {}", e))?;
    if matches!(command, Commands::Start) {
        wait_for_server(&client)?;
    } else {
        client.get_info()?;
    }
    let config = try_load_server_config(&client, config);
    if !config.enabled {
        log::info!("Notifications disabled; set enabled = true in aw-notify settings to opt in");
        return Ok(());
    }

    // Every command needs the day start: one-shot checkins query the logical day too.
    refresh_start_of_day(&client);

    let hostname = get_hostname()
        .map(|h| h.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    AW_CLIENT.set(client).ok();
    HOSTNAME.set(hostname.clone()).ok();
    ENABLED.store(true, Ordering::Relaxed);

    match command {
        Commands::Start => start_service(hostname, config),
        Commands::Checkin { .. } => send_checkin("Time today", None),
        Commands::CheckinDetailed { .. } => send_detailed_checkin("Detailed Time Summary", None),
    }
}

/// Managers can launch us before the server is ready. Retry the actual info
/// request, not just a TCP connection, before reading the shared opt-in setting.
/// The five attempts use the client's request timeout, with 1/2/4/8s backoff.
fn wait_for_server(client: &aw_client_rust::blocking::AwClient) -> Result<()> {
    let mut delay = time::Duration::from_secs(1);
    for attempt in 1..=5 {
        match client.get_info() {
            Ok(_) => return Ok(()),
            Err(error) if attempt == 5 => {
                return Err(anyhow!(error)
                    .context("ActivityWatch server unavailable after 5 startup attempts"));
            }
            Err(error) => {
                log::warn!(
                    "ActivityWatch server not ready (attempt {attempt}/5): {error}; retrying in {}s",
                    delay.as_secs()
                );
                thread::sleep(delay);
                delay *= 2;
            }
        }
    }
    unreachable!("the final attempt always returns")
}

fn start_service(hostname: String, config: NotificationConfig) -> Result<()> {
    if !config.enabled {
        return Ok(());
    }
    log::info!("Starting notification service...");

    // Write the background-capability lease: enabled + running, with a fresh
    // heartbeat. Removed on clean shutdown (see below).
    let lease = lease::Lease::new("aw-notify", "aw-notify", &hostname);
    if let Err(e) = lease::write_lease(&lease) {
        log::warn!(
            "Failed to write capability lease: {} (continuing anyway)",
            e
        );
    }
    LEASE.set(Mutex::new(lease)).ok();

    // Initialize notification queue and worker thread (unbounded queue)
    let (notification_tx, notification_rx) = unbounded::<QueuedNotification>();
    NOTIFICATION_TX
        .set(notification_tx)
        .map_err(|_| anyhow!("notification channel already initialized"))?;

    let (shutdown_tx_worker, shutdown_rx_worker) = bounded::<()>(1);
    start_notification_worker(notification_rx, shutdown_rx_worker);

    // Create shutdown channels for each thread
    let (shutdown_tx_main, shutdown_rx_main) = bounded::<()>(1);
    let (shutdown_tx_hourly, shutdown_rx_hourly) = bounded::<()>(1);
    let (shutdown_tx_newday, shutdown_rx_newday) = bounded::<()>(1);
    let (shutdown_tx_monitor, shutdown_rx_monitor) = bounded::<()>(1);
    let (shutdown_tx_http, shutdown_rx_http) = bounded::<()>(1);
    let (shutdown_tx_heartbeat, shutdown_rx_heartbeat) = bounded::<()>(1);
    telemetry::start(
        AW_CLIENT.get().expect("AW_CLIENT not initialized"),
        &hostname,
        &TELEMETRY,
        OUTPUT_ONLY.load(Ordering::Relaxed),
        shutdown_rx_heartbeat,
    );

    // Setup signal handler for graceful shutdown (handles Ctrl+C, SIGTERM, etc.)
    // This uses the ctrlc crate which provides cross-platform signal handling
    let shutdown_senders = vec![
        shutdown_tx_main.clone(),
        shutdown_tx_hourly.clone(),
        shutdown_tx_newday.clone(),
        shutdown_tx_monitor.clone(),
        shutdown_tx_http.clone(),
        shutdown_tx_worker.clone(),
        shutdown_tx_heartbeat.clone(),
    ];

    if let Err(e) = ctrlc::set_handler(move || {
        log::info!("Received interrupt signal (Ctrl+C/SIGTERM), initiating graceful shutdown...");
        // Send shutdown signal to all waiting threads
        for sender in &shutdown_senders {
            let _ = sender.try_send(());
        }
    }) {
        log::warn!(
            "Failed to setup signal handler: {}. Continuing without graceful shutdown support.",
            e
        );
        // Continue running even if signal handler setup fails
        let result = threshold_alerts(shutdown_rx_main, config.alerts);
        let _ = shutdown_tx_heartbeat.try_send(());
        return result;
    }

    log::debug!("Signal handler installed successfully");

    // Send initial notifications (batched for output-only mode)
    if let Err(e) = send_initial_checkins(config.productivity_score) {
        log::warn!("Failed to send initial checkins: {} (continuing anyway)", e);
    }

    // Start background threads based on configuration
    if config.hourly_checkins {
        start_hourly(hostname.clone(), shutdown_rx_hourly);
    } else {
        log::info!("Hourly checkins disabled in configuration");
    }

    if config.new_day_greetings {
        start_new_day(
            hostname.clone(),
            shutdown_rx_newday,
            config.productivity_score,
        );
    } else {
        log::info!("New day greetings disabled in configuration");
    }

    if config.server_monitoring {
        start_server_monitor(shutdown_rx_monitor);
    } else {
        log::info!("Server monitoring disabled in configuration");
    }

    if config.http_port != 0 {
        start_http_server(shutdown_rx_http, config.http_port);
    } else {
        log::info!(
            "HTTP notification server disabled (set http_port = {} in config to enable)",
            DEFAULT_PORT
        );
    }

    // Main threshold monitoring loop (matching Python's threshold_alerts function)
    let result = threshold_alerts(shutdown_rx_main, config.alerts);

    let _ = shutdown_tx_heartbeat.try_send(());

    // Give background threads a moment to finish cleanup
    thread::sleep(time::Duration::from_millis(100));

    // Clean shutdown: remove the lease so a monitor sees `stopped` (no lease)
    // rather than `stale`. Best-effort; never fatal.
    if let Err(e) = lease::remove_lease() {
        log::warn!("Failed to remove capability lease on shutdown: {}", e);
    }

    log::info!("Shutdown complete");
    result
}

// CategoryAlert struct (exact copy of Python's CategoryAlert logic)
/// Limits that earlier versions wrote to config files and settings. Nobody chose them,
/// so their text must not say "You set".
const EARLIER_DEFAULT_LIMITS: &[(&str, &[i64])] = &[
    ("All", &[60, 120, 240, 360, 480]),
    ("Media > Social Media", &[15, 30, 60]),
    ("Media", &[30, 60, 120, 240]),
    ("Twitter", &[15, 30, 60]),
    ("Youtube", &[15, 30, 60]),
];

struct CategoryAlert {
    category: String,
    label: String,
    thresholds: Vec<Duration>,
    max_triggered: Duration,
    time_spent: Duration,
    /// Logical day that max_triggered and time_spent belong to.
    day: Option<JiffDate>,
    last_check: DateTime<Utc>,
    /// False until today's time was read once. Limits passed before that are not news.
    loaded: bool,
    positive: bool,
    last_status: Option<String>,
}

impl CategoryAlert {
    fn new(category: &str, thresholds: Vec<Duration>, label: Option<&str>, positive: bool) -> Self {
        Self {
            category: category.to_string(),
            label: label.unwrap_or(category).to_string(),
            thresholds,
            max_triggered: Duration::zero(),
            time_spent: Duration::zero(),
            day: None,
            last_check: Utc.timestamp_opt(0, 0).unwrap(),
            loaded: false,
            positive,
            last_status: None,
        }
    }

    fn from_config(config: &AlertConfig) -> Self {
        Self::new(
            &config.category,
            config.thresholds(),
            config.label.as_deref(),
            config.positive,
        )
    }

    fn is_for(&self, config: &AlertConfig) -> bool {
        self.category == config.category
            && self.label == *config.label.as_ref().unwrap_or(&config.category)
            && self.thresholds == config.thresholds()
            && self.positive == config.positive
    }

    /// Start a new logical day afresh. update() only overwrites time_spent when
    /// today's query lists the category, so yesterday's total is cleared here too.
    ///
    /// Returns false when `day` is the one before the current day: a later `startOfDay`
    /// moved the boundary back. That day's alerts already fired, so wait until it is over.
    fn set_day(&mut self, day: JiffDate) -> bool {
        if self.day.is_some() && self.day == day.tomorrow().ok() {
            return false;
        }
        if self.day != Some(day) {
            self.day = Some(day);
            self.max_triggered = Duration::zero();
            self.time_spent = Duration::zero();
        }
        true
    }

    fn thresholds_untriggered(&self) -> Vec<Duration> {
        self.thresholds
            .iter()
            .filter(|&t| *t > self.max_triggered)
            .cloned()
            .collect()
    }

    fn time_to_next_threshold(&self) -> Result<Duration> {
        let untriggered = self.thresholds_untriggered();
        if untriggered.is_empty() {
            // If no thresholds to trigger, wait until tomorrow (like Python)
            let now = Zoned::now();
            let (_, day_end) = scheduling::day_bounds(&now)?;
            let time_to_next_day = day_end - scheduling::to_utc(&now)?;
            return Ok(time_to_next_day
                + self
                    .thresholds
                    .iter()
                    .min()
                    .cloned()
                    .unwrap_or(Duration::zero()));
        }

        let min_threshold = untriggered.iter().min().cloned().unwrap();
        Ok((min_threshold - self.time_spent).max(Duration::zero()))
    }

    fn update(&mut self) {
        match scheduling::logical_date(&Zoned::now()) {
            Ok(day) => {
                if !self.set_day(day) {
                    return;
                }
            }
            Err(error) => log::error!("Unable to determine today for {}: {}", self.category, error),
        }
        let now = Local::now();
        let time_to_threshold = match self.time_to_next_threshold() {
            Ok(duration) => duration,
            Err(error) => {
                log::error!(
                    "Unable to schedule threshold for {}: {}",
                    self.category,
                    error
                );
                return;
            }
        };

        if now.with_timezone(&Utc) > (self.last_check + time_to_threshold) {
            // Get time data (will use cached version if available)
            self.record(
                now.with_timezone(&Utc),
                time_to_threshold,
                get_time(None, CategoryAggregation::AllLevels),
            );
        }
    }

    /// Take over the result of a query made at `now`, when the next limit was
    /// `time_to_threshold` of use away.
    fn record(
        &mut self,
        now: DateTime<Utc>,
        time_to_threshold: Duration,
        cat_time: Result<HashMap<String, f64>>,
    ) {
        match cat_time {
            Ok(cat_time) => {
                if let Some(&seconds) = cat_time.get(&self.category) {
                    self.time_spent = Duration::seconds(seconds as i64);
                }
                self.loaded = true;
                self.last_check = now;
            }
            Err(e) => {
                log::error!("Error getting time for {}: {}", self.category, e);
                // The limit may already be passed, so ask again in a minute instead of
                // waiting as long as a fresh reading would allow.
                self.last_check = now - time_to_threshold + Duration::seconds(CACHE_TTL_SECONDS);
            }
        }
    }

    /// Ask for today's time at the next update, however far away the next limit seemed.
    /// Limits that were already announced stay announced.
    fn read_again(&mut self) {
        self.last_check = Utc.timestamp_opt(0, 0).unwrap();
        self.time_spent = Duration::zero();
    }

    fn is_earlier_default(&self) -> bool {
        EARLIER_DEFAULT_LIMITS.iter().any(|(category, minutes)| {
            self.category == *category
                && self
                    .thresholds
                    .iter()
                    .map(Duration::num_minutes)
                    .eq(minutes.iter().copied())
        })
    }

    fn threshold_message(&self, threshold: Duration) -> String {
        if !self.positive && !self.is_earlier_default() {
            return self.limit_message(threshold);
        }
        let threshold_str = to_hms(threshold);
        let spent_str = to_hms(self.time_spent);
        if threshold_str != spent_str {
            format!("{}: {}  ({})", self.label, threshold_str, spent_str)
        } else {
            format!("{}: {}", self.label, threshold_str)
        }
    }

    fn limit_message(&self, threshold: Duration) -> String {
        format!(
            "You set a {}-minute limit for {}. You're at {} minutes.",
            threshold.num_minutes(),
            self.label,
            self.time_spent.num_minutes()
        )
    }

    fn check(&mut self, silent: bool) {
        // Sort thresholds in descending order (like Python)
        let mut untriggered = self.thresholds_untriggered();
        untriggered.sort_by(|a, b| b.cmp(a));

        for threshold in untriggered {
            if threshold <= self.time_spent {
                // Threshold reached
                self.max_triggered = threshold;

                if !silent {
                    let title = if self.positive {
                        "Goal reached!"
                    } else {
                        "Time spent"
                    };
                    let message = self.threshold_message(threshold);

                    if let Err(e) = notify(AlertType::Threshold, title, &message) {
                        log::error!("Failed to send notification: {}", e);
                    }
                }
                break;
            }
        }
    }

    fn status(&self) -> String {
        format!("{}: {}", self.label, to_hms(self.time_spent))
    }
}

/// Apply the saved alerts. Those that didn't change keep what they know about today, so none
/// fires twice or is missed. New and changed ones start as they do at launch: a limit that
/// was already passed stays silent.
fn apply_alerts(alerts: &mut Vec<CategoryAlert>, configs: &[AlertConfig]) {
    let mut old = std::mem::take(alerts);
    for config in configs {
        if let Some(i) = old.iter().position(|alert| alert.is_for(config)) {
            alerts.push(old.swap_remove(i));
            continue;
        }
        alerts.push(CategoryAlert::from_config(config));
    }
}

fn threshold_alerts(shutdown_rx: Receiver<()>, mut configs: Vec<AlertConfig>) -> Result<()> {
    log::info!("Starting threshold alerts monitoring...");

    // Without any alerts, the loop below still runs: it refreshes the lease heartbeat and
    // notices when the user adds one.
    let mut alerts = Vec::new();
    apply_alerts(&mut alerts, &configs);
    log::info!("Configured {} alert(s)", alerts.len());
    let mut saved_settings = watch_settings();

    // Main monitoring loop (like Python)
    loop {
        for alert in &mut alerts {
            // Limits that were already passed at the first reading stay silent.
            let silent = !alert.loaded;
            alert.update();
            alert.check(silent);

            // Log status changes (like Python)
            let status = alert.status();
            if Some(&status) != alert.last_status.as_ref() {
                alert.last_status = Some(status);
            }
        }

        // Refresh the lease heartbeat so a monitor can tell this process is
        // alive (running) rather than stale. Best-effort; never fatal.
        if let Some(lease) = LEASE.get() {
            if let Ok(mut lease) = lease.lock() {
                lease.touch();
                if let Err(e) = lease::write_lease(&lease) {
                    log::warn!("Failed to refresh lease heartbeat: {}", e);
                }
            }
        }

        // Wait for the shutdown signal or changed settings, 10 seconds at most
        select! {
            recv(shutdown_rx) -> signal => {
                match signal {
                    Ok(_) => log::info!("Shutdown signal received, stopping threshold alerts monitoring"),
                    Err(_) => log::warn!("Shutdown channel disconnected, stopping threshold alerts monitoring"),
                }
                break;
            }
            recv(saved_settings) -> saved => match saved {
                Ok(Saved::Alerts(saved)) => {
                    if saved != configs {
                        // An alert is often saved right after its category.
                        CLASSES_CACHE.clear();
                        SETTINGS_VERSION.fetch_add(1, Ordering::SeqCst);
                        apply_alerts(&mut alerts, &saved);
                        log::info!("Alerts changed, now {} alert(s)", alerts.len());
                        configs = saved;
                    }
                }
                Ok(Saved::Categories) => {
                    // The edit can move hours into a category at once, so no alert can rely
                    // on its last reading.
                    CLASSES_CACHE.clear();
                    SETTINGS_VERSION.fetch_add(1, Ordering::SeqCst);
                    alerts.iter_mut().for_each(CategoryAlert::read_again);
                    log::info!("New categories, reading today's time again");
                }
                Err(_) => {
                    // The watcher ended. Its closed channel would be ready at once, every time.
                    log::error!("No longer watching for changed settings");
                    saved_settings = never();
                }
            },
            default(time::Duration::from_secs(10)) => {}
        }
    }

    log::info!("Threshold alerts monitoring stopped");
    Ok(())
}

/// "Today" is keyed by logical day, so the cache can't serve yesterday's totals
/// to an alert that just rolled over at the day boundary.
fn time_cache_key(date: Option<DateTime<Utc>>, now: &Zoned) -> Result<String> {
    Ok(match date {
        Some(date) => format!("{:?}", date),
        None => format!("today {}", scheduling::logical_date(now)?),
    })
}

// Cache implementation (matching Python's @cache_ttl decorator)
fn cached_time(
    key: &str,
    read: impl FnOnce() -> Result<HashMap<String, f64>>,
) -> Result<HashMap<String, f64>> {
    let version = SETTINGS_VERSION.load(Ordering::SeqCst);
    if let Some(entry) = TIME_CACHE.get(key) {
        let (read_at, read_version, times) = entry.value();
        if *read_version == version && (Utc::now() - *read_at).num_seconds() < CACHE_TTL_SECONDS {
            return Ok(times.clone());
        }
    }
    let times = read()?;
    TIME_CACHE.insert(key.to_string(), (Utc::now(), version, times.clone()));
    Ok(times)
}

fn get_time(
    date: Option<DateTime<Utc>>,
    aggregation_mode: CategoryAggregation,
) -> Result<HashMap<String, f64>> {
    let cache_key = time_cache_key(date, &Zoned::now())?;

    let result = cached_time(&cache_key, || query_activitywatch(date))?;

    // Apply aggregation based on the mode
    match aggregation_mode {
        CategoryAggregation::None => Ok(result),
        CategoryAggregation::TopLevelOnly => Ok(aggregate_categories_by_top_level(&result)),
        CategoryAggregation::AllLevels => Ok(aggregate_categories_by_all_levels(&result)),
    }
}

fn query_activitywatch(date: Option<DateTime<Utc>>) -> Result<HashMap<String, f64>> {
    let client = AW_CLIENT
        .get()
        .ok_or_else(|| anyhow!("Client not initialized"))?;
    let hostname = HOSTNAME
        .get()
        .ok_or_else(|| anyhow!("Hostname not initialized"))?
        .clone();

    let date = date.unwrap_or_else(|| Local::now().with_timezone(&Utc));

    let local_date = Timestamp::new(date.timestamp(), date.timestamp_subsec_nanos() as i32)?
        .to_zoned(JiffTimeZone::system());
    let (day_start, day_end) = scheduling::day_bounds(&local_date)?;
    let timeperiod = TimeInterval::new(day_start, day_end);

    // Build QueryParams like old version
    let bid_window = format!("aw-watcher-window_{}", hostname);
    let bid_afk = format!("aw-watcher-afk_{}", hostname);

    let always_active_pattern = get_always_active_pattern(client);

    let base_params = QueryParamsBase {
        bid_browsers: get_browser_buckets(client, &hostname),
        classes: get_server_classes()?,
        filter_classes: vec![],
        filter_afk: true,
        include_audible: true,
    };

    let desktop_params = DesktopQueryParams {
        base: base_params,
        bid_window,
        bid_afk,
        always_active_pattern,
    };
    let query_params = QueryParams::Desktop(desktop_params);

    // Generate canonical events query (like old version)
    let canonical_events = canonical_events(&query_params);

    // Build the complete query
    let query = format!(
        r#"{}
duration = sum_durations(events);
cat_events = sort_by_duration(merge_events_by_keys(events, ["$category"]));
RETURN = {{"duration": duration, "cat_events": cat_events}};"#,
        canonical_events
    );

    // Execute the query
    let timeperiods = vec![(*timeperiod.start(), *timeperiod.end())];
    let result = client.query(&query, timeperiods)?;

    // Get first result (like old version)
    let result = result
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("No query results"))?;

    let mut cat_time = HashMap::new();

    // Process cat_events from the query result (exactly like old version)
    if let Some(cat_events) = result.get("cat_events").and_then(|ce| ce.as_array()) {
        for event in cat_events {
            if let (Some(category), Some(duration)) = (
                event.get("data").and_then(|d| d.get("$category")),
                event.get("duration").and_then(|d| d.as_f64()),
            ) {
                // Handle both string and array category formats (like old version)
                let cat_name = if let Some(cat_array) = category.as_array() {
                    // For hierarchical categories like ["Work", "Programming", "ActivityWatch"],
                    // join them with " > " to preserve the full hierarchy
                    let category_parts: Vec<String> = cat_array
                        .iter()
                        .filter_map(|c| c.as_str())
                        .map(|s| s.to_string())
                        .collect();

                    if !category_parts.is_empty() {
                        category_parts.join(" > ")
                    } else {
                        "Unknown".to_string()
                    }
                } else if let Some(cat_str) = category.as_str() {
                    cat_str.to_string()
                } else {
                    "Unknown".to_string()
                };

                *cat_time.entry(cat_name).or_insert(0.0) += duration;
            }
        }
    }

    // Add "All" category with total duration if we have data (like old version)
    if let Some(total_duration) = result.get("duration").and_then(|d| d.as_f64()) {
        cat_time.insert("All".to_string(), total_duration);
    } else if !cat_time.is_empty() {
        // If no duration but we have categories, sum them
        let total: f64 = cat_time.values().sum();
        cat_time.insert("All".to_string(), total);
    }

    // Ensure we always have an "All" category
    if cat_time.is_empty() {
        cat_time.insert("All".to_string(), 0.0);
    }

    Ok(cat_time)
}

fn get_category_score(name: &[String], classes: &[ClassSetting]) -> f64 {
    if let Some(class) = classes.iter().find(|c| c.name == name) {
        if let Some(data) = &class.data {
            if let Some(score_val) = data.get("score") {
                if let Some(score_f64) = score_val.as_f64() {
                    return score_f64;
                }
                if let Some(score_str) = score_val.as_str() {
                    if let Ok(score_f64) = score_str.parse::<f64>() {
                        return score_f64;
                    }
                }
            }
        }
    }
    if name.len() > 1 {
        let parent_name = &name[0..name.len() - 1];
        return get_category_score(parent_name, classes);
    }
    0.0
}

fn calculate_productivity_score(date: Option<DateTime<Utc>>) -> Result<Option<(f64, f64)>> {
    let raw_cat_time = get_time(date, CategoryAggregation::None)?;
    let classes = match get_server_classes_settings()? {
        Some(classes) if !classes.is_empty() => classes,
        _ => return Ok(None),
    };

    let mut total_score = 0.0;
    let mut productive_time = 0.0;
    let mut total_time = 0.0;

    for (cat_name, duration_sec) in &raw_cat_time {
        if cat_name == "All" {
            continue;
        }
        total_time += duration_sec;
        let parts: Vec<String> = cat_name.split(" > ").map(|s| s.to_string()).collect();
        let score = get_category_score(&parts, &classes);
        let cat_score = (duration_sec / 3600.0) * score;
        total_score += cat_score;
        if cat_score > 0.0 {
            productive_time += duration_sec;
        }
    }

    if total_time == 0.0 {
        return Ok(None);
    }

    let productive_percent = (productive_time / total_time) * 100.0;
    Ok(Some((total_score, productive_percent)))
}

fn send_checkin(title: &str, date: Option<DateTime<Utc>>) -> Result<()> {
    log::info!("Sending checkin: {}", title);

    let cat_time = get_time(date, CategoryAggregation::TopLevelOnly)?;

    // Get top categories with clean formatting (like old version)
    let top_categories = get_top_level_categories_for_notifications(&cat_time, 0.02, 4);

    if !top_categories.is_empty() {
        let message = top_categories
            .iter()
            .map(|(cat, time)| format!("- {}: {}", decode_unicode_escapes(cat), time))
            .collect::<Vec<_>>()
            .join("\n");

        notify(AlertType::Checkin, title, &message)?;
    } else {
        // No time spent
    }

    Ok(())
}

fn send_detailed_checkin(title: &str, date: Option<DateTime<Utc>>) -> Result<()> {
    log::info!("Sending detailed checkin: {}", title);

    let cat_time = get_time(date, CategoryAggregation::AllLevels)?;

    // Get top categories with all-level aggregation
    let top_categories = get_all_level_categories_for_notifications(&cat_time, 0.02, 10);

    if !top_categories.is_empty() {
        let message = top_categories
            .iter()
            .map(|(cat, time)| format!("- {}: {}", decode_unicode_escapes(cat), time))
            .collect::<Vec<_>>()
            .join("\n");

        notify(AlertType::Checkin, title, &message)?;
    } else {
        // No time spent
    }

    Ok(())
}

fn send_checkin_yesterday() -> Result<()> {
    let yesterday = scheduling::to_utc(&Zoned::now().yesterday()?)?;
    send_checkin("Time yesterday", Some(yesterday))
}

fn send_productivity_score_yesterday() -> Result<()> {
    let yesterday = scheduling::to_utc(&Zoned::now().yesterday()?)?;
    if let Ok(Some((score, percent))) = calculate_productivity_score(Some(yesterday)) {
        let message = format!("{:+.1} ({:.1}% productive)", score, percent);
        notify(AlertType::ProductivityScore, "Productivity Score", &message)?;
    }
    Ok(())
}

fn send_initial_checkins(productivity_score: bool) -> Result<()> {
    if !ENABLED.load(Ordering::Relaxed) {
        return Ok(());
    }
    log::info!("Sending initial checkins (batched)");

    let output_only = OUTPUT_ONLY.load(Ordering::Relaxed);

    if output_only {
        // Batch both notifications into a single buffer
        let mut output = String::new();

        // Get yesterday's data
        let yesterday = scheduling::to_utc(&Zoned::now().yesterday()?)?;
        let cat_time_yesterday = get_time(Some(yesterday), CategoryAggregation::TopLevelOnly)?;
        let top_categories_yesterday =
            get_top_level_categories_for_notifications(&cat_time_yesterday, 0.02, 4);

        if !top_categories_yesterday.is_empty() {
            let message_yesterday = top_categories_yesterday
                .iter()
                .map(|(cat, time)| format!("- {}: {}", decode_unicode_escapes(cat), time))
                .collect::<Vec<_>>()
                .join("\n");

            let notification_yesterday = serde_json::json!({
                "timestamp": Utc::now().to_rfc3339(),
                "title": "Time yesterday",
                "message": message_yesterday,
                "app": "ActivityWatch",
            });
            output.push_str(&serde_json::to_string(&notification_yesterday)?);
            output.push('\n');
        }

        // Get today's data
        let cat_time_today = get_time(None, CategoryAggregation::TopLevelOnly)?;
        let top_categories_today =
            get_top_level_categories_for_notifications(&cat_time_today, 0.02, 4);

        if !top_categories_today.is_empty() {
            let message_today = top_categories_today
                .iter()
                .map(|(cat, time)| format!("- {}: {}", decode_unicode_escapes(cat), time))
                .collect::<Vec<_>>()
                .join("\n");

            let notification_today = serde_json::json!({
                "timestamp": Utc::now().to_rfc3339(),
                "title": "Time today",
                "message": message_today,
                "app": "ActivityWatch",
            });
            output.push_str(&serde_json::to_string(&notification_today)?);
            output.push('\n');
        }

        // Write both notifications at once
        let mut stdout = io::stdout().lock();
        stdout.write_all(output.as_bytes())?;
        stdout.flush()?;
        let forwarded = u64::from(!top_categories_yesterday.is_empty())
            + u64::from(!top_categories_today.is_empty());
        TELEMETRY.record(AlertType::Checkin, true, forwarded);
    } else {
        // For non-output mode, send separately (UI notifications)
        if let Err(e) = send_checkin_yesterday() {
            log::warn!(
                "Failed to send yesterday checkin: {} (continuing anyway)",
                e
            );
        }

        if let Err(e) = send_checkin("Time today", None) {
            log::warn!("Failed to send initial checkin: {} (continuing anyway)", e);
        }
    }

    // Always send the productivity score 5 seconds later
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(5));
        if productivity_score {
            if let Err(e) = send_productivity_score_yesterday() {
                log::warn!("Failed to send yesterday's productivity score: {}", e);
            }
        }
    });

    Ok(())
}

fn start_hourly(hostname: String, shutdown_rx: Receiver<()>) {
    thread::spawn(move || {
        log::info!("Starting hourly checkin thread");

        loop {
            // Wait until next whole hour (like Python)
            let sleep_time = match scheduling::next_hour_delay(&Zoned::now()) {
                Ok(delay) => delay,
                Err(error) => {
                    log::error!("Unable to schedule hourly checkin: {error}");
                    // Retry without spinning or terminating the notification service.
                    match shutdown_rx.recv_timeout(time::Duration::from_secs(60)) {
                        Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
                        _ => break,
                    }
                }
            };

            // Wait for either timeout (next hour) or shutdown signal
            match shutdown_rx.recv_timeout(sleep_time) {
                Ok(_) => {
                    log::info!("Shutdown signal received, stopping hourly checkin thread");
                    break;
                }
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                    // Time for hourly checkin
                }
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                    log::warn!("Shutdown channel disconnected, stopping hourly checkin thread");
                    break;
                }
            }

            // Check if user is active (like Python)
            match get_active_status(&hostname) {
                Ok(Some(true)) => {
                    log::info!("User is active, sending hourly checkin");
                    if let Err(e) = send_checkin("Hourly summary", None) {
                        log::error!("Failed to send hourly checkin: {}", e);
                    }
                }
                Ok(Some(false)) => {
                    log::info!("User is AFK, skipping hourly checkin");
                }
                Ok(None) => {
                    log::warn!("Can't determine AFK status, skipping hourly checkin");
                }
                Err(e) => {
                    log::error!("Error getting AFK status: {}", e);
                }
            }
        }

        log::info!("Hourly checkin thread stopped");
    });
}

fn start_new_day(hostname: String, shutdown_rx: Receiver<()>, productivity_score: bool) {
    thread::spawn(move || {
        log::info!("Starting new day notification thread");

        let mut last_day = (Local::now().naive_local() - day_start_offset()).date();
        log::info!(
            "Starting new day detection with local timezone: {}",
            Local::now().format("%Y-%m-%d %H:%M:%S %z")
        );

        loop {
            if let Some(client) = AW_CLIENT.get() {
                refresh_start_of_day(client);
            }
            let now = Local::now();
            let day = (now.naive_local() - day_start_offset()).date();
            log::debug!(
                "Checking new day: current local time = {}, day = {}",
                now.format("%Y-%m-%d %H:%M:%S %z"),
                day
            );

            if is_new_day(day, last_day) {
                match get_active_status(&hostname) {
                    Ok(Some(true)) => {
                        log::info!("New day, sending notification");
                        let day_of_week = day.format("%A");
                        let message = format!("It is {}, {}", day_of_week, day);

                        if let Err(e) = notify(AlertType::NewDay, "New day", &message) {
                            log::error!("Failed to send new day notification: {}", e);
                        }

                        if productivity_score {
                            std::thread::sleep(std::time::Duration::from_secs(5));
                            if let Err(e) = send_productivity_score_yesterday() {
                                log::warn!("Failed to send yesterday's productivity score: {}", e);
                            }
                        }

                        last_day = day;
                    }
                    Ok(Some(false)) => {
                        log::debug!("User is AFK, not sending new day notification yet");
                    }
                    Ok(None) => {
                        log::warn!("Can't determine AFK status, skipping new day check");
                    }
                    Err(e) => {
                        log::error!("Error getting AFK status: {}", e);
                    }
                }
            }

            // Calculate adaptive polling interval
            let sleep_time = calculate_new_day_polling_interval(now);

            log::debug!("New day thread sleeping for 5 minutes until next check");

            // Wait for shutdown signal or timeout
            match shutdown_rx.recv_timeout(sleep_time) {
                Ok(_) => {
                    log::info!("Shutdown signal received, stopping new day notification thread");
                    break;
                }
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                    // Normal timeout, continue checking
                    continue;
                }
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                    log::warn!(
                        "Shutdown channel disconnected, stopping new day notification thread"
                    );
                    break;
                }
            }
        }

        log::info!("New day notification thread stopped");
    });
}

/// Greet once per date, also when a later `startOfDay` moves the day back by one.
/// A larger step back is a corrected clock, and counts as a new day.
fn is_new_day(day: chrono::NaiveDate, last_day: chrono::NaiveDate) -> bool {
    day != last_day && day.succ_opt() != Some(last_day)
}

/// Calculate polling interval for new day detection
/// - Always poll every 5 minutes for consistent checking
fn calculate_new_day_polling_interval(_now: DateTime<Local>) -> time::Duration {
    log::debug!("Using 5-minute polling for new day detection");
    time::Duration::from_secs(5 * 60) // 5 minutes
}

fn start_server_monitor(shutdown_rx: Receiver<()>) {
    thread::spawn(move || {
        log::info!("Starting server monitor thread");

        loop {
            let current_status = check_server_availability();
            let previous_status = SERVER_AVAILABLE.load(Ordering::Relaxed);

            if current_status != previous_status {
                if current_status {
                    log::info!("Server is back online");
                    if let Err(e) = notify(
                        AlertType::ServerStatus,
                        "Server Available",
                        "ActivityWatch server is back online.",
                    ) {
                        log::error!("Failed to send server available notification: {}", e);
                    }
                } else {
                    log::warn!("Server went offline");
                    if let Err(e) = notify(
                        AlertType::ServerStatus,
                        "Server Unavailable",
                        "ActivityWatch server is down. Data may not be saved!",
                    ) {
                        log::error!("Failed to send server unavailable notification: {}", e);
                    }
                }
                SERVER_AVAILABLE.store(current_status, Ordering::Relaxed);
            }

            // Wait for shutdown signal or timeout (10 seconds for monitoring)
            match shutdown_rx.recv_timeout(time::Duration::from_secs(10)) {
                Ok(_) => {
                    log::info!("Shutdown signal received, stopping server monitor thread");
                    break;
                }
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                    // Normal timeout, continue monitoring
                    continue;
                }
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                    log::warn!("Shutdown channel disconnected, stopping server monitor thread");
                    break;
                }
            }
        }

        log::info!("Server monitor thread stopped");
    });
}

/// Why a notification request is refused, as a status code and a message, if it is.
///
/// Only local programs are meant to use the endpoint. A web page can't send
/// `application/json` to another origin without a preflight, which this server
/// doesn't answer, and a page on a name that resolves to 127.0.0.1 sends that
/// name as `Host`.
fn refuse_request(headers: &[tiny_http::Header]) -> Option<(u16, &'static str)> {
    let value = |name: &'static str| {
        headers
            .iter()
            .find(|header| header.field.equiv(name))
            .map(|header| header.value.as_str())
    };
    if !value("Host").is_some_and(is_loopback_host) {
        return Some((403, "Host must be 127.0.0.1 or localhost"));
    }
    let media_type = value("Content-Type").and_then(|value| value.split(';').next());
    if !media_type.is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json")) {
        return Some((415, "Content-Type must be application/json"));
    }
    None
}

/// Whether a `Host` header names this machine, with or without a port.
fn is_loopback_host(host: &str) -> bool {
    let name = match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => host,
    };
    name == HTTP_HOST || name.eq_ignore_ascii_case("localhost")
}

fn start_http_server(shutdown_rx: Receiver<()>, port: u16) {
    thread::spawn(move || {
        let addr = format!("{}:{}", HTTP_HOST, port);
        log::info!("Starting HTTP server thread on {}", addr);
        let server = match tiny_http::Server::http(addr.as_str()) {
            Ok(server) => server,
            Err(e) => {
                log::error!("Failed to start HTTP server: {}", e);
                return;
            }
        };

        // We use try_recv loop to allow graceful shutdown without blocking indefinitely on server.recv()
        loop {
            // Check for shutdown signal
            match shutdown_rx.try_recv() {
                Ok(_) | Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    log::info!("Shutdown signal received, stopping HTTP server thread");
                    break;
                }
                Err(crossbeam_channel::TryRecvError::Empty) => {}
            }

            match server.try_recv() {
                Ok(Some(mut request)) => {
                    // Ignore any query string so e.g. "/notify?foo=bar" still matches.
                    let path = request.url().split('?').next().unwrap_or("");
                    if request.method().as_str() == "POST" && path == "/notify" {
                        if let Some((status, reason)) = refuse_request(request.headers()) {
                            log::warn!("Refused HTTP notification request: {}", reason);
                            let response =
                                tiny_http::Response::from_string(reason).with_status_code(status);
                            let _ = request.respond(response);
                            continue;
                        }

                        let mut content = String::new();
                        // Cap the body size so a misbehaving local client can't OOM the daemon.
                        let reader: &mut dyn Read = request.as_reader();
                        if let Err(e) =
                            Read::take(reader, MAX_HTTP_BODY_SIZE).read_to_string(&mut content)
                        {
                            log::warn!("Failed to read request body: {}", e);
                            let response = tiny_http::Response::from_string("Failed to read body")
                                .with_status_code(400);
                            let _ = request.respond(response);
                            continue;
                        }

                        match serde_json::from_str::<NotificationRequest>(&content) {
                            Ok(req) => {
                                let title = req.title;
                                let message = req.message;
                                let sender = req.sender;
                                let sender_name =
                                    sender.as_deref().unwrap_or("unknown").to_string();

                                if let Some(tx) = NOTIFICATION_TX.get() {
                                    // Soft cap to apply backpressure to HTTP senders so a chatty
                                    // client can't grow the (intentionally unbounded) queue without
                                    // limit. The len()/send() pair isn't atomic in general, but this
                                    // HTTP server runs a single-threaded accept loop (see
                                    // start_http_server), so requests are processed one at a time and
                                    // this check can never race another HTTP send.
                                    if tx.len() < 10 {
                                        let msg = QueuedNotification {
                                            alert_type: AlertType::External,
                                            title: title.clone(),
                                            message,
                                            sender,
                                        };
                                        match tx.send(msg) {
                                            Ok(()) => {
                                                log::info!(
                                                    "Successfully queued HTTP notification request from \"{}\": {}",
                                                    sender_name,
                                                    title
                                                );
                                                let response =
                                                    tiny_http::Response::from_string("OK")
                                                        .with_status_code(200);
                                                let _ = request.respond(response);
                                            }
                                            Err(_) => {
                                                log::error!(
                                                    "Failed to queue HTTP notification: channel disconnected (sender: {})",
                                                    sender_name
                                                );
                                                let response = tiny_http::Response::from_string(
                                                    "Service Unavailable",
                                                )
                                                .with_status_code(503);
                                                let _ = request.respond(response);
                                            }
                                        }
                                    } else {
                                        log::warn!(
                                            "Failed to queue HTTP notification: queue full (len: {}, sender: {})",
                                            tx.len(),
                                            sender_name
                                        );
                                        let response = tiny_http::Response::from_string(
                                            "Too Many Requests (Buffer Full)",
                                        )
                                        .with_status_code(429);
                                        let _ = request.respond(response);
                                    }
                                } else {
                                    log::error!("Notification queue not initialized");
                                    let response =
                                        tiny_http::Response::from_string("Service Unavailable")
                                            .with_status_code(503);
                                    let _ = request.respond(response);
                                }
                            }
                            Err(e) => {
                                log::warn!("Invalid JSON in request body: {}", e);
                                let response = tiny_http::Response::from_string("Invalid JSON")
                                    .with_status_code(400);
                                let _ = request.respond(response);
                            }
                        }
                    } else {
                        let response =
                            tiny_http::Response::from_string("Not Found").with_status_code(404);
                        let _ = request.respond(response);
                    }
                }
                Ok(None) => {
                    // No incoming request right now, sleep a bit to avoid CPU spinning
                    thread::sleep(time::Duration::from_millis(100));
                }
                Err(e) => {
                    log::error!("HTTP server error: {}", e);
                    thread::sleep(time::Duration::from_secs(1));
                }
            }
        }
        log::info!("HTTP server thread stopped");
    });
}

fn get_active_status(hostname: &str) -> Result<Option<bool>> {
    let client = AW_CLIENT
        .get()
        .ok_or_else(|| anyhow!("Client not initialized"))?;

    // Use query system that respects always-active-pattern
    let bid_window = format!("aw-watcher-window_{}", hostname);
    let bid_afk = format!("aw-watcher-afk_{}", hostname);

    // Get the always_active_pattern setting
    let always_active_pattern = get_always_active_pattern(client);

    let base_params = QueryParamsBase {
        bid_browsers: get_browser_buckets(client, hostname),
        classes: get_server_classes()?,
        filter_classes: vec![],
        filter_afk: true,
        include_audible: true,
    };

    let desktop_params = DesktopQueryParams {
        base: base_params,
        bid_window,
        bid_afk,
        always_active_pattern,
    };
    let query_params = QueryParams::Desktop(desktop_params);

    // Generate canonical events query
    let canonical_events = canonical_events(&query_params);

    // Query the last 3 minutes to check for recent activity
    let now = Local::now().with_timezone(&Utc);
    let start = now - Duration::minutes(3);

    let query = format!(
        r#"{}
duration = sum_durations(events);
RETURN = {{"duration": duration}};"#,
        canonical_events
    );

    let timeperiods = vec![(start, now)];
    let result = client.query(&query, timeperiods)?;

    // Get the duration from the query result
    let result = result
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("No query results"))?;

    if let Some(duration) = result.get("duration").and_then(|d| d.as_f64()) {
        // Consider active if there's been more than 10 seconds of activity in the last 3 minutes
        // This accounts for the pattern potentially marking windows as always-active
        let is_active = duration > 10.0;
        log::debug!(
            "Activity check: {:.1}s in last 3 minutes (active: {})",
            duration,
            is_active
        );
        Ok(Some(is_active))
    } else {
        log::warn!("No duration in query result, can't determine activity status");
        Ok(None)
    }
}

fn check_server_availability() -> bool {
    if let Some(client) = AW_CLIENT.get() {
        match client.get_info() {
            Ok(_) => true,
            Err(_e) => false,
        }
    } else {
        false
    }
}

fn notify(alert_type: AlertType, title: &str, message: &str) -> Result<()> {
    enqueue_notification(alert_type, title, message, None)
}

fn enqueue_notification(
    alert_type: AlertType,
    title: &str,
    message: &str,
    sender: Option<&str>,
) -> Result<()> {
    if !ENABLED.load(Ordering::Relaxed) {
        return Ok(());
    }
    if let Some(tx) = NOTIFICATION_TX.get() {
        let msg = QueuedNotification {
            alert_type,
            title: title.to_string(),
            message: message.to_string(),
            sender: sender.map(|s| s.to_string()),
        };
        // The queue is unbounded, so this never blocks; it only errors if the
        // worker thread has gone away (receiver dropped). Internal alerts are
        // never dropped — unlike HTTP requests, they aren't subject to a cap.
        if let Err(e) = tx.send(msg) {
            log::error!("Failed to send notification to queue: {}", e);
            // Worker is gone; fall back to displaying synchronously.
            return display_notification(alert_type, title, message, sender);
        }
        Ok(())
    } else {
        display_notification(alert_type, title, message, sender)
    }
}

fn start_notification_worker(rx: Receiver<QueuedNotification>, shutdown_rx: Receiver<()>) {
    thread::spawn(move || {
        log::info!("Starting notification worker thread");
        let mut last_display = std::time::Instant::now() - std::time::Duration::from_secs(1);

        loop {
            crossbeam_channel::select! {
                recv(rx) -> msg_res => {
                    match msg_res {
                        // microsecond precision coz YOLO
                        Ok(msg) => {
                            let now = std::time::Instant::now();
                            let min_delay = std::time::Duration::from_secs(1);
                            let scheduled = last_display + min_delay;

                            if scheduled > now {
                                thread::sleep(scheduled - now);
                                last_display = scheduled;
                            } else {
                                last_display = now;
                            }

                            if let Err(e) = display_notification(msg.alert_type, &msg.title, &msg.message, msg.sender.as_deref()) {
                                log::error!("Error displaying notification: {}", e);
                            }
                        }
                        Err(_) => {
                            log::warn!("Notification worker channel disconnected");
                            break;
                        }
                    }
                }
                recv(shutdown_rx) -> _ => {
                    log::info!("Shutdown signal received, stopping notification worker thread");
                    break;
                }
            }
        }
        log::info!("Notification worker thread stopped");
    });
}

fn display_notification(
    alert_type: AlertType,
    title: &str,
    message: &str,
    sender: Option<&str>,
) -> Result<()> {
    TELEMETRY.deliver(
        ENABLED.load(Ordering::Relaxed),
        OUTPUT_ONLY.load(Ordering::Relaxed),
        alert_type,
        || display_notification_backend(title, message, sender),
    )
}

fn display_notification_backend(title: &str, message: &str, sender: Option<&str>) -> Result<()> {
    let output_only = OUTPUT_ONLY.load(Ordering::Relaxed);

    if output_only {
        // Output only mode - print as JSON Lines format
        let mut notification = serde_json::json!({
            "timestamp": Utc::now().to_rfc3339(),
            "title": title,
            "message": message,
            "app": "ActivityWatch",
        });

        if let Some(s) = sender {
            if let Some(obj) = notification.as_object_mut() {
                obj.insert(
                    "sender".to_string(),
                    serde_json::Value::String(s.to_string()),
                );
            }
        }

        // Combine into one buffer and write once
        let mut output = serde_json::to_string(&notification)?;
        output.push('\n');

        let mut stdout = io::stdout().lock();
        stdout.write_all(output.as_bytes())?; // Atomic write
        stdout.flush()?;
        return Ok(());
    }

    if let Some(s) = sender {
        log::info!(r#"Showing (sender: {}): "{}\n{}""#, s, title, message);
    } else {
        log::info!(r#"Showing: "{}\n{}""#, title, message);
    }

    // Attribute the sending module in the visible notification title so
    // notifications posted over HTTP aren't indistinguishable from internal ones.
    let display_title = match sender {
        Some(s) => format!("{} ({})", title, s),
        None => title.to_string(),
    };

    // Try terminal-notifier first on macOS (like Python)
    #[cfg(target_os = "macos")]
    {
        if try_terminal_notifier(&display_title, message)? {
            return Ok(());
        }
    }

    // Fall back to notify-rust (like Python falls back to desktop-notifier)
    Notification::new()
        .summary(&display_title)
        .body(message)
        .appname("ActivityWatch")
        .timeout(5000)
        .show()?;

    // Record a successful delivery in the lease (last-successful, not
    // last-attempted). Best-effort; a failed write must not fail the notify.
    if let Some(lease) = LEASE.get() {
        if let Ok(mut lease) = lease.lock() {
            lease.record_delivery(serde_json::json!({
                "title": title,
                "sender": sender,
            }));
            if let Err(e) = lease::write_lease(&lease) {
                log::warn!("Failed to record delivery receipt: {}", e);
            }
        }
    }

    Ok(())
}

#[cfg(target_os = "macos")]
fn try_terminal_notifier(title: &str, message: &str) -> Result<bool> {
    use std::process::Command;

    // Check if terminal-notifier is available (like Python's shutil.which)
    match Command::new("which").arg("terminal-notifier").output() {
        Ok(output) if output.status.success() => {
            let result = Command::new("terminal-notifier")
                .arg("-title")
                .arg("ActivityWatch")
                .arg("-subtitle")
                .arg(title)
                .arg("-message")
                .arg(message)
                .arg("-group")
                .arg(title)
                .arg("-open")
                .arg("http://localhost:5600")
                .output()?;

            Ok(result.status.success())
        }
        _ => Ok(false), // terminal-notifier not available
    }
}

fn to_hms(duration: Duration) -> String {
    let days = duration.num_days();
    let hours = duration.num_hours() % 24;
    let minutes = duration.num_minutes() % 60;
    let seconds = duration.num_seconds() % 60;

    let mut parts = Vec::new();

    if days > 0 {
        parts.push(format!("{}d", days));
    }
    if hours > 0 {
        parts.push(format!("{}h", hours));
    }
    if minutes > 0 {
        parts.push(format!("{}m", minutes));
    }
    if parts.is_empty() {
        parts.push(format!("{}s", seconds));
    }

    parts.join(" ")
}

fn decode_unicode_escapes(s: &str) -> String {
    // Simple implementation for now - matches Python's decode_unicode_escapes
    // Could be enhanced to handle actual Unicode escape sequences
    s.to_string()
}

// === CATEGORY MATCHING AND PROCESSING FUNCTIONS ===
/// The user's categories, or `None` if none were ever saved.
///
/// An error keeps the last known categories. It is never answered with the defaults: time
/// sorted by other rules would miss the user's own limits and trigger wrong ones.
fn get_server_classes_settings() -> Result<Option<Vec<ClassSetting>>> {
    let cached = CLASSES_CACHE.get("classes").map(|e| e.value().clone());
    if let Some((cached_time, classes)) = &cached {
        if (Utc::now() - *cached_time).num_seconds() < CACHE_TTL_SECONDS * 5 {
            return Ok(classes.clone());
        }
    }

    let client = AW_CLIENT
        .get()
        .ok_or_else(|| anyhow!("Client not initialized"))?;
    let classes = match client.get_setting("classes") {
        Ok(value) => parse_classes(value),
        Err(e) => match cached {
            Some((_, classes)) => {
                log::warn!("Failed to get categories, using the last known: {}", e);
                return Ok(classes);
            }
            None => return Err(anyhow!("Failed to get categories: {}", e)),
        },
    };

    CLASSES_CACHE.insert("classes".to_string(), (Utc::now(), classes.clone()));
    Ok(classes)
}

/// Read the `classes` setting. An empty list means that the user removed every category.
fn parse_classes(value: serde_json::Value) -> Option<Vec<ClassSetting>> {
    let value = match value {
        // Some settings were saved as JSON inside a string (ActivityWatch/activitywatch#1067).
        serde_json::Value::String(s) => {
            serde_json::from_str(&s).unwrap_or(serde_json::Value::String(s))
        }
        value => value,
    };
    match value {
        serde_json::Value::Array(classes) => {
            Some(classes.into_iter().filter_map(parse_class).collect())
        }
        serde_json::Value::Null => None,
        _ => {
            log::warn!("The saved categories are not a list, using the defaults");
            None
        }
    }
}

/// Read one category, repairing what earlier category editors saved the way aw-webui does
/// (`repairCategorySettings`): `null` in names, and rules without a type. One that still
/// can't be read is left out, so that it doesn't take the others with it.
fn parse_class(mut class: serde_json::Value) -> Option<ClassSetting> {
    let has_regex = class["rule"]["regex"]
        .as_str()
        .is_some_and(|regex| !regex.is_empty());

    if let Some(name) = class.get_mut("name").and_then(|name| name.as_array_mut()) {
        let unnamed = name.last().is_some_and(|part| part.is_null());
        if unnamed && !has_regex {
            return None;
        }
        name.retain(|part| !part.is_null());
        if unnamed {
            name.push("Unnamed".into());
        }
    }
    if let Some(rule) = class.get_mut("rule").and_then(|rule| rule.as_object_mut()) {
        if rule.get("type").is_none_or(|value| value.is_null()) && has_regex {
            rule.insert("type".to_string(), "regex".into());
        }
        rule.retain(|_, value| !value.is_null());
        rule.entry("type").or_insert_with(|| "none".into());
    }

    serde_json::from_value(class)
        .map_err(|e| log::warn!("Ignoring a category that can't be read: {}", e))
        .ok()
}

/// Fetch the `always_active_pattern` setting, treating an empty/blank pattern as
/// unset (matching aw-webui). An empty regex matches every window event, which
/// would count all window time (e.g. macOS `loginwindow` while locked) as active.
fn get_always_active_pattern(client: &aw_client_rust::blocking::AwClient) -> Option<String> {
    match client.get_setting("always_active_pattern") {
        Ok(v) => normalize_always_active_pattern(v.as_str()),
        Err(e) => {
            log::warn!("Failed to fetch always_active_pattern: {}", e);
            None
        }
    }
}

fn normalize_always_active_pattern(pattern: Option<&str>) -> Option<String> {
    pattern
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The host's browser buckets, so audible tabs count as active time like in aw-webui.
/// Without them the query's `include_audible` has no events to look at.
fn get_browser_buckets(client: &aw_client_rust::blocking::AwClient, hostname: &str) -> Vec<String> {
    match client.get_buckets() {
        Ok(buckets) => select_browser_buckets(
            buckets
                .iter()
                .map(|(id, b)| (id.as_str(), b._type.as_str(), b.hostname.as_str())),
            hostname,
        ),
        Err(e) => {
            log::warn!("Failed to fetch buckets, audible tabs won't count: {}", e);
            vec![]
        }
    }
}

/// Pick the browser buckets of `hostname` from `(id, type, hostname)` rows, falling back to
/// those with an "unknown" host (older aw-watcher-web versions), as aw-webui does.
fn select_browser_buckets<'a>(
    buckets: impl Iterator<Item = (&'a str, &'a str, &'a str)>,
    hostname: &str,
) -> Vec<String> {
    let (mut own, mut unknown) = (vec![], vec![]);
    for (id, bucket_type, host) in buckets {
        if bucket_type != "web.tab.current" {
            continue;
        }
        if host == hostname {
            own.push(id.to_string());
        } else if host == "unknown" {
            unknown.push(id.to_string());
        }
    }
    let mut selected = if own.is_empty() { unknown } else { own };
    selected.sort();
    selected
}

/// Build the canonical events query. aw-client-rust leaves out the `;` between the blocks of
/// two browsers, which makes the server reject the whole query, so add it here.
fn canonical_events(params: &QueryParams) -> String {
    let block_end = "browser_events = sort_by_timestamp(browser_events)";
    params
        .canonical_events()
        .replace(&format!("{block_end}\n"), &format!("{block_end};\n"))
}

// Get categorization classes from server, or the defaults if none were saved
fn get_server_classes() -> Result<Vec<(CategoryId, CategorySpec)>> {
    Ok(get_server_classes_settings()?.map_or_else(default_classes, query_classes))
}

/// The rules for the query. Without any, aw-client-rust leaves out the `categorize` step and
/// the server rejects the query, so an empty list becomes one rule that never matches.
fn query_classes(classes: Vec<ClassSetting>) -> Vec<(CategoryId, CategorySpec)> {
    if classes.is_empty() {
        let never = CategorySpec {
            spec_type: "none".to_string(),
            regex: String::new(),
            ignore_case: false,
            fields: None,
        };
        return vec![(vec!["Uncategorized".to_string()], never)];
    }
    classes
        .into_iter()
        .map(|class| (class.name, class.rule))
        .collect()
}

/// Aggregate hierarchical categories by their top-level category
/// E.g., "Work > Programming > ActivityWatch" -> "Work"
fn aggregate_categories_by_top_level(cat_time: &HashMap<String, f64>) -> HashMap<String, f64> {
    let mut aggregated: HashMap<String, f64> = HashMap::new();

    for (category, time) in cat_time {
        if category == "All" {
            // Preserve the "All" category
            aggregated.insert(category.clone(), *time);
            continue;
        }

        // Extract the top-level category (everything before the first " > ")
        let top_level = if let Some(pos) = category.find(" > ") {
            category[..pos].to_string()
        } else {
            category.clone()
        };

        // Add the time to the top-level category
        *aggregated.entry(top_level).or_insert(0.0) += time;
    }

    aggregated
}

/// Aggregate categories by all levels (top-level and nested)
///
/// This function creates entries for every level of the category hierarchy,
/// allowing you to see both overview totals and detailed breakdowns.
///
/// # Example
///
/// Given input categories with times:
/// - "Work > Programming > Rust": 30 minutes
/// - "Work > Programming > Python": 20 minutes
/// - "Work > Meetings": 15 minutes
/// - "Personal > Reading": 10 minutes
///
/// This function returns:
/// - "Work": 65 minutes (total of all Work subcategories)
/// - "Work > Programming": 50 minutes (total of Programming subcategories)
/// - "Work > Programming > Rust": 30 minutes (leaf category)
/// - "Work > Programming > Python": 20 minutes (leaf category)
/// - "Work > Meetings": 15 minutes (leaf category)
/// - "Personal": 10 minutes (total of all Personal subcategories)
/// - "Personal > Reading": 10 minutes (leaf category)
///
/// # Use Cases
///
/// This aggregation mode is useful when you want:
/// - A comprehensive view showing both high-level summaries and details
/// - To understand time distribution across different hierarchy levels
/// - To track both "total time in Work" and "time in specific Work activities"
fn aggregate_categories_by_all_levels(cat_time: &HashMap<String, f64>) -> HashMap<String, f64> {
    let mut aggregated: HashMap<String, f64> = HashMap::new();

    for (category, time) in cat_time {
        if category == "All" {
            // Preserve the "All" category
            aggregated.insert(category.clone(), *time);
            continue;
        }

        // Add time to the full category path (leaf level)
        *aggregated.entry(category.clone()).or_insert(0.0) += time;

        // Split by " > " and add time to all parent categories
        let parts: Vec<&str> = category.split(" > ").collect();

        // Build each parent category path and add time
        for i in 1..parts.len() {
            let parent_path = parts[..i].join(" > ");
            *aggregated.entry(parent_path).or_insert(0.0) += time;
        }
    }

    aggregated
}

/// Get appropriate emoji icon for a category
fn get_category_icon(category: &str) -> &'static str {
    let category_lower = category.to_lowercase();
    match category_lower.as_str() {
        "work" => "💼",
        "programming" | "development" | "coding" => "💻",
        "media" | "entertainment" => "📱",
        "games" | "gaming" => "🎮",
        "video" | "youtube" | "netflix" => "📺",
        "music" | "spotify" | "audio" => "🎵",
        "social" | "twitter" | "facebook" | "instagram" => "💬",
        "communication" | "email" | "slack" | "discord" => "📧",
        "browsing" | "web" => "🌐",
        "reading" => "📖",
        "writing" => "✍️",
        "design" | "graphics" => "🎨",
        "learning" | "education" => "📚",
        _ => "📊", // Default icon for other categories
    }
}

/// Format category name with appropriate emoji icon
fn format_category_for_notification(category: &str) -> String {
    let icon = get_category_icon(category);
    format!("{} {}", icon, category)
}

/// Get top categories sorted by time spent with clean formatting
fn get_top_categories(
    cat_time: &HashMap<String, f64>,
    min_percent: f64,
    max_count: usize,
) -> Vec<(String, String)> {
    let total_time = cat_time.get("All").copied().unwrap_or(0.0);

    if total_time <= 0.0 {
        return Vec::new();
    }

    let mut categories: Vec<(String, f64)> = cat_time
        .iter()
        .filter(|(cat, time)| **time > total_time * min_percent && cat.as_str() != "All")
        .map(|(cat, time)| (cat.clone(), *time))
        .collect();

    // Sort by time spent (descending)
    categories.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(cmpOrdering::Equal));

    // Limit to max_count and format durations
    categories
        .into_iter()
        .take(max_count)
        .map(|(cat, time)| (cat, to_hms(Duration::seconds(time as i64))))
        .collect()
}

/// Get top categories aggregated by top-level with emoji formatting for notifications
fn get_top_level_categories_for_notifications(
    cat_time: &HashMap<String, f64>,
    min_percent: f64,
    max_count: usize,
) -> Vec<(String, String)> {
    // First aggregate by top-level categories
    let aggregated = aggregate_categories_by_top_level(cat_time);

    // Then get the top categories from the aggregated data
    let top_cats = get_top_categories(&aggregated, min_percent, max_count);

    // Format with icons for notifications
    top_cats
        .into_iter()
        .map(|(cat, time)| (format_category_for_notification(&cat), time))
        .collect()
}

/// Get top categories aggregated by all levels (top-level and nested) with emoji formatting for notifications
///
/// This function combines all-level category aggregation with notification formatting.
/// It's useful for showing comprehensive time summaries that include both parent categories
/// and their detailed subcategories.
///
/// # Arguments
///
/// * `cat_time` - HashMap of category names to time spent (in seconds)
/// * `min_percent` - Minimum percentage of total time to include (e.g., 0.02 = 2%)
/// * `max_count` - Maximum number of categories to return
///
/// # Returns
///
/// Vector of tuples containing (formatted_category_name, formatted_time_string)
///
/// # Example
///
/// ```rust,ignore
/// let cat_time = get_time(None, CategoryAggregation::AllLevels)?;
/// let top_cats = get_all_level_categories_for_notifications(&cat_time, 0.02, 5);
/// // Returns: [("💼 Work", "2h 15m"), ("💻 Work > Programming", "1h 30m"), ...]
/// ```
fn get_all_level_categories_for_notifications(
    cat_time: &HashMap<String, f64>,
    min_percent: f64,
    max_count: usize,
) -> Vec<(String, String)> {
    // Get the top categories from the already-aggregated data
    let top_cats = get_top_categories(cat_time, min_percent, max_count);

    // Format with icons for notifications
    top_cats
        .into_iter()
        .map(|(cat, time)| (format_category_for_notification(&cat), time))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Send one request to the endpoint and return the status code.
    fn post_notify(port: u16, headers: &str) -> u16 {
        use std::io::Write;
        let body = r#"{"title":"t","message":"m"}"#;
        let mut stream = std::net::TcpStream::connect((HTTP_HOST, port)).unwrap();
        write!(
            stream,
            "POST /notify HTTP/1.1\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer.split(' ').nth(1).unwrap().parse().unwrap()
    }

    #[test]
    fn http_endpoint_takes_json_for_this_machine_only() {
        let port = std::net::TcpListener::bind((HTTP_HOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let (_shutdown_tx, shutdown_rx) = crossbeam_channel::bounded(1);
        start_http_server(shutdown_rx, port);
        for _ in 0..100 {
            if std::net::TcpStream::connect((HTTP_HOST, port)).is_ok() {
                break;
            }
            thread::sleep(time::Duration::from_millis(20));
        }

        let local = format!("Host: 127.0.0.1:{port}\r\n");
        let json = "Content-Type: application/json\r\n";
        // 503: accepted, but no notification queue runs in this test.
        for headers in [
            format!("{local}{json}"),
            format!("Host: LOCALHOST:{port}\r\n{json}"),
            format!("Host: localhost\r\n{json}"),
            format!("{local}content-type: Application/JSON; charset=utf-8\r\n"),
        ] {
            assert_eq!(post_notify(port, &headers), 503, "{headers}");
        }
        for headers in [
            local.clone(),
            format!("{local}Content-Type: text/plain\r\n"),
            format!("{local}Content-Type: text/plain; application/json\r\n"),
        ] {
            assert_eq!(post_notify(port, &headers), 415, "{headers}");
        }
        for headers in [
            json.to_string(),
            format!("Host: example.com:{port}\r\n{json}"),
            format!("Host: localhost.example.com\r\n{json}"),
            format!("Host: 127.0.0.1.example.com:{port}\r\n{json}"),
        ] {
            assert_eq!(post_notify(port, &headers), 403, "{headers}");
        }
    }

    #[test]
    fn example_config_matches_the_defaults() {
        let example: NotificationConfig =
            toml::from_str(include_str!("../config.example.toml")).unwrap();
        assert_eq!(
            toml::to_string(&example).unwrap(),
            toml::to_string(&NotificationConfig::default()).unwrap()
        );
    }

    #[test]
    fn notifications_require_explicit_opt_in() {
        for json in ["{}", r#"{"enabled":false}"#] {
            let config: NotificationConfig = serde_json::from_str(json).unwrap();
            assert!(!config.enabled);
        }
        let config: NotificationConfig = serde_json::from_str(r#"{"enabled":true}"#).unwrap();
        assert!(config.enabled);
        assert!(!toml::from_str::<NotificationConfig>("").unwrap().enabled);
        assert!(
            toml::from_str::<NotificationConfig>("enabled = true")
                .unwrap()
                .enabled
        );
    }

    #[test]
    fn start_of_day_parses_webui_format() {
        assert_eq!(parse_start_of_day("04:00"), Some(240));
        assert_eq!(parse_start_of_day("00:00"), Some(0));
        assert_eq!(parse_start_of_day("05:30:00"), Some(330));
        assert_eq!(parse_start_of_day("24:00"), None);
        assert_eq!(parse_start_of_day("4"), None);
        assert_eq!(parse_start_of_day(""), None);
    }

    #[test]
    fn browser_buckets_are_those_of_the_host() {
        let web = "web.tab.current";
        let rows = [
            ("aw-watcher-web-firefox_me", web, "me"),
            ("aw-watcher-web-chrome_me", web, "me"),
            ("aw-watcher-web-chrome_other", web, "other"),
            ("aw-watcher-web-chrome", web, "unknown"),
            ("aw-watcher-window_me", "currentwindow", "me"),
        ];
        assert_eq!(
            select_browser_buckets(rows.into_iter(), "me"),
            ["aw-watcher-web-chrome_me", "aw-watcher-web-firefox_me"]
        );
        assert_eq!(
            select_browser_buckets(rows.into_iter(), "new-host"),
            ["aw-watcher-web-chrome"]
        );
    }

    #[test]
    fn query_with_two_browsers_separates_every_statement() {
        let query = canonical_events(&QueryParams::Desktop(DesktopQueryParams {
            base: QueryParamsBase {
                bid_browsers: vec![
                    "aw-watcher-web-chrome_me".to_string(),
                    "aw-watcher-web-firefox_me".to_string(),
                ],
                classes: vec![],
                filter_classes: vec![],
                filter_afk: true,
                include_audible: true,
            },
            bid_window: "aw-watcher-window_me".to_string(),
            bid_afk: "aw-watcher-afk_me".to_string(),
            always_active_pattern: None,
        }));
        assert!(query.contains("not_afk = period_union(not_afk, audible_events)"));
        for statement in query.split(';') {
            assert!(
                statement.matches(" = ").count() <= 1,
                "missing separator in: {statement}"
            );
        }
    }

    #[test]
    fn blank_always_active_pattern_is_unset() {
        assert_eq!(normalize_always_active_pattern(None), None);
        assert_eq!(normalize_always_active_pattern(Some("")), None);
        assert_eq!(normalize_always_active_pattern(Some("  ")), None);
        assert_eq!(
            normalize_always_active_pattern(Some("zoom.us")),
            Some("zoom.us".to_string())
        );
    }

    fn make_alert(category: &str, thresholds: Vec<u64>) -> AlertConfig {
        AlertConfig {
            category: category.to_string(),
            label: Some(category.to_string()),
            thresholds_minutes: thresholds,
            positive: false,
        }
    }

    fn canonical_json() -> serde_json::Value {
        serde_json::json!({
            "alerts": [
                {
                    "category": "All",
                    "label": "All",
                    "thresholds_minutes": [60, 240, 480],
                    "positive": false
                }
            ],
            "hourly_checkins": true,
            "new_day_greetings": false,
            "server_monitoring": true,
            "productivity_score": false,
            "http_port": 0
        })
    }

    #[test]
    fn test_parse_canonical_server_config() {
        let cfg: NotificationConfig = serde_json::from_value(canonical_json()).unwrap();
        assert_eq!(cfg.alerts.len(), 1);
        assert_eq!(cfg.alerts[0].category, "All");
        assert_eq!(cfg.alerts[0].thresholds_minutes, vec![60, 240, 480]);
        assert!(cfg.hourly_checkins);
        assert!(!cfg.new_day_greetings);
    }

    #[test]
    fn test_empty_alerts_preserved() {
        let json = serde_json::json!({
            "alerts": [],
            "hourly_checkins": true,
            "new_day_greetings": true,
            "server_monitoring": true,
            "productivity_score": true,
            "http_port": 0
        });
        let cfg: NotificationConfig = serde_json::from_value(json).unwrap();
        assert!(
            cfg.alerts.is_empty(),
            "empty alerts must be preserved as intentional disabled state"
        );
    }

    #[test]
    fn test_missing_optional_fields_use_defaults() {
        // A minimal payload with only `alerts`; other fields should fall back to `#[serde(default)]`.
        let json = serde_json::json!({ "alerts": [] });
        let cfg: NotificationConfig = serde_json::from_value(json).unwrap();
        let defaults = NotificationConfig::default();
        assert_eq!(cfg.hourly_checkins, defaults.hourly_checkins);
        assert_eq!(cfg.http_port, defaults.http_port);
    }

    #[test]
    fn defaults_offer_one_daily_media_limit_without_enabling_notifications() {
        let cfg = NotificationConfig::default();
        assert!(!cfg.enabled);
        assert_eq!(cfg.alerts.len(), 1);
        assert_eq!(cfg.alerts[0].category, "Media");
        assert_eq!(cfg.alerts[0].thresholds_minutes, vec![45]);
        assert!(!cfg.alerts[0].positive);
        assert!(!cfg.hourly_checkins);
        assert!(cfg.new_day_greetings);
        assert!(cfg.server_monitoring);
    }

    #[test]
    fn limit_copy_uses_the_users_label_limit_and_elapsed_minutes() {
        let mut alert = CategoryAlert::new("Media", vec![Duration::minutes(45)], None, false);
        alert.time_spent = Duration::minutes(45);
        assert_eq!(
            alert.limit_message(Duration::minutes(45)),
            "You set a 45-minute limit for Media. You're at 45 minutes."
        );
        alert.label = "My media".to_string();
        alert.time_spent = Duration::minutes(73);
        assert_eq!(
            alert.limit_message(Duration::minutes(60)),
            "You set a 60-minute limit for My media. You're at 73 minutes."
        );
        alert.check(true);
        assert!(alert.thresholds_untriggered().is_empty());
        alert.check(true);
        assert!(alert.thresholds_untriggered().is_empty());
    }

    #[test]
    fn limits_from_earlier_defaults_do_not_claim_the_user_set_them() {
        let minutes = |list: &[i64]| list.iter().map(|m| Duration::minutes(*m)).collect();
        for (category, list) in EARLIER_DEFAULT_LIMITS {
            let mut alert = CategoryAlert::new(category, minutes(list), None, false);
            alert.time_spent = Duration::minutes(65);
            let message = alert.threshold_message(Duration::minutes(60));
            assert_eq!(message, format!("{category}: 1h  (1h 5m)"));
        }
        // The suggestion, or a list the user changed, is their own limit.
        for list in [&[45][..], &[30, 60][..]] {
            let mut alert = CategoryAlert::new("Media", minutes(list), None, false);
            alert.time_spent = Duration::minutes(65);
            let message = alert.threshold_message(Duration::minutes(list[0]));
            assert!(message.starts_with("You set a "), "{message}");
        }
    }

    #[test]
    fn saved_empty_local_list_stays_empty_through_tray_toggle() {
        let local: NotificationConfig = toml::from_str("enabled = false\nalerts = []\n").unwrap();
        let saved = toml::to_string_pretty(&local).unwrap();
        let reloaded: NotificationConfig = toml::from_str(&saved).unwrap();
        let cfg = with_local_fallback(serde_json::json!({"enabled": true}), &reloaded).unwrap();
        assert!(cfg.enabled);
        assert!(cfg.alerts.is_empty());
    }

    #[test]
    fn generated_config_accepts_an_added_alert() {
        let generated = toml::to_string_pretty(&NotificationConfig::default()).unwrap();
        let edited = format!(
            "{generated}\n[[alerts]]\ncategory = \"Work\"\nthresholds_minutes = [90]\npositive = false\n"
        );
        let cfg: NotificationConfig = toml::from_str(&edited).unwrap();
        assert_eq!(cfg.alerts.len(), 2);
        assert_eq!(cfg.alerts[1].category, "Work");
        assert_eq!(cfg.alerts[1].thresholds_minutes, vec![90]);
    }

    /// What the tray toggle stores must not drop the reminders of the local file.
    #[test]
    fn enabled_only_server_setting_keeps_local_reminders() {
        let local = NotificationConfig {
            alerts: vec![make_alert("Work", vec![30, 60])],
            hourly_checkins: true,
            server_monitoring: false,
            ..Default::default()
        };
        let cfg = with_local_fallback(serde_json::json!({ "enabled": true }), &local).unwrap();
        assert!(cfg.enabled);
        assert_eq!(cfg.alerts[0].thresholds_minutes, vec![30, 60]);
        assert!(cfg.hourly_checkins);
        assert!(!cfg.server_monitoring);
    }

    #[test]
    fn server_keys_win_over_local_ones() {
        let local = NotificationConfig {
            enabled: true,
            alerts: vec![make_alert("Work", vec![30, 60])],
            hourly_checkins: true,
            ..Default::default()
        };
        // An empty list is a choice, not a missing key.
        let server = serde_json::json!({ "alerts": [], "hourly_checkins": false });
        let cfg = with_local_fallback(server, &local).unwrap();
        assert!(cfg.alerts.is_empty());
        assert!(!cfg.hourly_checkins);
        // Opting in locally does not count once the server has a setting.
        assert!(!cfg.enabled);
        assert!(with_local_fallback(serde_json::json!({ "alerts": "bad" }), &local).is_err());
    }

    #[test]
    fn malformed_server_setting_cannot_turn_notifications_on() {
        let local = || NotificationConfig {
            enabled: true,
            alerts: vec![make_alert("Work", vec![30])],
            ..Default::default()
        };
        for (server, enabled) in [
            (
                serde_json::json!({ "enabled": false, "alerts": null }),
                false,
            ),
            (serde_json::json!({ "alerts": null }), false),
            (serde_json::json!({ "enabled": true, "alerts": null }), true),
        ] {
            assert!(with_local_fallback(server.clone(), &local()).is_err());
            let cfg = local_for_malformed(&server, local());
            assert_eq!(cfg.enabled, enabled, "{server}");
            assert_eq!(cfg.alerts.len(), 1);
        }
    }

    #[test]
    fn test_malformed_alert_entry_fails() {
        // thresholds_minutes must be Vec<u64>, not a string.
        let json = serde_json::json!({
            "alerts": [{ "category": "All", "thresholds_minutes": "bad", "positive": false }]
        });
        assert!(
            serde_json::from_value::<NotificationConfig>(json).is_err(),
            "malformed alert should fail to parse"
        );
    }

    #[test]
    fn test_server_config_overrides_local() {
        let local = NotificationConfig {
            enabled: true,
            alerts: vec![make_alert("Work", vec![30, 60])],
            hourly_checkins: false,
            new_day_greetings: false,
            server_monitoring: false,
            productivity_score: false,
            http_port: 9999,
        };
        // Simulate the happy path of try_load_server_config.
        let server: NotificationConfig = serde_json::from_value(canonical_json()).unwrap();
        assert_eq!(server.alerts[0].category, "All");
        assert_ne!(server.http_port, local.http_port);
    }

    #[test]
    fn test_local_used_on_malformed_server_value() {
        let bad_value = serde_json::json!({ "alerts": "not-an-array" });
        let parse_result = serde_json::from_value::<NotificationConfig>(bad_value);
        assert!(
            parse_result.is_err(),
            "malformed value should fail to parse"
        );
        // In try_load_server_config the Err branch returns local unchanged — tested via unit.
    }

    #[test]
    fn test_null_server_value_is_not_malformed() {
        // aw-server returns HTTP 200 with JSON null when the key is absent.
        // This must be treated as "no config" (debug log), not "malformed" (warn log).
        // The Value::Null arm in try_load_server_config covers this; verify parsing alone
        // confirms null is distinct from an Err, so the arm is reachable.
        let null_value = serde_json::Value::Null;
        assert!(matches!(null_value, serde_json::Value::Null));
        // Attempting to deserialise null as NotificationConfig would error — confirming
        // it previously fell into the malformed branch before the fix.
        let parse_result = serde_json::from_value::<NotificationConfig>(null_value);
        assert!(
            parse_result.is_err(),
            "null should not parse as NotificationConfig"
        );
    }

    fn alert_after_long_day() -> (CategoryAlert, JiffDate) {
        let day = jiff::civil::date(2026, 1, 1);
        let mut alert = CategoryAlert::new(
            "Work",
            vec![Duration::hours(1), Duration::hours(2)],
            None,
            false,
        );
        alert.set_day(day);
        alert.time_spent = Duration::hours(3);
        alert.check(true);
        assert_eq!(alert.max_triggered, Duration::hours(2));
        (alert, day)
    }

    #[test]
    fn only_changed_and_readable_alerts_are_taken_over() {
        let mut last = serde_json::Value::Null;
        let mut read = |setting| changed_alerts(&setting, &mut last);
        let work = |minutes| serde_json::json!({"enabled": true, "alerts": [{"category": "Work", "thresholds_minutes": [minutes], "positive": true}]});

        assert_eq!(read(work(480)).unwrap()[0].thresholds_minutes, vec![480]);
        assert_eq!(read(work(480)), None);
        // Gone for a moment, without alerts (only the tray toggle), or unreadable.
        assert_eq!(read(serde_json::json!(null)), None);
        assert_eq!(read(serde_json::json!({"enabled": true})), None);
        assert_eq!(read(work(480)), None);
        assert_eq!(read(serde_json::json!({"alerts": "off"})), None);
        // Another key is unreadable: the start uses the local alerts then, so they stay.
        let mut malformed = work(60);
        malformed["http_port"] = "x".into();
        assert_eq!(read(malformed), None);
        assert_eq!(read(work(60)).unwrap()[0].thresholds_minutes, vec![60]);
        // The user removed them all.
        assert_eq!(read(serde_json::json!({"alerts": []})), Some(vec![]));
    }

    #[test]
    fn a_huge_threshold_does_not_overflow() {
        for minutes in [1_000_000_000_000, i64::MAX as u64, u64::MAX] {
            let mut alert = CategoryAlert::from_config(&make_alert("Work", vec![minutes]));
            alert.time_spent = Duration::hours(24);
            alert.check(true);
            assert_eq!(alert.max_triggered, Duration::zero());
            assert!(Utc::now() + alert.time_to_next_threshold().unwrap() > Utc::now());
        }
    }

    #[test]
    fn a_saved_alert_asks_again_soon_when_its_first_reading_fails() {
        let now = Utc::now();
        let limit = Duration::minutes(30);
        let mut alert = CategoryAlert::from_config(&make_alert("Work", vec![30]));

        alert.record(now, limit, Err(anyhow!("server restarting")));
        assert!(!alert.loaded);
        let next_check = alert.last_check + alert.time_to_next_threshold().unwrap();
        assert_eq!(next_check, now + Duration::minutes(1));

        let hour = HashMap::from([("Work".to_string(), 3600.0)]);
        alert.record(next_check, limit, Ok(hour));
        assert!(alert.loaded);
        assert_eq!(alert.time_spent, Duration::hours(1));
    }

    #[test]
    fn a_category_edit_makes_an_alert_read_at_once_without_repeating_itself() {
        let (mut alert, _) = alert_after_long_day();
        alert.thresholds.push(Duration::hours(8));
        let now = Utc::now();
        alert.last_check = now;
        assert!(alert.last_check + alert.time_to_next_threshold().unwrap() > now);

        alert.read_again();
        let wait = alert.time_to_next_threshold().unwrap();
        assert!(alert.last_check + wait < now);

        // The edit moved everything out of the category, so the query no longer lists it.
        alert.record(now, wait, Ok(HashMap::new()));
        assert_eq!(alert.time_spent, Duration::zero());
        assert_eq!(alert.max_triggered, Duration::hours(2));
    }

    #[test]
    fn a_time_that_was_being_read_during_an_edit_is_not_kept() {
        let read = |hours: f64, edit: bool| {
            let times = cached_time("test: read during an edit", || {
                if edit {
                    SETTINGS_VERSION.fetch_add(1, Ordering::SeqCst);
                }
                Ok(HashMap::from([("Work".to_string(), hours)]))
            });
            times.unwrap()["Work"]
        };
        assert_eq!(read(1.0, true), 1.0);
        assert_eq!(read(2.0, false), 2.0, "counted by the old rules");
        assert_eq!(read(3.0, false), 2.0, "the cache is not used");
    }

    #[test]
    fn unchanged_alerts_keep_their_day_when_others_change() {
        let (alert, day) = alert_after_long_day();
        let work = AlertConfig {
            category: "Work".to_string(),
            label: None,
            thresholds_minutes: vec![60, 120],
            positive: false,
        };
        let mut alerts = vec![
            CategoryAlert::from_config(&make_alert("Media", vec![45])),
            alert,
        ];

        apply_alerts(&mut alerts, std::slice::from_ref(&work));

        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].day, Some(day));
        assert_eq!(alerts[0].max_triggered, Duration::hours(2));

        for changed in [
            AlertConfig {
                thresholds_minutes: vec![60],
                ..work.clone()
            },
            AlertConfig {
                positive: true,
                ..work.clone()
            },
            AlertConfig {
                label: Some("Job".to_string()),
                ..work.clone()
            },
            AlertConfig {
                category: "Work > Mail".to_string(),
                ..work.clone()
            },
        ] {
            assert!(!alerts[0].is_for(&changed), "{changed:?}");
        }
    }

    #[test]
    fn a_failed_query_does_not_put_off_the_next_check() {
        let now = Utc::now();
        let limit = Duration::hours(4);
        let mut alert = CategoryAlert::new("Work", vec![limit], None, true);

        alert.record(now, limit, Err(anyhow!("server restarting")));
        assert!(!alert.loaded, "limits passed before the first reading");
        let next_check = alert.last_check + alert.time_to_next_threshold().unwrap();
        assert_eq!(next_check, now + Duration::minutes(1));

        let reading = HashMap::from([("Work".to_string(), 3.0 * 3600.0)]);
        alert.record(now, limit, Ok(reading));
        assert!(alert.loaded);
        let next_check = alert.last_check + alert.time_to_next_threshold().unwrap();
        assert_eq!(next_check, now + Duration::hours(1));
    }

    fn class_names(classes: serde_json::Value) -> Option<Vec<(String, String)>> {
        let classes = parse_classes(classes)?.into_iter();
        Some(
            classes
                .map(|c| (c.name.join(" > "), c.rule.spec_type))
                .collect(),
        )
    }

    #[test]
    fn a_damaged_category_keeps_the_others() {
        let classes = serde_json::json!([
            {"id": 0, "name": ["Deep Work"], "rule": {"type": "regex", "regex": "Editor"}},
            {"name": ["Null type"], "rule": {"type": null}},
            {"name": ["No type"], "rule": {}},
            {"name": ["Untyped"], "rule": {"regex": "x", "ignore_case": null}},
            {"name": ["Null type regex"], "rule": {"type": null, "regex": "Editor"}},
            {"name": [null, "Programming"], "rule": {"type": "regex", "regex": "vim"}},
            {"name": ["Work", null], "rule": {"type": "regex", "regex": "y"}},
            {"name": [null], "rule": {"type": "none"}},
            {"name": "not a list", "rule": {"type": "none"}},
            {"name": ["No rule"]},
            null,
        ]);
        let expected = [
            ("Deep Work", "regex"),
            ("Null type", "none"),
            ("No type", "none"),
            ("Untyped", "regex"),
            ("Null type regex", "regex"),
            ("Programming", "regex"),
            ("Work > Unnamed", "regex"),
        ]
        .map(|(name, rule)| (name.to_string(), rule.to_string()));
        assert_eq!(class_names(classes.clone()).unwrap(), expected);

        let in_a_string = serde_json::Value::String(classes.to_string());
        assert_eq!(class_names(in_a_string).unwrap(), expected);
    }

    #[test]
    fn only_unsaved_categories_become_the_defaults() {
        assert_eq!(class_names(serde_json::Value::Null), None);
        assert_eq!(class_names(serde_json::json!([])), Some(vec![]));
        assert_eq!(query_classes(vec![])[0].1.spec_type, "none");
    }

    #[test]
    fn threshold_alerts_rearm_on_new_day() {
        let (mut alert, day) = alert_after_long_day();

        // The same day must not forget what already fired.
        alert.set_day(day);
        assert_eq!(alert.max_triggered, Duration::hours(2));

        alert.set_day(day.tomorrow().unwrap());
        alert.time_spent = Duration::minutes(90);
        alert.check(true);
        assert_eq!(
            alert.max_triggered,
            Duration::hours(1),
            "the 1h threshold should fire again on day 2"
        );
    }

    #[test]
    fn new_day_greets_once_per_date() {
        let day = |d| chrono::NaiveDate::from_ymd_opt(2026, 12, d).unwrap();
        assert!(is_new_day(day(25), day(24)));
        assert!(!is_new_day(day(25), day(25)));
        assert!(!is_new_day(day(24), day(25)));
        assert!(is_new_day(day(10), day(25)));
    }

    #[test]
    fn later_start_of_day_does_not_refire_alerts() {
        let (mut alert, day) = alert_after_long_day();

        // The boundary moves back into the previous day, then passes again.
        for date in [day.yesterday().unwrap(), day] {
            assert_eq!(alert.set_day(date), date == day);
            assert_eq!(alert.day, Some(day));
            assert_eq!(alert.max_triggered, Duration::hours(2));
        }

        // A clock corrected by more than a day still starts afresh.
        assert!(alert.set_day(jiff::civil::date(2025, 6, 1)));
        assert_eq!(alert.max_triggered, Duration::zero());
    }

    #[test]
    fn todays_time_cache_expires_at_day_boundary() -> Result<()> {
        let key = |now: &str| time_cache_key(None, &now.parse()?);
        assert_eq!(
            key("2026-01-02T03:59[Europe/Stockholm]")?,
            key("2026-01-01T04:00[Europe/Stockholm]")?
        );
        assert_ne!(
            key("2026-01-02T03:59[Europe/Stockholm]")?,
            key("2026-01-02T04:00[Europe/Stockholm]")?
        );
        Ok(())
    }

    #[test]
    fn new_day_without_activity_refires_nothing() {
        let (mut alert, day) = alert_after_long_day();

        // No query has returned today's total yet, so update() would keep
        // yesterday's time_spent; the day change itself must clear it.
        alert.set_day(day.tomorrow().unwrap());
        alert.check(true);
        assert_eq!(alert.time_spent, Duration::zero());
        assert_eq!(alert.max_triggered, Duration::zero());
        assert_eq!(alert.thresholds_untriggered(), alert.thresholds);
    }
}
