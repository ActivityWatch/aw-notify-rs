# aw-notify-rs

A simplified Rust implementation of [aw-notify](https://github.com/ActivityWatch/aw-notify) with opt-in delivery and native desktop notifications.

## Overview

This is a Rust rewrite of the Python version, organized across multiple modules, while maintaining:

- ✅ **Opt-in delivery** for every command
- ✅ **Type safety** and memory safety of Rust
- ✅ **Zero runtime overhead** with native compilation
- ✅ **Simple architecture** that's easy to understand and maintain

## Features

- **Time Summaries**: Get daily and hourly summaries of your most-used categories
- **Threshold Alerts**: Receive notifications when you reach specific time thresholds
- **Break Reminders**: Be told after an hour (or any time you choose) without a break
- **Server Monitoring**: Get notified if the ActivityWatch server goes down
- **New Day Greetings**: Start your day with a greeting showing the current date
- **Cross-platform**: Native desktop notifications on macOS, Linux, and Windows
- **Smart Caching**: 60-second TTL cache reduces server requests (matches Python's `@cache_ttl`)

## Installation

### Prerequisites

- Rust toolchain (1.70+)
- ActivityWatch server running (default: localhost:5600)

### Building from source

```bash
# Clone the repository
git clone https://github.com/ActivityWatch/aw-notify-rs
cd aw-notify-rs

# Build the application
cargo build --release

# The binary will be available at target/release/aw-notify
```

## Usage

### Opt in before starting

Notifications default to **disabled**, including existing configurations without
an `enabled` key. Set `enabled` to `true` in `/api/0/settings/aw-notify`, preserving
other settings in that object. If that setting is absent, set `enabled = true`
in the local TOML configuration (or the file passed with `--config`). A server
configuration replaces the local file wholesale: a missing server `enabled` key
means false even if the local file says true. Existing local fallback behavior
still applies when the server setting is absent, unreadable, or malformed.

All commands, including `checkin`, `checkin-detailed`, and `--output-only`, honor
this flag. The server must be reachable to read the authoritative opt-in setting; connection
failures remain errors. Once settings are loaded, a disabled launch exits
successfully before querying activity,
starting the HTTP listener, creating a bucket, or sending notifications.
Configuration is read at launch; restart the process after changing settings.
Managers and their tray toggles are configured separately.

### Starting the notification service

```bash
# Start after opting in
./target/release/aw-notify start

# Start in testing mode (connects to port 5666)
./target/release/aw-notify --testing start

# Start with custom port
./target/release/aw-notify --port 5678 start

# Enable verbose logging
./target/release/aw-notify --verbose start
```

### Sending a one-time summary notification

```bash
# Send summary of today's activity (top-level categories only)
./target/release/aw-notify checkin

# Send detailed summary with all category levels (parent and leaf categories)
./target/release/aw-notify checkin-detailed

# Send summary in testing mode
./target/release/aw-notify --testing checkin
```

### Command-line options

```
ActivityWatch notification service

Usage: aw-notify [OPTIONS] [COMMAND]

Commands:
  start            Start the notification service
  checkin          Send a summary notification (top-level categories)
  checkin-detailed Send a detailed summary with all category levels
  help             Print this message or the help of the given subcommand(s)

Options:
  -v, --verbose      Verbose logging
      --testing      Testing mode (port 5666)
      --port <PORT>  Port to connect to ActivityWatch server
  -h, --help         Print help
  -V, --version      Print version
```

## Sending notifications from other modules

While the service is running it exposes a small local HTTP API so other
ActivityWatch modules (watchers, importers, scripts) can push their own desktop
notifications through aw-notify. Requests are queued and rate-limited centrally,
so multiple modules won't spam the user.

### Endpoint

```
POST http://127.0.0.1:<http_port>/notify        # http_port defaults to 5667
Content-Type: application/json
```

Request body:

| Field     | Type   | Required | Notes                                                            |
|-----------|--------|----------|------------------------------------------------------------------|
| `title`   | string | yes      | Notification title.                                              |
| `message` | string | yes      | Notification body.                                               |
| `sender`  | string | no       | Originating module; shown as `Title (sender)`. Alias: `watcher`. |

Responses:

| Status | Meaning                                                        |
|--------|---------------------------------------------------------------|
| `200`  | Queued for display.                                           |
| `400`  | Invalid or oversized JSON body.                              |
| `429`  | Notification queue is full — back off and retry later.       |
| `503`  | Service not ready to accept notifications.                  |
| `404`  | Wrong path or method.                                       |

The port is configurable via the `http_port` config key (see [Configuration Options](#configuration-options)).

### Quick test with curl

```bash
curl -s -X POST http://127.0.0.1:5667/notify \
  -H 'Content-Type: application/json' \
  -d '{"title":"Backup done","message":"Synced 1,234 events","watcher":"my-script"}'
```

### From Rust: the `aw-notify-client` crate

Rust modules can use the lightweight [`aw-notify-client`](crates/aw-notify-client)
crate (no TLS/hyper/reqwest pulled in — just `serde` and `ureq`):

```toml
# Cargo.toml
[dependencies]
aw-notify-client = { git = "https://github.com/ActivityWatch/aw-notify-rs", branch = "master" }
```

```rust
use aw_notify_client::NotificationClient;

let client = NotificationClient::new().with_sender("aw-watcher-foo");
match client.notify("Backup done", "Synced 1,234 events") {
    Ok(()) => {}
    Err(e) => eprintln!("notify failed: {e}"), // e.g. aw-notify not running, or queue full
}
```

A runnable example lives in [`examples/notify_client.rs`](examples/notify_client.rs):

```bash
cargo run --example notify_client "Build finished" "All tests passed ✅"
```

## Category Aggregation

aw-notify-rs supports three different category aggregation modes for analyzing your time:

### Aggregation Modes

1. **None** (`CategoryAggregation::None`)
   - Returns full category hierarchy as-is
   - Example: `"Work > Programming > Rust"` stays as `"Work > Programming > Rust"`
   - Use case: When you need detailed, granular category information

2. **TopLevelOnly** (`CategoryAggregation::TopLevelOnly`)
   - Aggregates all subcategories into their top-level parent
   - Example: `"Work > Programming > Rust"` becomes just `"Work"`
   - Use case: High-level overview of time spent across major categories
   - Command: `./target/release/aw-notify checkin`

3. **AllLevels** (`CategoryAggregation::AllLevels`)
   - Aggregates by all category levels (both parent and leaf categories)
   - Example: `"Work > Programming > Rust"` creates entries for:
     - `"Work"` (total time including all subcategories)
     - `"Work > Programming"` (total time including all its subcategories)
     - `"Work > Programming > Rust"` (leaf category time)
   - Use case: Comprehensive analysis showing both overview and details
   - Command: `./target/release/aw-notify checkin-detailed`

### Example Usage

The aggregation mode is controlled through the `CategoryAggregation` enum:

```rust
// Get detailed hierarchy
let cat_time = get_time(None, CategoryAggregation::None)?;

// Get top-level summary only
let cat_time = get_time(None, CategoryAggregation::TopLevelOnly)?;

// Get all levels (parent + leaf categories)
let cat_time = get_time(None, CategoryAggregation::AllLevels)?;
```

### Practical Example

Given these ActivityWatch categories with times:
- `"Work > Programming > Rust"`: 30 minutes
- `"Work > Programming > Python"`: 20 minutes
- `"Work > Meetings"`: 15 minutes
- `"Personal > Reading"`: 10 minutes

**None** returns:
```
Work > Programming > Rust: 30m
Work > Programming > Python: 20m
Work > Meetings: 15m
Personal > Reading: 10m
```

**TopLevelOnly** returns:
```
Work: 65m (30 + 20 + 15)
Personal: 10m
```

**AllLevels** returns:
```
Work: 65m (total)
Work > Programming: 50m (30 + 20)
Work > Programming > Rust: 30m
Work > Programming > Python: 20m
Work > Meetings: 15m
Personal: 10m
Personal > Reading: 10m
```

## Architecture

This implementation uses a simplified architecture that mirrors the Python version:

### Module Structure
- **`main.rs`** — core logic, notification handling, daemon threads, and CLI
- **`dirs.rs`** — platform-aware configuration directory resolution
- **`logging.rs`** — logging setup and configuration
- **Global state** using `once_cell::Lazy` (matches Python's globals)
- **Simple daemon threads** for background tasks (matches Python's threading)

### Core Components
- **CategoryAlert**: Tracks time thresholds (exact match to Python class)
- **Caching**: TTL cache with 60-second expiration (matches Python's `@cache_ttl`)
- **Notifications**: macOS terminal-notifier → notify-rust fallback (matches Python)
- **Query System**: Canonical events queries (identical to Python)

### Background Threads
- **Threshold monitoring**: Checks category time limits every 10 seconds
- **Hourly checkins**: Sends summaries at the top of each hour (if active)
- **New day notifications**: Greets user when they first become active each day
- **Server monitoring**: Alerts when ActivityWatch server goes up/down

## Configuration

aw-notify-rs supports flexible configuration through a TOML configuration file. By default, it looks for a configuration file at `~/.config/activitywatch/aw-notify/config.toml`.

### Configuration File Location

The default configuration file location varies by operating system:

- **Linux**: `~/.config/activitywatch/aw-notify/config.toml`
- **macOS**: `~/Library/Application Support/activitywatch/aw-notify/config.toml`
- **Windows**: `%APPDATA%\activitywatch\aw-notify\config.toml`

### Automatic Configuration Generation

When you first run aw-notify-rs, it will automatically create a default configuration file if one doesn't exist. The configuration file will be created with sensible defaults that match the original hardcoded behavior.

```bash
# First run will create the default config automatically
./target/release/aw-notify start
```

### Configuration Options

The configuration file supports the following options:

#### Feature Toggles
- `hourly_checkins`: Enable/disable hourly activity summaries (default: true)
- `new_day_greetings`: Enable/disable new day greeting notifications (default: true)
- `server_monitoring`: Enable/disable ActivityWatch server monitoring alerts (default: true)
- `http_port`: Port for the local HTTP API that other modules use to send notifications (default: 5667). See [Sending notifications from other modules](#sending-notifications-from-other-modules).

#### Break Reminders
- `break_after_minutes`: Remind you after this many minutes at the computer without a break, and again after as many more (default: 0, off)
- `break_length_minutes`: How many minutes away count as a break (default: 5, at least 1)

```toml
# Rest your eyes: every 20 minutes, unless you were away for 3
break_after_minutes = 20
break_length_minutes = 3
```

Time at the computer is what the Activity page counts as active, so a call in an
always-active app or a video with sound in the browser is not a break. Neither is a
pause shorter than `timeout` in `aw-watcher-afk.toml` (180 seconds by default): to
make a one-minute break count, set that to 60 as well.

#### Category Alerts
Configure custom category alerts using the `[[alerts]]` sections:

```toml
[[alerts]]
category = "Programming"           # Category name (must match ActivityWatch)
label = "💻 Programming"          # Display label with optional emoji
thresholds_minutes = [30, 60, 120, 180, 240]  # Alert thresholds in minutes
positive = true                    # true = "Goal reached!", false = "Time spent" warning
```

### Practical Configuration Examples

#### Focus-Oriented Configuration with Nested Categories
For users who want to minimize distractions and track specific work activities:

```toml
hourly_checkins = false          # Disable hourly interruptions
new_day_greetings = true
server_monitoring = true

# Track overall programming time
[[alerts]]
category = "Work > Programming"
label = "💻 Programming"
thresholds_minutes = [60, 120, 180, 240]
positive = true                  # Celebrate coding achievements

# Track specific languages/projects
[[alerts]]
category = "Work > Programming > Rust"
label = "🦀 Rust Development"
thresholds_minutes = [30, 60, 90, 120]
positive = true

[[alerts]]
category = "Work > Programming > Python"
label = "🐍 Python Development"
thresholds_minutes = [30, 60, 90, 120]
positive = true

# Limit meeting time
[[alerts]]
category = "Work > Meetings"
label = "📅 Meetings"
thresholds_minutes = [30, 60, 120]
positive = false

# Limit distractions
[[alerts]]
category = "Social Media"
label = "📱 Social Media"
thresholds_minutes = [15, 30]    # Early warnings for social media
positive = false

[[alerts]]
category = "YouTube"
label = "📺 YouTube"
thresholds_minutes = [20, 45]    # Limit video consumption
positive = false
```

#### Simple Focus Configuration (Top-Level Only)
For users who prefer simpler, high-level tracking:

```toml
hourly_checkins = false          # Disable hourly interruptions
new_day_greetings = true
server_monitoring = true

[[alerts]]
category = "Programming"
label = "💻 Programming"
thresholds_minutes = [30, 60, 120, 180, 240]
positive = true                  # Celebrate coding achievements

[[alerts]]
category = "Social Media"
label = "📱 Social Media"
thresholds_minutes = [15, 30]    # Early warnings for social media
positive = false

[[alerts]]
category = "YouTube"
label = "📺 YouTube"
thresholds_minutes = [20, 45]    # Limit video consumption
positive = false
```

#### Balanced Lifestyle Configuration
For users who want gentle reminders without being too restrictive:

```toml
hourly_checkins = true
new_day_greetings = true
server_monitoring = true

[[alerts]]
category = "Work"
label = "💼 Work"
thresholds_minutes = [60, 120, 180, 240]
positive = true

[[alerts]]
category = "Reading"
label = "📚 Reading"
thresholds_minutes = [30, 60, 90]
positive = true

[[alerts]]
category = "All"
label = "Total Activity"
thresholds_minutes = [480]       # 8-hour daily reminder only
positive = false
```

#### Minimal Configuration
For users who only want essential notifications:

```toml
hourly_checkins = false
new_day_greetings = false
server_monitoring = true

[[alerts]]
category = "All"
label = "Daily Activity"
thresholds_minutes = [360, 480, 600]  # 6h, 8h, 10h warnings
positive = false
```

### Default Configuration

If no configuration file is found, the application uses these default alerts:

- **All activities**: 1h, 2h, 4h, 6h, 8h notifications
- **Twitter**: 15min, 30min, 1h warnings
- **YouTube**: 15min, 30min, 1h warnings
- **Work**: 15min, 30min, 1h, 2h, 4h achievements (shown as "Goal reached!")

## Documentation

- **[README.md](README.md)** - Main documentation (this file)
- **[config.example.toml](config.example.toml)** - Example configuration file

## Notification Types

1. **Threshold alerts**: "Time spent" or "Goal reached!" when limits hit
2. **Hourly summaries**: Top categories every hour (when active)
3. **Daily summaries**: "Time today" and "Time yesterday" reports
4. **New day greetings**: Welcome message with current date
5. **Server status**: Alerts when ActivityWatch server connectivity changes

### Tips for Configuration

- **Category Names**: Must match exactly what ActivityWatch reports. Check your ActivityWatch dashboard to see available categories.
- **Positive vs. Negative Alerts**: Use `positive = true` for activities you want to encourage (shows "Goal reached!"), and `positive = false` for activities you want to limit (shows "Time spent").
- **Threshold Strategy**: Start with longer thresholds and adjust based on your habits. Too many notifications can become counterproductive.
- **Emoji in Labels**: Use emoji in labels to make notifications more visually distinctive and easier to identify at a glance.
- **Testing Configuration**: Use `--output-only` flag to test your configuration without desktop notifications: `./target/release/aw-notify --output-only start`
- **Editing Configuration**: After the initial run, you can edit the generated configuration file to customize your alerts and preferences.

## Compatibility
- **Notification features** from the Python version, with delivery now opt-in
- **Identical queries** and time calculations
- **Same notification logic** and message formatting
- **Matching cache behavior** and error handling


### Building

```bash
# Development build
cargo build

# Release build (optimized)
cargo build --release

# Check for errors
cargo check

# Run with logging
RUST_LOG=debug cargo run -- --verbose checkin
```

## Troubleshooting

### Server Connection Issues

If the service can't connect to ActivityWatch:

1. Ensure ActivityWatch server is running
2. Check the correct port (default: 5600, testing: 5666)
3. Verify server accessibility: `curl http://localhost:5600/api/0/info`


## License

This project is licensed under the Mozilla Public License 2.0 (MPL-2.0), the same as the ActivityWatch project.

## Acknowledgments

This is a simplified rewrite of the original [aw-notify](https://github.com/ActivityWatch/aw-notify) Python implementation by Erik Bjäreholt and the ActivityWatch team, designed to match its behavior exactly while providing Rust's performance and safety benefits.

## Liveness and delivery counters

An enabled `start` process writes immediately, then every 5 seconds, to the local
ActivityWatch bucket `aw-notify_<hostname>` (type `app.aw-notify.status`, client
`aw-notify`). Heartbeats use a 10-second pulsetime. The worker runs independently
of alert checks, including when `alerts` is empty. One-shot checkins do not emit
liveness. Stopping or disabling the daemon leaves historical events intact;
consumers should determine freshness from the last event's **timestamp plus
duration**, because unchanged heartbeats merge. A 15-second freshness threshold
allows a missed pulse. Freshness reports process liveness, not successful queries
or proof that a human saw a notification.

Each event starts with zero duration and has this data shape (all seven alert types
are always present; a later version may add types under the same `schema_version`,
so ignore the ones you don't know):

```json
{
  "schema_version": 1,
  "enabled": true,
  "session_started": "2026-09-10T00:00:00Z",
  "output_only": false,
  "counts": {
    "threshold": {"shown": 0, "forwarded": 0, "dismissed": null},
    "break": {"shown": 0, "forwarded": 0, "dismissed": null},
    "checkin": {"shown": 0, "forwarded": 0, "dismissed": null},
    "productivity_score": {"shown": 0, "forwarded": 0, "dismissed": null},
    "new_day": {"shown": 0, "forwarded": 0, "dismissed": null},
    "server_status": {"shown": 0, "forwarded": 0, "dismissed": null},
    "external": {"shown": 0, "forwarded": 0, "dismissed": null}
  }
}
```

- `shown`: successful desktop backend submissions (`notify-rust` or macOS
  `terminal-notifier`), counted after success, not on enqueue. This is not proof
  of visual presentation or attention; the OS may suppress notifications.
- `forwarded`: successfully written/flushed JSON notifications in `--output-only`
  mode. Downstream presentation is unobserved, so these do not increment `shown`.
- `dismissed`: `null` on every currently supported backend. No dismissal callback
  is collected. Expiration, failed delivery, and missing observations never count
  as user dismissals or as measured zero dismissals. These data cannot yet support
  a dismissal-rate or ignored-notification calculation.
- Counts are cumulative within `session_started` and reset on process restart,
  not at midnight. Do not sum snapshots; compare deltas within the same session.
  A process killed before its next heartbeat may lose its final counter updates.
- Types group category thresholds, break reminders, time checkins (including startup summaries),
  productivity scores, new-day greetings, server availability changes, and HTTP
  requests respectively. Titles, message bodies, and caller names are not stored
  in this bucket.

Bucket creation is retried idempotently with each pulse. Network failures are
logged and retried on the next interval; the pinned ActivityWatch client does not
surface HTTP status failures on writes, so bucket freshness is the success signal.

### Tests

```bash
cargo test --workspace --locked
cargo build --locked
python3 tests/test_opt_in.py -v
```

The integration suite uses a loopback mock ActivityWatch API and output-only mode;
it never sends real desktop notifications.
