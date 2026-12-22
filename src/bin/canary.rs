// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS — autonomous trading engine for crypto prediction markets.
// Copyright (C) 2026 Michael Bordash
//
// This file is part of DRADIS. DRADIS is free software: you can redistribute it
// and/or modify it under the terms of the GNU Affero General Public License,
// version 3, as published by the Free Software Foundation.
//
// DRADIS is distributed in the hope that it will be useful, but WITHOUT ANY
// WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR
// A PARTICULAR PURPOSE. See the GNU Affero General Public License for details.
//
// You should have received a copy of the GNU Affero General Public License along
// with this program. If not, see <https://www.gnu.org/licenses/>.

//! [E139] `dradis-canary`: the venue API drift canary (see `dradis::canary`).
//! Built once per venue, like the engine; each build probes its own venue.
//!
//! ```text
//! cargo build --release --features canary --bin dradis-canary                               # intl
//! cargo build --release --no-default-features --features kalshi,canary --bin dradis-canary  # Kalshi
//! cargo build --release --no-default-features --features us_retail,canary --bin dradis-canary
//!
//! dradis-canary [--env-file <file>] [--shared] [--no-alert] [--alert-ok]
//! ```
//!
//! - `--env-file`: read credentials from this file only (the canary's own keys,
//!   never the engine's `.env`); without it the process environment is used.
//! - `--shared`: also run the venue-neutral checks (Binance, the registry,
//!   Telegram); one build per box passes it so they are not run three times.
//! - `--no-alert`: print the report, send nothing.
//! - `--alert-ok`: also send a one-line message when every check passed, as a
//!   sign of life.
//!
//! Exit status 0 when every check passed, 1 when any failed, 2 on a usage error
//! or an alert that could not be sent.

use dradis::canary;

struct Args {
    env_file: Option<String>,
    shared: bool,
    alert: bool,
    alert_ok: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut a = Args { env_file: None, shared: false, alert: true, alert_ok: false };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--env-file" => a.env_file = Some(it.next().ok_or("--env-file needs a path")?),
            "--shared" => a.shared = true,
            "--no-alert" => a.alert = false,
            "--alert-ok" => a.alert_ok = true,
            "-h" | "--help" => return Err(String::new()),
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(a)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            if !e.is_empty() {
                eprintln!("dradis-canary: {e}");
            }
            eprintln!("usage: dradis-canary [--env-file <file>] [--shared] [--no-alert] [--alert-ok]");
            std::process::exit(2);
        }
    };
    if let Some(path) = &args.env_file {
        // The canary's own parser: its errors name a line number, never the
        // line (dotenv's quoted it, private key included). Its values override
        // the inherited environment for every variable the file sets; one it
        // leaves out is still inherited, so the file should set every key.
        let text = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("dradis-canary: cannot read {path}: {}", e.kind());
                std::process::exit(2);
            }
        };
        match canary::parse_env_file(&text) {
            Ok(pairs) => pairs.into_iter().for_each(|(k, v)| std::env::set_var(k, v)),
            Err(e) => {
                eprintln!("dradis-canary: {path}: {e}");
                std::process::exit(2);
            }
        }
    }

    let http = canary::http();
    let now = chrono::Utc::now();
    let venue = dradis::venues::venue_name();
    let mut checks = dradis::venues::canary_checks(&http, now).await;
    if args.shared {
        checks.extend(canary::shared_checks(&http, now).await);
    }

    print!("{}", canary::report(venue, now, &checks));
    let failed = checks.iter().any(|c| !c.passed());

    let text = if failed {
        Some(canary::alert_text(venue, now, &checks))
    } else if args.alert_ok {
        Some(canary::report(venue, now, &checks).lines().next().unwrap_or_default().to_string())
    } else {
        None
    };
    if let (true, Some(text)) = (args.alert, text) {
        match canary::send_alert(&http, &text).await {
            Ok(true) => println!("alert sent"),
            Ok(false) => println!("no alert channel configured"),
            Err(e) => {
                eprintln!("dradis-canary: {e}");
                std::process::exit(2);
            }
        }
    }
    std::process::exit(if failed { 1 } else { 0 });
}
