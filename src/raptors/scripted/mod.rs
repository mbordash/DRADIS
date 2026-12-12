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

//! [E123] Scripted raptors (Build a Raptor): signal sources the operator
//! writes and saves without a rebuild, beside the scripted vipers.
//!
//! A raptor script supplies only the provider-specific part: `request(ctx)`
//! says which path to GET on the manifest's one host, `parse(ctx, body)` turns
//! the JSON answer into the fields the manifest declares. The engine owns
//! everything that touches the network (`net`), the schedule and the budget
//! (`scheduler`, `budget`), the secret (named in the manifest, injected as a
//! header, never seen by the script), and the publication to script vipers as
//! `ctx.signals.<name>` (`signals`).
//!
//! The whole feature is inert without a `raptors/` folder on the data volume:
//! nothing is loaded, nothing polls, `ctx.signals` is an empty map.
//!
//! * `manifest`  — what a raptor declares, and every rule that bounds it.
//! * `runtime`   — the raptors' own sandboxed engine, body conversion, output check.
//! * `net`       — the one GET: URL building, address checks, pinned client, caps.
//! * `budget`    — requests spent per raptor and per host per UTC day.
//! * `signals`   — the published fields and health, read by vipers and the page.
//! * `store`     — the loaded raptors, saves and hot reload, per-raptor state.
//! * `scheduler` — the poll loop and Fetch-once.
//! * `bundle`    — export and import (format 2).
//! * `templates` — the starter the Build a Raptor page offers.

pub mod budget;
pub mod bundle;
pub mod manifest;
pub mod net;
pub mod registry;
pub mod runtime;
pub mod scheduler;
pub mod settings;
pub mod signals;
pub mod store;
pub mod templates;
