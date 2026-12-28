#!/usr/bin/env python3
"""Generate src/profiles.json from the three config.*.rs.example files.

A "profile" is a complete DynamicConfig merge-patch body: every runtime-tunable
field with the value that profile's example config would compile in. The engine
embeds the output via include_str! and applies a profile through the same
validated DynamicConfig::apply_patch path used by PATCH /api/config.

Usage: python3 tools/generate-profiles.py   (run from repo root)
"""
import json
from decimal import Decimal
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DYN = ROOT / "src/helpers/dynamic_config.rs"
OUT = ROOT / "src/profiles.json"

PROFILES = {
    "conservative": ROOT / "src/config.conservative.rs.example",
    "balanced":     ROOT / "src/config.balanced.rs.example",
    "aggressive":   ROOT / "src/config.aggressive.rs.example",
}

DESCRIPTIONS = {
    "conservative": "The recommended starting point: capital preservation first — smaller position sizes, tighter stops, fewer concurrent strategies. Build confidence here, then move up the risk ramp.",
    "balanced":     "The next step up: moderate sizing and risk limits across all core strategies.",
    "aggressive":   "Maximum opportunity capture: larger sizes, wider stops, all strategies enabled. Expect higher drawdowns.",
}


def field_const_map() -> dict[str, str]:
    """Parse the Default impl: field_name: config::CONST_NAME."""
    src = DYN.read_text()
    m = re.search(r"impl Default for DynamicConfig \{.*?\n\}", src, re.S)
    if not m:
        sys.exit("Default impl not found in dynamic_config.rs")
    # A field may wrap its constant in a conversion helper, e.g.
    # `fairvalue_min_sigma_per_sqrt_sec: decimal_from_f64(config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC)`,
    # when the profile constant's Rust type differs from the field's.
    pairs = re.findall(
        r"^\s+([a-z0-9_]+):\s+(?:[A-Za-z_][A-Za-z0-9_:]*\()?config::([A-Z0-9_]+)",
        m.group(0), re.M,
    )
    return dict(pairs)


def decimal_fields() -> set[str]:
    """Struct fields typed `Decimal`. They serialize as JSON strings, so a
    profile value for one must be a string even when the constant it comes
    from is an `f64`."""
    src = DYN.read_text()
    return set(re.findall(r"^\s+pub\s+([a-z0-9_]+):\s+Decimal\b", src, re.M))


def const_values(path: Path) -> dict[str, object]:
    """Parse `pub const NAME: TYPE = VALUE;` lines into JSON-ready values."""
    out: dict[str, object] = {}
    text = path.read_text()
    for name, ty, raw in re.findall(
        r"pub const ([A-Z0-9_]+):\s*([A-Za-z0-9_&' <>]+?)\s*=\s*(.+?);", text
    ):
        ty = ty.strip()
        raw = raw.strip()
        if ty == "Decimal":
            dm = re.match(r"dec!\(\s*(-?[0-9._]+)\s*\)", raw)
            if dm:
                # Decimal serializes as a JSON string in DynamicConfig.
                out[name] = dm.group(1).replace("_", "")
        elif ty == "bool":
            out[name] = raw == "true"
        elif ty in ("i64", "u64", "u32", "i32", "usize", "u16", "u8"):
            im = re.match(r"(-?[0-9_]+)", raw)
            if im:
                out[name] = int(im.group(1).replace("_", ""))
        elif ty == "f64":
            # Exponent included: `5.0e-5` must not parse as 5.0.
            fm = re.match(r"(-?[0-9._]+(?:[eE][-+]?[0-9]+)?)", raw)
            if fm:
                out[name] = float(fm.group(1).replace("_", ""))
        elif ty.startswith("&") and "str" in ty:
            sm = re.match(r'"(.*)"', raw)
            if sm:
                out[name] = sm.group(1)
        # Other types (arrays, tuples, complex exprs) are not DynamicConfig
        # material; skip silently.
    return out


# Fields a profile must NOT carry.
#
# A profile expresses risk appetite. `ghost_mode` expresses whether real money
# moves at all, which is a different kind of decision and not one that should
# change as a side effect of picking a risk level. Leaving it in meant a new
# operator following the Setup view's own advice — "start with conservative" —
# silently disarmed simulation on their first run, because `apply_profile`
# patches every field a profile declares.
# The sports line ledger's fields are operational, not risk appetite: whether
# research data is being collected, and settings tied to the operator's own
# Odds API account (its quota reset day, the credits to hold back). Applying a
# profile must not switch collection off or reset the account settings.
# Bookline's board lane is a measurement lane off that ledger (it never reaches
# a venue), so its switch, its sanity bound and its own copies of the Bookline
# parameters are operational too: what an operator is trying against the whole
# board is not risk appetite. Every `bookline_board_*` field is excluded, the
# same rule `embedded_profiles_match_config_schema` enforces on the output.
# Polymarket US's taker rate is the operator's own fee tier (by their 30-day
# volume since 2026-11-06), an account fact rather than risk appetite: applying
# a profile must not reset it. The daily drawdown limit is the operator's own
# loss tolerance, likewise never moved by a profile.
# Keep this set and NON_PROFILE_PREFIXES identical to NOT_IN_PROFILES and
# NOT_IN_PROFILES_PREFIXES in `embedded_profiles_match_config_schema`
# (src/api/setup.rs); that test refuses a generated file that declares any of
# them. Helm's live switch and fee-verdict enforcement, the custom viper list,
# the ultra-short market switch, whether a squadron is held and the capital
# auto-scaler are all the operator's own decisions, never a profile's. [B129]
NON_PROFILE_FIELDS = {
    "ghost_mode", "collateral_sweep_enabled", "helm_live_enabled", "custom_vipers",
    "helm_fee_verdict_enforce",
    "sports_ledger_enabled", "sports_ledger_leagues", "sports_ledger_snapshot_offsets_mins",
    "sports_ledger_credit_reserve", "sports_ledger_quota_reset_day",
    "ultra_short_market_enabled",
    "us_taker_fee_rate", "max_daily_drawdown_usdc",
    "squadron_held", "held_reviewed",
    # [E113] the operator's own entry cutoff; [E132] the Closing Sniper's switch
    # (on for a fresh install, off for one that predates it, never a profile's)
    # and its entry window and hold time (venue defaults, venues::SNIPER_*).
    "entry_cutoff_secs", "sniper_enabled", "sniper_window_secs", "sniper_hold_secs",
    # [E135] its strike distance floor, off by default and the operator's own.
    "sniper_min_z", "sniper_z_recent_vol", "sniper_z_hold_secs",
    # Its cross exit, off by default and likewise the operator's own.
    "sniper_exit_on_cross",
    # [E130] research recording, the operator's own choice.
    "book_tape_enabled", "book_tape_retention_days",
}
NON_PROFILE_PREFIXES = ("bookline_board_", "autoscale_")


def is_profile_field(name: str) -> bool:
    return name not in NON_PROFILE_FIELDS and not name.startswith(NON_PROFILE_PREFIXES)


def main() -> None:
    mapping = {f: c for f, c in field_const_map().items() if is_profile_field(f)}
    result = {"schema_version": 1, "profiles": {}}
    missing_report: list[str] = []

    decimals = decimal_fields()
    for pname, ppath in PROFILES.items():
        consts = const_values(ppath)
        values: dict[str, object] = {}
        for field, const in mapping.items():
            if const in consts:
                value = consts[const]
                if field in decimals and isinstance(value, float):
                    # Positional, never scientific: rust_decimal does not parse
                    # "5e-05", and repr() produces exactly that for small floats.
                    value = format(Decimal(repr(value)), "f")
                values[field] = value
            else:
                missing_report.append(f"{pname}: {field} <- config::{const}")
        result["profiles"][pname] = {
            "label": pname.capitalize(),
            "description": DESCRIPTIONS[pname],
            "values": values,
        }

    if missing_report:
        print("WARNING — consts referenced by DynamicConfig but absent from example file(s):", file=sys.stderr)
        for line in missing_report:
            print(f"  {line}", file=sys.stderr)

    counts = {p: len(v["values"]) for p, v in result["profiles"].items()}
    OUT.write_text(json.dumps(result, indent=2, sort_keys=False) + "\n")
    print(f"Wrote {OUT} — field counts: {counts} (DynamicConfig maps {len(mapping)} fields)")


if __name__ == "__main__":
    main()
