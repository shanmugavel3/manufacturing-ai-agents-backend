"""MACHINE_BRINGUP - OT AI agent for machine bring-up and commissioning.

Guides a machine from "powered on" to "released to production" in 7 stages:
  1 Register machine        - machine, part, recipe, reason; pre-filled from the sister machine
  2 Connect OT signals      - tag discovery over OPC UA / MQTT and automatic tag mapping
  3 Pre-start checklist     - safety + readiness checks per machine type, plus items learned
                              from NCR history; safety items need a named person
  4 Dry-run signal check    - flat-line, out-of-range, noise and drift detection on live tags
  5 Parameter baseline      - recipe compared with the golden recipe / sister machine
  6 First-article inspection- vision check of the first parts + Cpk on the critical dimension
  7 Release gate & sign-off - gate criteria, maintenance + quality sign-off, report

Advisory and read-only towards the machine: the agent never writes set-points or
start/stop commands to a PLC. Corrections are made by people on the machine HMI and
recorded here. OT signals are simulated until a real OT gateway is connected.
"""
import hashlib
import json
import math
import random
import re
import threading
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from .db import engine, execute_with_retry

STAGES = [
    (1, "register", "Register machine"),
    (2, "signals", "Connect OT signals"),
    (3, "checklist", "Pre-start checklist"),
    (4, "dryrun", "Dry-run signal check"),
    (5, "baseline", "Parameter baseline"),
    (6, "fai", "First-article inspection"),
    (7, "release", "Release gate & sign-off"),
]
STAGE_LABEL = {n: label for n, _, label in STAGES}
REASONS = ["New installation", "Relocation", "Major repair", "Mould / tool changeover", "Software / recipe change"]

# ---------------------------------------------------------------- machine catalogue
MACHINES = {
    "cnc-01": {"name": "CNC-01", "type": "CNC", "type_label": "CNC mill", "line": "HS-X1P · Line-1",
               "part": "Middle frame", "reference": "midframe", "sister": "cnc-02", "recipe": "RCP-MF-CNC-v12",
               "protocol": "OPC UA", "endpoint": "opc.tcp://ot-gw-l1.plant.internal:4840/cnc-01",
               "fai_defect": "midframe_defect_dent_burr.png"},
    "cnc-02": {"name": "CNC-02", "type": "CNC", "type_label": "CNC mill", "line": "HS-X1P · Line-1",
               "part": "Middle frame", "reference": "midframe", "sister": "cnc-01", "recipe": "RCP-MF-CNC-v12",
               "protocol": "OPC UA", "endpoint": "opc.tcp://ot-gw-l1.plant.internal:4840/cnc-02",
               "fai_defect": "midframe_defect_dent_burr.png"},
    "imm-03": {"name": "IMM-03", "type": "IMM", "type_label": "Injection moulding", "line": "BC-L5 · Line-1",
               "part": "Back cover", "reference": "backcover", "sister": None, "recipe": "RCP-BC-IMM-v7",
               "protocol": "OPC UA (Euromap 77)", "endpoint": "opc.tcp://ot-gw-l5.plant.internal:4840/imm-03",
               "fai_defect": "backcover_defect_short_shot.png"},
    "imm-04": {"name": "IMM-04", "type": "IMM", "type_label": "Optical moulding", "line": "MF-L5 · Line-1",
               "part": "Camera lens cover", "reference": "lens", "sister": None, "recipe": "RCP-LN-IMM-v4",
               "protocol": "OPC UA (Euromap 77)", "endpoint": "opc.tcp://ot-gw-l5.plant.internal:4840/imm-04",
               "fai_defect": "lens_defect_particle.png"},
    "aoi-01": {"name": "AOI-01", "type": "AOI", "type_label": "SMT optical inspection", "line": "SPH-A15 · SMT-L1",
               "part": "Logic board (PCBA)", "reference": "pcb", "sister": None, "recipe": "RCP-PCB-AOI-v9",
               "protocol": "MQTT (IPC-CFX)", "endpoint": "mqtts://ot-broker.plant.internal:8883/cfx/smt-l1/aoi-01",
               "fai_defect": "pcb_defect_bridge.png"},
    "tst-01": {"name": "TST-01", "type": "TST", "type_label": "RF test cell", "line": "SPH-PRO · FAL-L1",
               "part": "5G antenna module", "reference": "antenna", "sister": None, "recipe": "RCP-ANT-RF-v3",
               "protocol": "MQTT", "endpoint": "mqtts://ot-broker.plant.internal:8883/fal-l1/tst-01",
               "fai_defect": "antenna_defect_flex_tear.png"},
}

# std name, label, unit, low, high, nominal, noise, raw PLC tag
SIGNALS = {
    "CNC": [
        ("spindle_speed", "Spindle speed", "rpm", 11500, 12500, 12000, 40, "CH1.SPDL_SPD_ACT"),
        ("spindle_load", "Spindle load", "%", 40, 75, 58, 2, "CH1.SPDL_LOAD_PCT"),
        ("spindle_vibration", "Spindle vibration", "mm/s", 0, 2.5, 1.2, 0.12, "VIB_RMS_X"),
        ("coolant_temp", "Coolant temperature", "°C", 18, 26, 22, 0.3, "CLNT_TMP_PV"),
        ("following_error", "Axis following error", "µm", 0, 8, 3.5, 0.5, "FE_X_UM"),
        ("air_pressure", "Air pressure", "bar", 5.5, 6.5, 6.0, 0.05, "AIR_PRS_BAR"),
        ("cycle_time", "Cycle time", "s", 38, 46, 42, 0.5, "CYC_TM_S"),
    ],
    "IMM": [
        ("barrel_temp", "Barrel temperature", "°C", 280, 300, 290, 0.8, "HZ3_TMP_PV"),
        ("mould_temp", "Mould temperature", "°C", 80, 95, 88, 0.5, "MLD_TMP_PV"),
        ("injection_pressure", "Injection pressure", "bar", 900, 1100, 1000, 10, "INJ_PRS_ACT"),
        ("hold_pressure", "Hold pressure", "bar", 550, 650, 600, 5, "HLD_PRS_ACT"),
        ("cooling_time", "Cooling time", "s", 10, 14, 12, 0.08, "CLG_TM_S"),
        ("screw_speed", "Screw speed", "rpm", 80, 120, 100, 2, "SCR_RPM_ACT"),
        ("cycle_time", "Cycle time", "s", 28, 34, 31, 0.3, "CYC_TM_S"),
    ],
    "AOI": [
        ("conveyor_speed", "Conveyor speed", "mm/s", 180, 220, 200, 2, "CNV_SPD_ACT"),
        ("light_intensity", "Light intensity", "%", 85, 100, 93, 0.6, "LGT_INT_PCT"),
        ("focus_offset", "Camera focus offset", "µm", -15, 15, 0, 2, "CAM_FOC_UM"),
        ("board_temp", "Board temperature", "°C", 20, 35, 27, 0.3, "PCB_TMP_PV"),
        ("vacuum", "Nozzle vacuum", "kPa", -80, -60, -70, 0.8, "VAC_KPA"),
        ("air_pressure", "Air pressure", "bar", 5.5, 6.5, 6.0, 0.05, "AIR_PRS_BAR"),
        ("cycle_time", "Cycle time", "s", 18, 24, 21, 0.3, "CYC_TM_S"),
    ],
    "TST": [
        ("chamber_temp", "Shield-box temperature", "°C", 22, 28, 25, 0.15, "SHB_TMP_PV"),
        ("rf_output", "RF output power", "dBm", 22, 24, 23, 0.08, "RF_PWR_DBM"),
        ("vswr", "Antenna VSWR", "ratio", 1.0, 1.5, 1.2, 0.015, "ANT_VSWR"),
        ("isolation", "Shield-box isolation", "dB", 80, 120, 95, 0.8, "SHB_ISO_DB"),
        ("cable_loss", "RF cable loss", "dB", 0.5, 1.5, 0.9, 0.015, "CBL_LOSS_DB"),
        ("fixture_contact", "Fixture contact resistance", "Ω", 0, 0.5, 0.15, 0.008, "FXT_RES_OHM"),
        ("cycle_time", "Cycle time", "s", 40, 50, 45, 0.4, "CYC_TM_S"),
    ],
}

# Fault seeded into the first dry run of each machine (demo of what the agent detects)
DRYRUN_FAULT = {
    "cnc-01": ("coolant_temp", "flatline"),
    "cnc-02": ("spindle_vibration", "high"),
    "imm-03": ("mould_temp", "noisy"),
    "imm-04": ("barrel_temp", "drift"),
    "aoi-01": ("light_intensity", "low"),
    "tst-01": ("cable_loss", "high"),
}

# Abbreviations used to infer what a raw PLC tag measures
ABBR = {
    "SPDL": "spindle", "SPD": "speed", "LOAD": "load", "PCT": "", "ACT": "", "PV": "", "VIB": "vibration",
    "RMS": "", "CLNT": "coolant", "TMP": "temp", "FE": "following error", "UM": "", "AIR": "air",
    "PRS": "pressure", "BAR": "", "CYC": "cycle", "TM": "time", "S": "", "HZ3": "barrel", "MLD": "mould",
    "INJ": "injection", "HLD": "hold", "CLG": "cooling", "SCR": "screw", "RPM": "speed", "CNV": "conveyor",
    "LGT": "light", "INT": "intensity", "CAM": "camera", "FOC": "focus offset", "PCB": "board", "VAC": "vacuum",
    "KPA": "", "SHB": "chamber isolation", "RF": "rf", "PWR": "output", "DBM": "", "ANT": "", "VSWR": "vswr",
    "ISO": "isolation", "DB": "", "CBL": "cable", "LOSS": "loss", "FXT": "fixture", "RES": "contact",
    "OHM": "", "CH1": "", "X": "", "AUX": "auxiliary", "IN": "input", "07": "",
}

# recipe parameter: name, label, unit, golden, tolerance (absolute)
RECIPES = {
    "CNC": [("spindle_speed_set", "Spindle speed set-point", "rpm", 12000, 120),
            ("feed_rate", "Feed rate", "mm/min", 1800, 60),
            ("depth_of_cut", "Depth of cut", "mm", 0.20, 0.01),
            ("coolant_conc", "Coolant concentration", "%", 7.0, 0.7),
            ("tool_offset_z", "Tool offset Z", "mm", 0.000, 0.005)],
    "IMM": [("barrel_temp_set", "Barrel temperature set-point", "°C", 290, 3),
            ("mould_temp_set", "Mould temperature set-point", "°C", 88, 2),
            ("injection_speed", "Injection speed", "mm/s", 120, 6),
            ("hold_pressure_set", "Hold pressure set-point", "bar", 600, 20),
            ("cooling_time_set", "Cooling time", "s", 12.0, 0.6)],
    "AOI": [("conveyor_speed_set", "Conveyor speed", "mm/s", 200, 6),
            ("light_level", "Light level", "%", 93, 3),
            ("threshold_bridge", "Bridge detection threshold", "", 0.35, 0.03),
            ("threshold_missing", "Missing-part threshold", "", 0.60, 0.03),
            ("program_rev", "Inspection program revision", "", 9, 0)],
    "TST": [("rf_power_set", "RF output set-point", "dBm", 23.0, 0.3),
            ("freq_band", "Test band centre", "MHz", 3500, 5),
            ("cable_loss_comp", "Cable-loss compensation", "dB", 0.90, 0.05),
            ("limit_return_loss", "Return-loss limit", "dB", -10.0, 0.5),
            ("dwell_time", "Dwell time", "ms", 800, 40)],
}
BASELINE_DRIFT = {
    "cnc-01": ("tool_offset_z", 0.012), "cnc-02": ("feed_rate", 1.12),
    "imm-03": ("hold_pressure_set", 0.90), "imm-04": ("cooling_time_set", 0.85),
    "aoi-01": ("threshold_bridge", 1.20), "tst-01": ("cable_loss_comp", 0.70),
}

# critical dimension for Cpk: label, unit, nominal, tolerance (+/-)
CRITICAL_DIM = {
    "midframe": ("Frame thickness", "mm", 7.80, 0.05),
    "backcover": ("Wall thickness", "mm", 1.00, 0.05),
    "lens": ("Lens thickness", "mm", 0.550, 0.020),
    "pcb": ("Solder paste height", "µm", 120, 20),
    "antenna": ("Resonant frequency", "MHz", 3500, 50),
}

BASE_CHECKLIST = [
    ("S1", "Safety", "Emergency stop tested - machine stops and cannot restart until reset", True),
    ("S2", "Safety", "Guard doors and interlocks block motion when opened", True),
    ("S3", "Safety", "Lock-out / tag-out removed and logged by the authorised person", True),
    ("S4", "Safety", "Protective earth and cabinet covers checked", True),
    ("U1", "Utilities", "Compressed air 5.5-6.5 bar and dry", False),
    ("U2", "Utilities", "Supply voltage and phase rotation verified", False),
]
TYPE_CHECKLIST = {
    "CNC": [("M1", "Machine", "Spindle warm-up cycle completed", False),
            ("M2", "Machine", "Tool offsets and work zero loaded from the released program", False),
            ("M3", "Machine", "Fixture clamped, zero point verified with probe", False),
            ("C1", "Calibration", "Spindle runout < 0.01 mm (dial indicator)", False),
            ("U3", "Utilities", "Coolant level and concentration checked", False)],
    "IMM": [("M1", "Machine", "Mould installed, clamped and clamp force verified", False),
            ("M2", "Machine", "Mould water circuits connected and leak-free", False),
            ("M3", "Machine", "Resin dried to spec (dew point, time) and hopper filled", False),
            ("C1", "Calibration", "Thermocouples and heater bands verified per zone", False),
            ("S5", "Safety", "Purge guard and nozzle shield in place", True)],
    "AOI": [("M1", "Machine", "Inspection program and library loaded (released revision)", False),
            ("M2", "Machine", "Conveyor width set to board size", False),
            ("C1", "Calibration", "Camera calibration target passed", False),
            ("C2", "Calibration", "Lighting calibration passed", False),
            ("M3", "Machine", "Golden board and known-bad board verified", False)],
    "TST": [("M1", "Machine", "Test sequence and limits loaded (released revision)", False),
            ("C1", "Calibration", "RF cable-loss calibration done", False),
            ("C2", "Calibration", "Shield-box RF leak test passed", False),
            ("M2", "Machine", "Golden unit passes; known-bad unit fails", False),
            ("M3", "Machine", "Fixture pogo pins inspected, contact resistance OK", False)],
}
TYPE_DEFECT_CATS = {"CNC": ["COSMETIC"], "IMM": ["COSMETIC", "CAMERA"], "AOI": ["SMT"], "TST": ["RF", "FUNCTIONAL"]}
RC_MITIGATION = {
    "MACHINE": "check wear parts and calibration before the first part",
    "METHOD": "confirm the work instruction and program revision match the released version",
    "MATERIAL": "verify the material lot and its incoming inspection result",
    "MANPOWER": "confirm the operator is trained and certified on this machine",
    "ENVIRONMENT": "check temperature, humidity and ESD controls at the station",
}

ANOMALY_ADVICE = {
    "flatline": ("Sensor reading is frozen - likely a failed sensor, broken wire or a tag not updating in the PLC.",
                 "Check the sensor wiring and the PLC input card; confirm the tag updates when the value changes."),
    "high": ("Value is above the allowed range.", "Find the source before production; see the signal-specific advice."),
    "low": ("Value is below the allowed range.", "Find the source before production; see the signal-specific advice."),
    "noisy": ("Signal is unstable - typical of a loose connection, a poorly seated thermocouple or electrical noise.",
              "Re-seat the sensor, check shielding and earthing of the signal cable."),
    "drift": ("Value is drifting steadily during the run - the control loop is not settled.",
              "Let the zone stabilise and check the controller tuning (PID) before the first part."),
}
SIGNAL_ADVICE = {
    "spindle_vibration": ("Spindle vibration above 2.5 mm/s points to tool imbalance, bearing wear or a loose tool holder. On CNC-02 this matches the recent burr and runout findings.",
                          "Re-balance or replace the tool holder, check spindle bearings and runout, then re-run."),
    "light_intensity": ("Light intensity below 85% - LED ring ageing or a dirty diffuser; AOI will miss solder bridges.",
                        "Clean the diffuser, run the lighting calibration, replace the LED ring if still low."),
    "cable_loss": ("RF cable loss above 1.5 dB - loose or worn RF connector or damaged cable.",
                   "Torque the SMA connectors, replace the cable if needed and repeat cable-loss calibration."),
}


# ---------------------------------------------------------------- persistence
_lock = threading.Lock()
_cache = {}
_ready = False


def _now():
    return datetime.now(timezone.utc)


def _iso(dt=None):
    return (dt or _now()).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ensure_tables():
    global _ready
    if _ready:
        return
    ddl = [
        """CREATE TABLE IF NOT EXISTS dim_machine (
            machine_id TEXT PRIMARY KEY, machine_name TEXT, machine_type TEXT, line_id TEXT,
            part_name TEXT, protocol TEXT, endpoint TEXT, status TEXT, updated_at TIMESTAMPTZ)""",
        """CREATE TABLE IF NOT EXISTS fact_commissioning_run (
            run_id TEXT PRIMARY KEY, machine_id TEXT, reason TEXT, status TEXT, stage INT,
            created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ, released_at TIMESTAMPTZ, data JSONB)""",
        """CREATE TABLE IF NOT EXISTS fact_commissioning_check (
            id BIGSERIAL PRIMARY KEY, run_id TEXT, item_id TEXT, item_text TEXT, category TEXT,
            is_safety BOOLEAN, result TEXT, confirmed_by TEXT, confirmed_at TIMESTAMPTZ, note TEXT)""",
        """CREATE TABLE IF NOT EXISTS fact_machine_signal (
            id BIGSERIAL PRIMARY KEY, run_id TEXT, machine_id TEXT, signal_ts TIMESTAMPTZ,
            tag TEXT, value DOUBLE PRECISION)""",
    ]

    def _do():
        with engine().begin() as c:
            for d in ddl:
                c.execute(text(d))
            for mid, m in MACHINES.items():
                c.execute(text("""INSERT INTO dim_machine (machine_id, machine_name, machine_type, line_id, part_name, protocol, endpoint, status, updated_at)
                                  VALUES (:id,:n,:t,:l,:p,:pr,:e,'RUNNING',now()) ON CONFLICT (machine_id) DO NOTHING"""),
                          {"id": mid, "n": m["name"], "t": m["type_label"], "l": m["line"], "p": m["part"], "pr": m["protocol"], "e": m["endpoint"]})
    execute_with_retry(_do)
    _ready = True


def _save(run):
    run["updated_at"] = _iso()
    _cache[run["run_id"]] = run

    def _do():
        with engine().begin() as c:
            c.execute(text("""
                INSERT INTO fact_commissioning_run (run_id, machine_id, reason, status, stage, created_at, updated_at, released_at, data)
                VALUES (:id, :m, :r, :s, :st, :ca, :ua, :ra, CAST(:d AS JSONB))
                ON CONFLICT (run_id) DO UPDATE SET status=EXCLUDED.status, stage=EXCLUDED.stage,
                  updated_at=EXCLUDED.updated_at, released_at=EXCLUDED.released_at, data=EXCLUDED.data"""),
                {"id": run["run_id"], "m": run["machine_id"], "r": run["reason"], "s": run["status"], "st": run["stage"],
                 "ca": run["created_at"], "ua": run["updated_at"], "ra": run.get("released_at"), "d": json.dumps(run, default=str)})
            mstatus = {"IN_PROGRESS": "COMMISSIONING", "RELEASED": "RUNNING", "CANCELLED": "RUNNING"}.get(run["status"], "RUNNING")
            c.execute(text("UPDATE dim_machine SET status=:s, updated_at=now() WHERE machine_id=:m"), {"s": mstatus, "m": run["machine_id"]})
    execute_with_retry(_do)


def _load_all():
    _ensure_tables()

    def _do():
        with engine().connect() as c:
            return c.execute(text("SELECT data FROM fact_commissioning_run ORDER BY created_at DESC LIMIT 200")).fetchall()
    rows = execute_with_retry(_do)
    out = []
    for (d,) in rows:
        run = d if isinstance(d, dict) else json.loads(d)
        _cache[run["run_id"]] = run
        out.append(run)
    return out


def _get(run_id):
    if run_id in _cache:
        return _cache[run_id]
    _load_all()
    if run_id not in _cache:
        raise KeyError(run_id)
    return _cache[run_id]


def _log(run, who, what):
    run.setdefault("log", []).insert(0, {"ts": _iso(), "by": who or "system", "event": what})


def _rng(*parts):
    seed = int(hashlib.md5("|".join(str(p) for p in parts).encode()).hexdigest()[:8], 16)
    return random.Random(seed)


# ---------------------------------------------------------------- stage builders
def _map_tag(raw):
    words = []
    for tok in re.split(r"[._]", raw.split("s=")[-1]):
        words += ABBR.get(tok.upper(), tok.lower()).split()
    words = {w for w in words if w}
    best, score = None, 0.0
    for std in SIGNALS_ALL:
        st = set(std.replace("_", " ").split())
        if std == "following_error":
            st = {"following", "error"}
        inter = len(words & st)
        if not inter:
            continue
        s = inter / max(len(st), 1)
        if s > score:
            best, score = std, s
    return best, round(score, 2)


SIGNALS_ALL = sorted({s[0] for v in SIGNALS.values() for s in v})


def _connect_signals(run):
    m = MACHINES[run["machine_id"]]
    defs = SIGNALS[m["type"]]
    tags = []
    for std, label, unit, lo, hi, nom, noise, raw in defs:
        node = f"ns=3;s={m['name']}.{raw}" if m["protocol"].startswith("OPC") else f"{m['name'].lower()}/{raw.lower()}"
        guess, conf = _map_tag(raw)
        valid = guess in {d[0] for d in defs}
        tags.append({"raw_tag": node, "mapped_to": guess if valid else None, "confidence": conf if valid else 0,
                     "status": "auto-mapped" if valid and conf >= 0.5 else "needs review", "unit": unit})
    aux = f"ns=3;s={m['name']}.AUX_IN_07" if m["protocol"].startswith("OPC") else f"{m['name'].lower()}/aux_in_07"
    tags.append({"raw_tag": aux, "mapped_to": None, "confidence": 0, "status": "unknown", "unit": ""})
    run["signals"] = {
        "protocol": m["protocol"], "endpoint": m["endpoint"], "connected_at": _iso(),
        "expected": [{"name": d[0], "label": d[1], "unit": d[2], "low": d[3], "high": d[4]} for d in defs],
        "tags": tags,
    }


def _signal_issues(run):
    sig = run.get("signals") or {}
    mapped = {t["mapped_to"] for t in sig.get("tags", []) if t.get("mapped_to")}
    missing = [e["label"] for e in sig.get("expected", []) if e["name"] not in mapped]
    unresolved = [t["raw_tag"] for t in sig.get("tags", []) if not t.get("mapped_to") and t.get("status") != "ignored"]
    return missing, unresolved


def _learned_items(mtype):
    cats = TYPE_DEFECT_CATS.get(mtype, [])
    try:
        from .analytics import query
        rows = query("""
            SELECT d.defect_name, MODE() WITHIN GROUP (ORDER BY n.root_cause_category) AS rc, COUNT(*) AS n
            FROM fact_ncr_capa n JOIN dim_defect_code d ON d.defect_code = n.defect_code
            WHERE UPPER(d.defect_category) = ANY(:cats)
              AND n.opened_ts::timestamp >= (SELECT MAX(opened_ts::timestamp) FROM fact_ncr_capa) - INTERVAL '90 days'
            GROUP BY d.defect_name
            ORDER BY n DESC LIMIT 2
        """, {"cats": cats})
    except Exception:
        rows = []
    items = []
    for i, r in enumerate(rows):
        rc = str(r.get("rc") or "METHOD").upper()
        items.append((f"A{i+1}", "AI-learned",
                      f"{r['defect_name']} risk: {RC_MITIGATION.get(rc, RC_MITIGATION['METHOD'])} "
                      f"({r['n']} NCRs in 90 days, mostly {rc.lower()} root cause)", False))
    return items


def _build_checklist(run):
    m = MACHINES[run["machine_id"]]
    items = BASE_CHECKLIST + TYPE_CHECKLIST[m["type"]] + _learned_items(m["type"])
    run["checklist"] = [{"id": i, "category": c, "text": t, "safety": s, "status": "pending",
                         "confirmed_by": None, "confirmed_at": None, "note": ""} for i, c, t, s in items]


def _series(run, attempt):
    m = MACHINES[run["machine_id"]]
    fault = DRYRUN_FAULT.get(run["machine_id"]) if attempt == 1 else None
    rng = _rng(run["run_id"], attempt)
    out = {}
    for std, label, unit, lo, hi, nom, noise, raw in SIGNALS[m["type"]]:
        vals = [nom + rng.gauss(0, noise) for _ in range(60)]
        if fault and fault[0] == std:
            kind, span = fault[1], hi - lo
            if kind == "flatline":
                vals = [round(nom + 0.4, 3)] * 60
            elif kind == "high":
                vals = [hi + 0.36 * span + rng.gauss(0, noise) for _ in range(60)]
            elif kind == "low":
                vals = [lo - 0.5 * span + rng.gauss(0, noise) for _ in range(60)]
            elif kind == "noisy":
                vals = [nom + rng.gauss(0, noise * 9) for _ in range(60)]
            elif kind == "drift":
                vals = [nom - 0.25 * span + (0.55 * span) * k / 59 + rng.gauss(0, noise) for k in range(60)]
        out[std] = [round(v, 4) for v in vals]
    return out


def _analyse(defs, series):
    anomalies = []
    for std, label, unit, lo, hi, nom, noise, raw in defs:
        v = series[std]
        n = len(v)
        mean = sum(v) / n
        sd = math.sqrt(sum((x - mean) ** 2 for x in v) / n)
        xm = (n - 1) / 2
        slope = sum((i - xm) * (x - mean) for i, x in enumerate(v)) / sum((i - xm) ** 2 for i in range(n))
        span = hi - lo
        kind = None
        if sd < noise * 0.02:
            kind, sev = "flatline", "MAJOR"
        elif mean > hi or mean < lo:
            kind = "high" if mean > hi else "low"
            sev = "CRITICAL" if (mean - hi if mean > hi else lo - mean) > 0.1 * span else "MAJOR"
        elif abs(slope * (n - 1)) > 0.3 * span:
            kind, sev = "drift", "MAJOR"
        elif sd > noise * 4:
            kind, sev = "noisy", "MAJOR"
        if kind:
            cause, fix = SIGNAL_ADVICE.get(std, ANOMALY_ADVICE[kind]) if kind in ("high", "low") and std in SIGNAL_ADVICE else ANOMALY_ADVICE[kind]
            anomalies.append({"signal": std, "label": label, "unit": unit, "type": kind, "severity": sev,
                              "mean": round(mean, 3), "sd": round(sd, 4), "low": lo, "high": hi,
                              "likely_cause": cause, "fix": fix})
    return anomalies


def _dry_run(run, by):
    m = MACHINES[run["machine_id"]]
    defs = SIGNALS[m["type"]]
    attempt = len(run.get("dryruns", [])) + 1
    series = _series(run, attempt)
    anomalies = _analyse(defs, series)
    start = _now()
    ts_l, tag_l, val_l = [], [], []
    for std, vals in series.items():
        for i, x in enumerate(vals):
            ts_l.append(start + timedelta(seconds=i)); tag_l.append(std); val_l.append(float(x))
    try:
        def _do():
            with engine().begin() as c:
                c.execute(text("""INSERT INTO fact_machine_signal (run_id, machine_id, signal_ts, tag, value)
                                  SELECT :r, :m, t.ts, t.tag, t.v
                                  FROM unnest(CAST(:ts AS timestamptz[]), CAST(:tags AS text[]), CAST(:vals AS float8[])) AS t(ts, tag, v)"""),
                          {"r": run["run_id"], "m": run["machine_id"], "ts": ts_l, "tags": tag_l, "vals": val_l})
        execute_with_retry(_do)
    except Exception:
        pass
    summary = []
    for std, label, unit, lo, hi, nom, noise, raw in defs:
        v = series[std]
        summary.append({"name": std, "label": label, "unit": unit, "low": lo, "high": hi,
                        "mean": round(sum(v) / len(v), 3), "min": round(min(v), 3), "max": round(max(v), 3),
                        "points": v[::2], "status": next((a["severity"] for a in anomalies if a["signal"] == std), "OK")})
    run.setdefault("dryruns", []).append({"attempt": attempt, "ts": _iso(), "by": by, "signals": summary, "anomalies": anomalies})
    _log(run, by, f"Dry run {attempt}: {len(anomalies)} anomal{'y' if len(anomalies) == 1 else 'ies'} found")


def _build_baseline(run):
    m = MACHINES[run["machine_id"]]
    drift = BASELINE_DRIFT.get(run["machine_id"])
    source = (f"Sister machine {MACHINES[m['sister']]['name']} (released, same part)" if m.get("sister")
              else f"Approved golden recipe {m['recipe']}")
    params = []
    for name, label, unit, golden, tol in RECIPES[m["type"]]:
        actual = golden
        if drift and drift[0] == name:
            actual = golden + drift[1] if name == "tool_offset_z" else round(golden * drift[1], 4)
        out = abs(actual - golden) > tol + 1e-9
        params.append({"name": name, "label": label, "unit": unit, "golden": golden, "actual": actual, "tolerance": tol,
                       "deviation_pct": round(100 * (actual - golden) / golden, 1) if golden else None,
                       "status": "DRIFT" if out else "OK", "resolution": None})
    run["baseline"] = {"source": source, "params": params}


def _drift_advice(p, mtype):
    hints = {
        "feed_rate": "Higher feed rate raises cutting load and leaves burrs on bosses and edges.",
        "tool_offset_z": "Tool offset error shifts the Z depth and takes the frame thickness out of tolerance.",
        "hold_pressure_set": "Low hold pressure causes short shots and sink marks at the far corner.",
        "cooling_time_set": "Short cooling time lets the lens warp and traps particles at the gate.",
        "threshold_bridge": "A looser bridge threshold lets solder bridges pass AOI undetected.",
        "cable_loss_comp": "Wrong cable-loss compensation shifts every RF reading and passes bad antennas.",
    }
    return hints.get(p["name"], "Outside the golden tolerance; set it back to the golden value on the HMI.")


def _start_fai(run, by):
    m = MACHINES[run["machine_id"]]
    attempt = len(run.get("fai_runs", [])) + 1
    kept = [p for p in run["baseline"]["params"] if p.get("resolution") == "justified"]
    label, unit, nom, tol = CRITICAL_DIM[m["reference"]]
    rng = _rng(run["run_id"], "fai", attempt)
    # simulated measurements standardised to the process the recipe produces:
    # golden recipe -> centred, Cpk about 1.5; kept deviation -> off-centre, Cpk about 0.7
    sigma = tol / (3 * 1.6)
    offset = (0.55 if kept else 0.05) * tol
    z = [rng.gauss(0, 1) for _ in range(30)]
    zm = sum(z) / 30
    zs = math.sqrt(sum((x - zm) ** 2 for x in z) / 29) or 1
    values = [round(nom + offset + sigma * (x - zm) / zs, 4) for x in z]
    mean = sum(values) / len(values)
    sd = math.sqrt(sum((x - mean) ** 2 for x in values) / (len(values) - 1))
    usl, lsl = nom + tol, nom - tol
    cpk = min(usl - mean, mean - lsl) / (3 * sd) if sd else 0
    articles = []
    for k in range(1, 6):
        defect = bool(kept) and k == 3
        articles.append({"no": k, "serial": f"FA-{m['name']}-{run['run_id'][-4:].upper()}-{attempt}{k:02d}",
                         "image": m["fai_defect"] if defect else f"{m['reference']}_golden.png",
                         "verdict": None, "similarity": None, "regions": None, "top_defect": None})
    run.setdefault("fai_runs", []).append({
        "attempt": attempt, "ts": _iso(), "by": by, "articles": articles,
        "dimension": {"label": label, "unit": unit, "nominal": nom, "tolerance": tol, "lsl": lsl, "usl": usl,
                      "values": values, "mean": round(mean, 4), "sd": round(sd, 5), "cpk": round(cpk, 2)},
        "linked_deviation": [p["label"] for p in kept],
    })
    _log(run, by, f"First-article inspection {attempt} started: 5 visual + 30 measured parts")


def _fai(run):
    return (run.get("fai_runs") or [None])[-1]


def _fai_status(run):
    f = _fai(run)
    if not f:
        return "NOT_STARTED"
    if any(a["verdict"] is None for a in f["articles"]):
        return "VISUAL_PENDING"
    vis_ok = all(a["verdict"] == "PASS" for a in f["articles"])
    cpk_ok = f["dimension"]["cpk"] >= run["gate"]["cpk_min"]
    return "PASS" if vis_ok and cpk_ok else "FAIL"


def _gate(run):
    cl = run.get("checklist") or []
    done = [i for i in cl if i["status"] in ("ok", "na")]
    dr = (run.get("dryruns") or [None])[-1]
    open_anoms = [a for a in (dr or {}).get("anomalies", []) if a["severity"] in ("CRITICAL", "MAJOR")]
    drifts = [p for p in (run.get("baseline") or {}).get("params", []) if p["status"] == "DRIFT" and not p.get("resolution")]
    f = _fai(run)
    fs = _fai_status(run)
    so = run.get("signoff", {})
    crit = [
        {"id": "checklist", "label": "Pre-start checklist complete", "ok": bool(cl) and len(done) == len(cl),
         "value": f"{len(done)}/{len(cl)}" if cl else "not started"},
        {"id": "signals", "label": "Signals connected and mapped", "ok": bool(run.get("signals")) and not any(_signal_issues(run)),
         "value": "mapped" if run.get("signals") and not any(_signal_issues(run)) else "open items"},
        {"id": "alarms", "label": "No critical or major signal anomalies", "ok": bool(dr) and not open_anoms,
         "value": f"{len(open_anoms)} open" if dr else "dry run not done"},
        {"id": "baseline", "label": "Recipe matches baseline (or deviation approved)", "ok": bool(run.get("baseline")) and not drifts,
         "value": f"{len(drifts)} drift open" if run.get("baseline") else "not checked"},
        {"id": "fai", "label": f"First articles pass visual inspection ({run['gate']['fai_samples']} parts)",
         "ok": bool(f) and all(a["verdict"] == "PASS" for a in f["articles"]),
         "value": (f"{sum(1 for a in f['articles'] if a['verdict'] == 'PASS')}/{len(f['articles'])}" if f else "not run")},
        {"id": "cpk", "label": f"Process capability Cpk ≥ {run['gate']['cpk_min']}", "ok": bool(f) and f["dimension"]["cpk"] >= run["gate"]["cpk_min"],
         "value": f"{f['dimension']['cpk']:.2f}" if f else "-"},
        {"id": "signoff", "label": "Maintenance and quality sign-off", "ok": bool(so.get("maintenance")) and bool(so.get("quality")),
         "value": f"{int(bool(so.get('maintenance'))) + int(bool(so.get('quality')))}/2"},
    ]
    return crit, fs


def _agent(run):
    """What the commissioning agent says about the current state."""
    st = run["stage"]
    m = MACHINES[run["machine_id"]]
    blocking, findings, nxt = [], [], []
    if run["status"] == "RELEASED":
        return {"headline": f"{m['name']} is released. Early-life watch runs until {run.get('watch_until', '')[:16].replace('T', ' ')} UTC.",
                "recommendation": "RELEASED", "blocking": [], "findings": [], "next": ["Watch scrap rate and signals against the commissioning baseline."]}
    if st == 2:
        missing, unresolved = _signal_issues(run)
        if not run.get("signals"):
            nxt.append(f"Connect to {m['name']} over {m['protocol']} to discover its tags.")
        else:
            auto = sum(1 for t in run["signals"]["tags"] if t["status"] == "auto-mapped")
            findings.append(f"{auto} of {len(run['signals']['tags'])} tags mapped automatically from their PLC names.")
            blocking += [f"Expected signal not found: {x}" for x in missing]
            blocking += [f"Unknown tag {x.split('.')[-1].split('/')[-1]}: map it or mark it ignored" for x in unresolved]
    if st == 3:
        cl = run["checklist"]
        pend = [i for i in cl if i["status"] == "pending"]
        fails = [i for i in cl if i["status"] == "fail"]
        safety_p = [i for i in pend if i["safety"]]
        learned = [i for i in cl if i["category"] == "AI-learned"]
        if learned:
            findings.append(f"{len(learned)} check(s) added from NCR history of similar defects.")
        blocking += [f"Failed: {i['text']}" for i in fails]
        if safety_p:
            blocking.append(f"{len(safety_p)} safety check(s) still need a named person to confirm.")
        if pend:
            nxt.append(f"{len(pend)} of {len(cl)} checks still pending.")
    if st == 4:
        dr = (run.get("dryruns") or [None])[-1]
        if not dr:
            nxt.append("Run the machine without parts for 60 s to check every signal.")
        else:
            for a in dr["anomalies"]:
                (blocking if a["severity"] in ("CRITICAL", "MAJOR") else findings).append(
                    f"{a['label']}: {a['type']} (mean {a['mean']} {a['unit']}, range {a['low']}-{a['high']}). {a['likely_cause']}")
                nxt.append(a["fix"])
            if not dr["anomalies"]:
                findings.append(f"All {len(dr['signals'])} signals stable and inside their ranges.")
            elif blocking:
                nxt.append("After the fix, run the dry run again.")
    if st == 5:
        b = run["baseline"]
        for p in b["params"]:
            if p["status"] == "DRIFT" and not p.get("resolution"):
                blocking.append(f"{p['label']} is {p['actual']} {p['unit']} vs golden {p['golden']} (±{p['tolerance']}). {_drift_advice(p, m['type'])}")
        if not blocking:
            findings.append("Recipe matches the baseline.")
        findings.append(f"Compared with: {b['source']}.")
    if st == 6:
        f = _fai(run)
        fs = _fai_status(run)
        if not f:
            nxt.append("Start first-article inspection: 5 parts visually inspected, 30 parts measured for Cpk.")
        else:
            d = f["dimension"]
            findings.append(f"{d['label']}: mean {d['mean']} {d['unit']}, Cpk {d['cpk']:.2f} (minimum {run['gate']['cpk_min']}).")
            bad = [a for a in f["articles"] if a["verdict"] and a["verdict"] != "PASS"]
            for a in bad:
                blocking.append(f"Part {a['no']} ({a['serial']}) failed visual inspection: {a.get('top_defect') or 'defect found'}.")
            if d["cpk"] < run["gate"]["cpk_min"]:
                blocking.append(f"Cpk {d['cpk']:.2f} is below {run['gate']['cpk_min']} - the process is off-centre.")
            if fs == "FAIL" and f.get("linked_deviation"):
                nxt.append(f"Likely cause: the recipe deviation kept at stage 5 ({', '.join(f['linked_deviation'])}). Correct it to golden and repeat the first-article run.")
            if fs == "VISUAL_PENDING":
                nxt.append("Visual inspection of the first articles is running.")
    if st == 7:
        crit, _ = _gate(run)
        blocking += [f"{c['label']} ({c['value']})" for c in crit if not c["ok"] and c["id"] != "signoff"]
        if not run.get("signoff", {}).get("maintenance"):
            nxt.append("Maintenance sign-off needed.")
        if not run.get("signoff", {}).get("quality"):
            nxt.append("Quality sign-off needed.")
    rec = "HOLD" if blocking else ("READY" if st == 7 else "CONTINUE")
    head = {
        "HOLD": f"{len(blocking)} item(s) block {STAGE_LABEL[st].lower()}.",
        "READY": "All gate criteria met. Recommend release after both sign-offs.",
        "CONTINUE": f"{STAGE_LABEL[st]}: nothing blocking.",
    }[rec]
    return {"headline": head, "recommendation": rec, "blocking": blocking, "findings": findings, "next": nxt}


def _early_life(run):
    if run["status"] != "RELEASED" or not run.get("released_at"):
        return None
    rel = datetime.strptime(run["released_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    hours = max(1, min(72, int((_now() - rel).total_seconds() // 3600) + 1))
    rng = _rng(run["run_id"], "watch")
    base = 1.2
    pts = [{"hour": h, "scrap_pct": round(max(0, base + rng.gauss(0, 0.35) + (0.6 if h <= 2 else 0)), 2)} for h in range(1, hours + 1)]
    last = pts[-3:]
    avg = sum(p["scrap_pct"] for p in last) / len(last)
    return {"baseline_scrap_pct": base, "points": pts, "alert": avg > 2 * base,
            "watch_until": run.get("watch_until"), "hours_elapsed": hours}


def _view(run):
    crit, fs = _gate(run)
    m = MACHINES[run["machine_id"]]
    out = dict(run)
    out["machine"] = {"id": run["machine_id"], **{k: m[k] for k in ("name", "type", "type_label", "line", "part", "reference", "protocol", "endpoint", "recipe")},
                      "sister": MACHINES[m["sister"]]["name"] if m.get("sister") else None}
    out["stages"] = [{"no": n, "key": k, "label": l,
                      "state": "done" if n < run["stage"] or run["status"] == "RELEASED" else "current" if n == run["stage"] else "todo"}
                     for n, k, l in STAGES]
    out["gate_criteria"] = crit
    out["fai_status"] = fs
    out["agent"] = _agent(run)
    out["early_life"] = _early_life(run)
    out["signal_issues"] = dict(zip(("missing", "unresolved"), _signal_issues(run))) if run.get("signals") else None
    return out


def _summary(run):
    return {"run_id": run["run_id"], "machine_id": run["machine_id"], "machine": MACHINES[run["machine_id"]]["name"],
            "part": MACHINES[run["machine_id"]]["part"], "reason": run["reason"], "status": run["status"],
            "stage": run["stage"], "stage_label": STAGE_LABEL[run["stage"]], "created_at": run["created_at"],
            "released_at": run.get("released_at"), "watch_until": run.get("watch_until"),
            "blocked": _agent(run)["recommendation"] == "HOLD" and run["status"] == "IN_PROGRESS"}



# Plant users who can act on a bring-up. `signs` = sign-off role they may give at the release gate.
USERS = [
    {"name": "Ravi Kumar", "role": "Maintenance Engineer", "dept": "Maintenance", "signs": "maintenance"},
    {"name": "Arjun Mehta", "role": "Maintenance Technician", "dept": "Maintenance", "signs": "maintenance"},
    {"name": "Priya Nair", "role": "Quality Engineer", "dept": "Quality", "signs": "quality"},
    {"name": "Meera Iyer", "role": "Quality Manager", "dept": "Quality", "signs": "quality"},
    {"name": "Karthik Rao", "role": "Process Engineer", "dept": "Engineering", "signs": None},
    {"name": "Divya Sharma", "role": "Production Supervisor", "dept": "Production", "signs": None},
]
_USER_BY_NAME = {u["name"].lower(): u for u in USERS}

# ---------------------------------------------------------------- public API
def list_machines():
    runs = _load_all()
    latest = {}
    for r in runs:
        latest.setdefault(r["machine_id"], r)
    out = []
    for mid, m in MACHINES.items():
        r = latest.get(mid)
        out.append({"id": mid, **{k: m[k] for k in ("name", "type", "type_label", "line", "part", "protocol", "recipe")},
                    "sister": MACHINES[m["sister"]]["name"] if m.get("sister") else None,
                    "latest_run": _summary(r) if r else None})
    return {"machines": out, "reasons": REASONS, "users": USERS}


def list_runs(limit=50):
    return [_summary(r) for r in _load_all()[:limit]]


def summary():
    runs = _load_all()
    latest = {}
    for r in runs:
        latest.setdefault(r["machine_id"], r)
    now = _iso()
    active = [r for r in latest.values() if r["status"] == "IN_PROGRESS"]
    watch = [r for r in latest.values() if r["status"] == "RELEASED" and (r.get("watch_until") or "") > now]
    return {"in_commissioning": len(active), "blocked": sum(1 for r in active if _summary(r)["blocked"]),
            "early_life_watch": len(watch), "released_total": sum(1 for r in runs if r["status"] == "RELEASED"),
            "active": [_summary(r) for r in active]}


def machine_states():
    """Used by the Live Shop-Floor feed to show commissioning machines."""
    try:
        s = summary()
        runs = list(_cache.values())
    except Exception:
        return {}
    latest = {}
    for r in sorted(runs, key=lambda x: x["created_at"], reverse=True):
        latest.setdefault(r["machine_id"], r)
    now = _iso()
    out = {}
    for mid, r in latest.items():
        if r["status"] == "IN_PROGRESS":
            out[mid] = {"state": "COMMISSIONING", "run_id": r["run_id"], "stage": r["stage"], "stage_label": STAGE_LABEL[r["stage"]]}
        elif r["status"] == "RELEASED" and (r.get("watch_until") or "") > now:
            out[mid] = {"state": "EARLY_LIFE_WATCH", "run_id": r["run_id"], "watch_until": r["watch_until"]}
    return out


def get_run(run_id):
    return _view(_get(run_id))


def create_run(machine_id, reason, requested_by, recipe=None, notes=""):
    if machine_id not in MACHINES:
        raise ValueError("Unknown machine")
    if reason not in REASONS:
        raise ValueError("Unknown reason")
    if not (requested_by or "").strip():
        raise ValueError("Enter who is requesting the bring-up")
    _load_all()
    for r in _cache.values():
        if r["machine_id"] == machine_id and r["status"] == "IN_PROGRESS":
            raise ValueError(f"{MACHINES[machine_id]['name']} already has a bring-up in progress")
    m = MACHINES[machine_id]
    run = {
        "run_id": "BU-" + datetime.now().strftime("%y%m%d") + "-" + uuid.uuid4().hex[:4].upper(),
        "machine_id": machine_id, "reason": reason, "status": "IN_PROGRESS", "stage": 2,
        "created_at": _iso(), "updated_at": _iso(), "released_at": None,
        "register": {"requested_by": requested_by.strip(), "recipe": recipe or m["recipe"], "part": m["part"], "notes": notes,
                     "prefilled_from": (f"Sister machine {MACHINES[m['sister']]['name']}" if m.get("sister") else f"Approved recipe {m['recipe']}")},
        "gate": {"cpk_min": 1.33, "fai_samples": 5},
        "signoff": {}, "log": [],
    }
    _log(run, requested_by, f"Bring-up registered: {reason}")
    _connect_signals(run)
    _log(run, "agent", f"Connected over {m['protocol']}; {len(run['signals']['tags'])} tags discovered")
    with _lock:
        _save(run)
    return _view(run)


def action(run_id, body):
    run = _get(run_id)
    if run["status"] != "IN_PROGRESS" and body.get("action") not in ("report",):
        raise ValueError("This bring-up is closed")
    a = body.get("action")
    who = (body.get("by") or "").strip()

    if a == "map_tag":
        tag = next((t for t in run["signals"]["tags"] if t["raw_tag"] == body.get("raw_tag")), None)
        if not tag:
            raise ValueError("Tag not found")
        target = body.get("mapped_to")
        if target == "__ignore__":
            tag.update({"mapped_to": None, "status": "ignored", "confidence": 0})
        else:
            if target not in {e["name"] for e in run["signals"]["expected"]}:
                raise ValueError("Unknown signal")
            tag.update({"mapped_to": target, "status": "manual", "confidence": 1})
        _log(run, who, f"Tag {tag['raw_tag']} -> {tag['mapped_to'] or 'ignored'}")

    elif a == "reconnect":
        _connect_signals(run)
        _log(run, who, "Signals re-discovered")

    elif a == "check":
        item = next((i for i in run["checklist"] if i["id"] == body.get("item_id")), None)
        if not item:
            raise ValueError("Checklist item not found")
        status = body.get("status")
        if status not in ("ok", "fail", "na", "pending"):
            raise ValueError("Bad status")
        if item["safety"] and status == "na":
            raise ValueError("Safety checks cannot be marked not applicable")
        if status != "pending" and not who:
            raise ValueError("Enter your name to confirm this check")
        item.update({"status": status, "confirmed_by": who if status != "pending" else None,
                     "confirmed_at": _iso() if status != "pending" else None, "note": body.get("note") or item["note"]})
        try:
            def _do():
                with engine().begin() as c:
                    c.execute(text("""INSERT INTO fact_commissioning_check (run_id, item_id, item_text, category, is_safety, result, confirmed_by, confirmed_at, note)
                                      VALUES (:r,:i,:t,:c,:s,:res,:b,now(),:n)"""),
                              {"r": run_id, "i": item["id"], "t": item["text"], "c": item["category"], "s": item["safety"],
                               "res": status, "b": who, "n": item["note"]})
            execute_with_retry(_do)
        except Exception:
            pass
        _log(run, who, f"Check {item['id']} -> {status}")

    elif a == "dryrun":
        _dry_run(run, who or "agent")

    elif a == "baseline":
        p = next((x for x in run["baseline"]["params"] if x["name"] == body.get("param")), None)
        if not p or p["status"] != "DRIFT":
            raise ValueError("Nothing to resolve for this parameter")
        if not who:
            raise ValueError("Enter your name")
        if body.get("resolution") == "corrected":
            p.update({"actual": p["golden"], "status": "OK", "resolution": "corrected", "resolved_by": who})
            _log(run, who, f"{p['label']} set to golden {p['golden']} {p['unit']} on the HMI")
        elif body.get("resolution") == "justified":
            if not (body.get("note") or "").strip():
                raise ValueError("A deviation needs a written reason")
            p.update({"resolution": "justified", "resolved_by": who, "note": body["note"]})
            _log(run, who, f"{p['label']} deviation kept: {body['note']}")
        else:
            raise ValueError("Bad resolution")

    elif a == "fai_start":
        _start_fai(run, who or "agent")

    elif a == "fai_visual":
        f = _fai(run)
        if not f:
            raise ValueError("Start first-article inspection first")
        for res in body.get("results") or []:
            art = next((x for x in f["articles"] if x["no"] == res.get("no")), None)
            if art:
                art.update({"verdict": res.get("verdict"), "similarity": res.get("similarity"),
                            "regions": res.get("regions"), "top_defect": res.get("top_defect")})
        _log(run, "agent", f"Visual inspection recorded for {len(body.get('results') or [])} first articles")

    elif a == "fai_fix_rerun":
        for p in run["baseline"]["params"]:
            if p.get("resolution") == "justified":
                p.update({"actual": p["golden"], "status": "OK", "resolution": "corrected", "resolved_by": who or "agent"})
                _log(run, who, f"{p['label']} corrected to golden after first-article failure")
        _start_fai(run, who or "agent")

    elif a == "signoff":
        role = body.get("role")
        if role not in ("maintenance", "quality"):
            raise ValueError("Bad role")
        if not who:
            raise ValueError("Enter your name to sign off")
        user = _USER_BY_NAME.get(who.lower())
        if not user:
            raise ValueError("Choose a registered user to sign off")
        if user["signs"] != role:
            raise ValueError(f"{user['name']} ({user['role']}) cannot give the {role} sign-off - it needs a {role} user")
        other = run["signoff"].get("quality" if role == "maintenance" else "maintenance")
        if other and other["by"].lower() == who.lower():
            raise ValueError("Maintenance and quality sign-off must be two different people")
        crit, _ = _gate(run)
        if any(not c["ok"] for c in crit if c["id"] != "signoff"):
            raise ValueError("Sign-off opens when all other gate criteria are met")
        run["signoff"][role] = {"by": who, "ts": _iso(), "note": body.get("note") or ""}
        _log(run, who, f"{role.title()} sign-off")

    elif a == "complete_stage":
        st = run["stage"]
        ag = _agent(run)
        if st == 3 and any(i["status"] not in ("ok", "na") for i in run["checklist"]):
            raise ValueError("Every checklist item must be OK or not applicable")
        if st == 4 and not run.get("dryruns"):
            raise ValueError("Run the dry run first")
        if st == 6 and _fai_status(run) != "PASS":
            raise ValueError("First-article inspection has not passed")
        if ag["blocking"] and st < 7:
            raise ValueError("Resolve the blocking items first")
        if st >= 7:
            raise ValueError("Use release at the last stage")
        run["stage"] = st + 1
        if run["stage"] == 3 and not run.get("checklist"):
            _build_checklist(run)
        if run["stage"] == 5 and not run.get("baseline"):
            _build_baseline(run)
        _log(run, who, f"Stage {st} complete: {STAGE_LABEL[st]}")

    elif a == "release":
        crit, _ = _gate(run)
        if any(not c["ok"] for c in crit):
            raise ValueError("All gate criteria and both sign-offs are needed to release")
        run.update({"status": "RELEASED", "released_at": _iso(), "watch_until": _iso(_now() + timedelta(hours=72))})
        run["report"] = build_report(run)
        _log(run, who or run["signoff"]["quality"]["by"], "Released to production; 72 h early-life watch started")

    elif a == "cancel":
        run["status"] = "CANCELLED"
        _log(run, who, f"Bring-up cancelled: {body.get('note') or 'no reason given'}")

    else:
        raise ValueError("Unknown action")

    with _lock:
        _save(run)
    return _view(run)


def build_report(run):
    m = MACHINES[run["machine_id"]]
    crit, fs = _gate(run)
    f = _fai(run)
    dr = run.get("dryruns") or []
    lines = [
        f"Machine: {m['name']} ({m['type_label']}), {m['line']} - part: {m['part']}",
        f"Reason: {run['reason']}; requested by {run['register']['requested_by']} on {run['created_at'][:10]}",
        f"Signals: {len([t for t in run['signals']['tags'] if t.get('mapped_to')])} tags mapped over {m['protocol']}",
        f"Checklist: {sum(1 for i in run.get('checklist', []) if i['status'] in ('ok', 'na'))}/{len(run.get('checklist', []))} complete, "
        f"{sum(1 for i in run.get('checklist', []) if i['safety'])} safety checks confirmed by named people",
        f"Dry runs: {len(dr)}; anomalies found and fixed: " + ", ".join(f"{a['label']} ({a['type']})" for d in dr[:-1] for a in d["anomalies"]) if len(dr) > 1 else f"Dry runs: {len(dr)}; no open anomalies",
        "Recipe: " + (", ".join(f"{p['label']} {p['resolution']}" for p in run.get('baseline', {}).get('params', []) if p.get('resolution')) or "matched baseline"),
        (f"First articles: {sum(1 for a in f['articles'] if a['verdict'] == 'PASS')}/{len(f['articles'])} passed visual inspection; "
         f"{f['dimension']['label']} Cpk {f['dimension']['cpk']:.2f} after {len(run.get('fai_runs', []))} run(s)") if f else "First articles: not run",
        "Sign-off: " + ", ".join(f"{k} {v['by']}" for k, v in run.get("signoff", {}).items()),
    ]
    return {"generated_at": _iso(), "recommendation": "RELEASE" if all(c["ok"] for c in crit) else "HOLD",
            "lines": lines, "criteria": crit, "narrative": None}


def ai_report(run_id):
    run = _get(run_id)
    rep = run.get("report") or build_report(run)
    try:
        from .config import get_config
        if not get_config().get("domo_token"):
            rep["narrative"] = None
            rep["note"] = "AI service not configured; showing the rule-based report."
            return rep
        from .domo_llm import DomoTextLLM
        prompt = ("You are the Machine Bring-Up & Commissioning agent in a smartphone factory. Write a short commissioning "
                  "summary for the plant manager (max 90 words, plain text, no headings) from these facts. Mention the "
                  "issues found and how they were fixed, the capability result and the recommendation. Do not invent "
                  "numbers.\nFacts:\n" + "\n".join(rep["lines"]) + f"\nRecommendation: {rep['recommendation']}")
        rep["narrative"] = DomoTextLLM(temperature=0.2, max_tokens=400).invoke(prompt).strip()
        rep["note"] = None
    except Exception as e:
        rep["narrative"] = None
        rep["note"] = f"AI unavailable ({str(e)[:100]}); showing the rule-based report."
    run["report"] = rep
    with _lock:
        _save(run)
    return rep
