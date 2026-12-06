"""Root-cause advisor: live 5M (Ishikawa) evidence per recorded root-cause category,
with data-driven improvement suggestions and optional AI recommendations.

Advisory only: suggestions are recommendations for authorised quality personnel. The
recorded root-cause category comes from the NCR/CAPA source records and is not an
independently verified causal finding.
"""
import json
import re
from datetime import datetime

from .analytics import query
from .config import get_config

CATEGORIES = ["MANPOWER", "MACHINE", "MATERIAL", "METHOD", "ENVIRONMENT"]
OPEN_SQL = "UPPER(COALESCE(n.capa_status,'')) NOT IN ('CLOSED','VERIFIED')"

# Base CTE: NCRs joined to their inspection context, optionally scoped to one defect code.
BASE = """
WITH n AS (
    SELECT n.ncr_id, n.opened_ts, n.defect_code, UPPER(n.root_cause_category) AS cat,
           n.containment_action, n.owner_id, n.capa_due_date, n.capa_status, n.effectiveness_check,
           i.line_id, i.station_id, i.plant_id, i.inspector_id, i.product_id, i.serial_number,
           i.measurement_value, i.spec_min, i.spec_max, i.inspection_stage
    FROM fact_ncr_capa n
    LEFT JOIN fact_quality_inspection i ON i.inspection_id = n.inspection_id
    WHERE (CAST(:code AS text) IS NULL OR n.defect_code = CAST(:code AS text))
), ref AS (SELECT MAX(opened_ts::timestamp) AS t FROM n)
"""


def _top(dim, params, limit=3):
    """Top `limit` values of a dimension per category, as {cat: [{value, count}]}."""
    rows = query(BASE + f"""
        SELECT cat, {dim} AS value, cnt FROM (
            SELECT cat, {dim}, COUNT(*) AS cnt,
                   ROW_NUMBER() OVER (PARTITION BY cat ORDER BY COUNT(*) DESC, {dim}) AS rn
            FROM n WHERE {dim} IS NOT NULL GROUP BY cat, {dim}
        ) x WHERE rn <= {limit} ORDER BY cat, cnt DESC
    """, params)
    out = {}
    for r in rows:
        out.setdefault(r["cat"], []).append({"value": r["value"], "count": int(r["cnt"])})
    return out


def _pct(a, b):
    return round(100.0 * a / b, 1) if b else 0.0


def _first(lst, key="value", default=None):
    return lst[0][key] if lst else default


def _suggestions(cat, s, defect_name):
    """Rule-based, evidence-linked suggestions for one 5M category."""
    st, ln, insp = s["top_stations"], s["top_lines"], s["top_inspectors"]
    cont = s["top_containment"]
    top_station, top_line = _first(st), _first(ln)
    open_c, overdue, total = s["open_count"], s["overdue_count"], s["ncr_count"]
    scope = f" for {defect_name}" if defect_name else ""
    st_share = _pct(st[0]["count"], total) if st else 0
    out = []

    def add(priority, title, detail, owner):
        out.append({"priority": priority, "title": title, "detail": detail, "owner": owner})

    if cat == "MANPOWER":
        if top_station:
            add("HIGH", f"Re-certify operators on {top_station}",
                f"{top_station} carries {st[0]['count']} of {total} manpower NCRs{scope} ({st_share}%). "
                "Run a skills-matrix check and hands-on re-certification for every operator rostered there.",
                "Production supervisor")
        if insp:
            add("MEDIUM", "Calibrate inspector judgement",
                f"Inspector {insp[0]['value']} recorded {insp[0]['count']} of these NCRs. Run a gauge R&R / "
                "attribute agreement study with boundary samples to separate operator error from inspection drift.",
                "Quality engineer")
        add("MEDIUM", "Visual work instructions and poka-yoke",
            "Replace text-only work instructions with photo/video OPL sheets at the station and add error-proofing "
            "(fixtures, sensors, interlocks) on the step most often linked to the defect.", "Process engineer")
        add("LOW", "Shift-handover and fatigue controls",
            "Add a defect-focused handover checklist and rotate operators off repetitive manual steps every 2 hours.",
            "Line leader")
    elif cat == "MACHINE":
        if top_station:
            add("HIGH", f"Preventive-maintenance audit on {top_station}",
                f"{top_station} accounts for {st_share}% of machine NCRs{scope}. Check PM history, nozzle/feeder, "
                "fixture wear and calibration status; pull it forward if PM is overdue.", "Maintenance lead")
        if top_line:
            add("MEDIUM", f"Machine capability study on line {top_line}",
                f"Line {top_line} has {ln[0]['count']} machine NCRs. Run a Cmk study on the critical parameter and "
                "trend OEE/minor stoppages against the NCR timestamps.", "Process engineer")
        add("MEDIUM", "Predictive monitoring",
            "Stream spindle/servo vibration, temperature and placement-offset data into SPC charts with alarm limits "
            "so drift is caught before parts fail inspection.", "Automation engineer")
        add("LOW", "Spare-part and fixture life tracking",
            "Track cycle counts on nozzles, stencils and fixtures and replace them on usage, not on failure.",
            "Maintenance planner")
    elif cat == "MATERIAL":
        sup, lot = s.get("top_suppliers") or [], s.get("top_lots") or []
        if sup:
            add("HIGH", f"Supplier quality alert to {sup[0]['value']}",
                f"{sup[0]['value']} supplied components to {sup[0]['count']} units linked to material NCRs{scope}. "
                "Raise a SCAR, request 8D and tighten incoming inspection (AQL) for this supplier.",
                "Supplier quality engineer")
        if lot:
            add("HIGH", f"Hold and trace lot {lot[0]['value']}",
                f"Lot {lot[0]['value']} appears in {lot[0]['count']} affected units. Verify containment of the "
                "remaining stock and trace forward through genealogy.", "Materials / QA")
        add("MEDIUM", "Incoming-inspection sampling plan",
            "Switch the affected part numbers to tightened sampling until 5 consecutive lots pass; check "
            "storage conditions (MSL, humidity, ESD) for the material.", "IQC lead")
        add("LOW", "Dual-source critical components",
            "Qualify a second source for parts with repeated material NCRs to reduce supply-quality risk.",
            "Procurement")
    elif cat == "METHOD":
        if top_station:
            add("HIGH", f"Process-parameter review on {top_station}",
                f"{top_station} leads method NCRs{scope} ({st_share}%). Compare the running recipe and parameters "
                "against the released spec revision and lock parameters in the MES.", "Process engineer")
        add("MEDIUM", "Update SOP / PFMEA",
            "Re-run the PFMEA for this defect mode, update the SOP with the corrected sequence, and train the line "
            "on the revision.", "Quality engineer")
        add("MEDIUM", "Standardise across lines",
            "Compare methods between the best and worst performing lines and copy the best practice (layered process "
            "audits weekly).", "Manufacturing engineering")
        add("LOW", "Design-of-experiments",
            "Run a short DOE on the 2-3 parameters most associated with the defect to find a robust window.",
            "Process engineer")
    elif cat == "ENVIRONMENT":
        add("HIGH", "Environmental monitoring at the affected area",
            (f"Install or review temperature, humidity and ESD logging at {top_station}" if top_station else
             "Review temperature, humidity and ESD logs in the affected area")
            + f" and correlate excursions with NCR timestamps{scope}.", "Facilities / EHS")
        add("MEDIUM", "Cleanroom and particulate control",
            "Check particle counts, filter changes and gowning compliance; dust and contamination drive cosmetic and "
            "optical defects.", "Facilities")
        add("MEDIUM", "ESD audit",
            "Audit wrist straps, ionisers, grounding mats and ESD flooring on the affected line.", "ESD coordinator")
        add("LOW", "Material storage conditions",
            "Verify dry-cabinet / MSL storage and floor-life tracking for moisture-sensitive parts.", "Stores")

    if overdue:
        out.insert(0, {"priority": "HIGH", "title": f"Clear {overdue} overdue CAPA(s)",
                       "detail": f"{overdue} of {open_c} open {cat.lower()} CAPAs are past their due date. "
                                 "Escalate to owners and agree new commit dates.",
                       "owner": "Quality manager"})
    if cont:
        out.append({"priority": "LOW", "title": "Review containment effectiveness",
                    "detail": f"Most-used containment is {cont[0]['value'].replace('_', ' ').lower()} "
                              f"({cont[0]['count']} NCRs). Confirm it is stopping escapes, not only sorting them.",
                    "owner": "QA"})
    return out


def advisor(defect_code=None):
    code = defect_code or None
    p = {"code": code}

    stats = query(BASE + f"""
        SELECT cat,
               COUNT(*) AS ncr_count,
               COUNT(*) FILTER (WHERE {OPEN_SQL.replace('n.', '')}) AS open_count,
               COUNT(*) FILTER (WHERE {OPEN_SQL.replace('n.', '')}
                                  AND capa_due_date IS NOT NULL AND capa_due_date::date < CURRENT_DATE) AS overdue_count,
               COUNT(*) FILTER (WHERE UPPER(effectiveness_check) = 'EFFECTIVE') AS effective_count,
               COUNT(*) FILTER (WHERE opened_ts::timestamp > (SELECT t FROM ref) - INTERVAL '24 hours') AS last_24h,
               COUNT(*) FILTER (WHERE opened_ts::timestamp <= (SELECT t FROM ref) - INTERVAL '24 hours'
                                  AND opened_ts::timestamp > (SELECT t FROM ref) - INTERVAL '48 hours') AS prev_24h,
               COUNT(*) FILTER (WHERE opened_ts::timestamp > (SELECT t FROM ref) - INTERVAL '7 days') AS last_7d,
               COUNT(DISTINCT station_id) AS stations,
               COUNT(DISTINCT line_id) AS lines,
               MAX(opened_ts) AS last_opened,
               ROUND(100.0 * AVG(CASE WHEN measurement_value IS NOT NULL AND spec_min IS NOT NULL
                                       AND (measurement_value < spec_min OR measurement_value > spec_max)
                                      THEN 1.0 WHEN measurement_value IS NOT NULL THEN 0.0 END)::numeric, 1) AS oos_pct
        FROM n GROUP BY cat
    """, p)
    by_cat = {r["cat"]: r for r in stats}
    total = sum(int(r["ncr_count"]) for r in stats)

    tops = {
        "top_stations": _top("station_id", p),
        "top_lines": _top("line_id", p),
        "top_inspectors": _top("inspector_id", p),
        "top_containment": _top("containment_action", p, 2),
    }

    recent = query(BASE + """
        SELECT cat, ncr_id, opened_ts, defect_code, station_id, line_id, containment_action, capa_status FROM (
            SELECT n.*, ROW_NUMBER() OVER (PARTITION BY cat ORDER BY opened_ts DESC) AS rn FROM n
        ) x WHERE rn <= 4 ORDER BY cat, opened_ts DESC
    """, p)

    # Material: suppliers / lots of units that carry a MATERIAL NCR.
    mat_sup = query(BASE + """
        SELECT g.supplier_id AS value, COUNT(DISTINCT n.serial_number) AS cnt
        FROM n JOIN fact_product_genealogy_event g ON g.serial_number = n.serial_number
        WHERE n.cat = 'MATERIAL' AND g.supplier_id IS NOT NULL
        GROUP BY g.supplier_id ORDER BY cnt DESC LIMIT 3
    """, p)
    mat_lot = query(BASE + """
        SELECT g.material_lot_id AS value, COUNT(DISTINCT n.serial_number) AS cnt
        FROM n JOIN fact_product_genealogy_event g ON g.serial_number = n.serial_number
        WHERE n.cat = 'MATERIAL' AND g.material_lot_id IS NOT NULL
        GROUP BY g.material_lot_id ORDER BY cnt DESC LIMIT 3
    """, p)

    defect_name = None
    if code:
        d = query("SELECT defect_name, defect_category, severity FROM dim_defect_code WHERE defect_code = :c", {"c": code})
        defect_name = d[0]["defect_name"] if d else code

    categories = []
    for cat in CATEGORIES:
        r = by_cat.get(cat, {})
        n_count = int(r.get("ncr_count") or 0)
        s = {
            "category": cat,
            "ncr_count": n_count,
            "share_pct": _pct(n_count, total),
            "open_count": int(r.get("open_count") or 0),
            "overdue_count": int(r.get("overdue_count") or 0),
            "effective_count": int(r.get("effective_count") or 0),
            "effective_pct": _pct(int(r.get("effective_count") or 0), n_count),
            "last_24h": int(r.get("last_24h") or 0),
            "prev_24h": int(r.get("prev_24h") or 0),
            "last_7d": int(r.get("last_7d") or 0),
            "stations": int(r.get("stations") or 0),
            "lines": int(r.get("lines") or 0),
            "last_opened": r.get("last_opened"),
            "out_of_spec_pct": float(r["oos_pct"]) if r.get("oos_pct") is not None else None,
            "top_stations": tops["top_stations"].get(cat, []),
            "top_lines": tops["top_lines"].get(cat, []),
            "top_inspectors": tops["top_inspectors"].get(cat, []),
            "top_containment": tops["top_containment"].get(cat, []),
            "recent": [x for x in recent if x["cat"] == cat],
        }
        if cat == "MATERIAL":
            s["top_suppliers"] = [{"value": x["value"], "count": int(x["cnt"])} for x in mat_sup]
            s["top_lots"] = [{"value": x["value"], "count": int(x["cnt"])} for x in mat_lot]
        # Risk score: volume share, open backlog, overdue and recent momentum.
        trend = s["last_24h"] - s["prev_24h"]
        s["trend"] = trend
        s["risk_score"] = round(min(100.0, s["share_pct"] * 1.5
                                    + _pct(s["open_count"], n_count) * 0.15
                                    + _pct(s["overdue_count"], max(1, s["open_count"])) * 0.15
                                    + min(10.0, max(0, trend) * 2.0)), 1) if n_count else 0.0
        s["risk_level"] = "HIGH" if s["risk_score"] >= 55 else "MEDIUM" if s["risk_score"] >= 35 else "LOW"
        s["suggestions"] = _suggestions(cat, s, defect_name) if n_count else []
        categories.append(s)

    return {
        "defect_code": code,
        "defect_name": defect_name,
        "total_ncrs": total,
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "categories": categories,
    }


def _issues(cat, s):
    """Rule-based list of the major issues the live evidence shows for one category."""
    out = []
    n = s["ncr_count"]
    if not n:
        return out
    out.append(f"{n} NCRs recorded as {cat.lower()} ({s['share_pct']}% of all NCRs in scope).")
    if s["overdue_count"]:
        out.append(f"{s['overdue_count']} of {s['open_count']} open CAPAs are past their due date; "
                   f"only {s['effective_pct']}% of actions are confirmed effective.")
    if s["top_stations"]:
        t = s["top_stations"][0]
        out.append(f"Station {t['value']} is the biggest hotspot with {t['count']} NCRs.")
    if s["top_lines"]:
        t = s["top_lines"][0]
        out.append(f"Line {t['value']} carries {t['count']} NCRs ({_pct(t['count'], n)}% of this category).")
    if cat == "MANPOWER" and s["top_inspectors"]:
        t = s["top_inspectors"][0]
        out.append(f"Inspector {t['value']} recorded the most of these NCRs ({t['count']}).")
    if cat == "MATERIAL" and s.get("top_suppliers"):
        t = s["top_suppliers"][0]
        out.append(f"Supplier {t['value']} is linked to {t['count']} affected units.")
    if s["trend"] > 0:
        out.append(f"Rising: {s['last_24h']} new NCRs in the last 24 h vs {s['prev_24h']} the day before.")
    return out


def ai_advice(defect_code, category):
    """Run the AI agent for one 5M category: major issues + steps to take. Falls back to rules."""
    category = (category or "").upper()
    if category not in CATEGORIES:
        raise ValueError(f"Unknown category {category}")
    data = advisor(defect_code)
    s = next(c for c in data["categories"] if c["category"] == category)
    base = {
        "category": category,
        "defect_name": data["defect_name"],
        "generated_at": data["generated_at"],
        "stats": {k: s[k] for k in ("ncr_count", "share_pct", "open_count", "overdue_count",
                                     "effective_pct", "last_24h", "prev_24h", "risk_level")},
    }
    rule_issues = _issues(category, s)
    rule_issues = rule_issues[1:4] if len(rule_issues) > 3 else rule_issues  # skip the generic count line
    fallback = {**base, "source": "rules", "summary": None,
                "issues": [{"title": None, "detail": t} for t in rule_issues],
                "steps": s["suggestions"][:3]}
    if not s["ncr_count"]:
        return {**fallback, "note": "No NCRs recorded for this category in the current scope."}
    if not get_config().get("domo_token"):
        return {**fallback, "note": "AI service not configured; showing rule-based analysis."}

    evidence = {k: s[k] for k in ("ncr_count", "share_pct", "open_count", "overdue_count", "effective_pct",
                                    "last_24h", "prev_24h", "last_7d", "top_stations", "top_lines",
                                    "top_inspectors", "top_containment", "out_of_spec_pct")}
    if category == "MATERIAL":
        evidence["top_suppliers"] = s.get("top_suppliers")
        evidence["top_lots"] = s.get("top_lots")
    prompt = (
        "You are the Quality Management Agent, a quality engineering advisor for smartphone manufacturing (SMT, final assembly, test). "
        f"Defect scope: {data['defect_name'] or 'all defects'}. Recorded root-cause category (5M / Ishikawa): {category}. "
        f"Live NCR/CAPA evidence (JSON): {json.dumps(evidence, default=str)}\n\n"
        "Identify exactly THREE major issues the evidence shows for this category (the most important first; "
        "name specific stations, lines, inspectors, suppliers, lots or overdue CAPAs). Then give exactly THREE "
        "solutions to reduce the defect, where solution 1 fixes issue 1, solution 2 fixes issue 2 and solution 3 "
        "fixes issue 3. Keep each title under 8 words and each detail to ONE short sentence (max 30 words). "
        "Reference the evidence; do not invent numbers that are not in it. These are recommendations for "
        "authorised quality staff; do not approve release, change disposition or close CAPAs.\n"
        'Return JSON only: {"summary": "<one sentence>", '
        '"issues": [{"title": "<short issue>", "detail": "<one sentence with the evidence>"}, x3], '
        '"steps": [{"priority": "HIGH|MEDIUM|LOW", "title": "<short action>", "detail": "<one sentence>", '
        '"owner": "<role>"}, x3]}'
    )
    try:
        from .domo_llm import DomoTextLLM
        raw = DomoTextLLM(temperature=0.2, max_tokens=1400).invoke(prompt)
        m = re.search(r"\{.*\}", raw, re.S)
        parsed = json.loads(m.group(0)) if m else {}
        steps = [x for x in parsed.get("steps", []) if isinstance(x, dict) and x.get("title")]
        issues = [x if isinstance(x, dict) else {"title": None, "detail": str(x)}
                  for x in parsed.get("issues", []) if x]
        if not steps:
            raise ValueError("AI returned no steps")
        for x in steps:
            x["priority"] = str(x.get("priority", "MEDIUM")).upper()
        return {**base, "source": "ai", "summary": parsed.get("summary"), "note": None,
                "issues": issues[:3] or fallback["issues"], "steps": steps[:3]}
    except Exception as e:
        return {**fallback, "note": f"AI unavailable ({str(e)[:120]}); showing rule-based analysis."}
