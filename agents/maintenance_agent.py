"""AG-06 Maintenance and Machine Intelligence Agent.

Deterministic rules decide machine state, abnormalities, downtime, risk scores and availability.
The LLM layer only explains evidence and drafts ticket text. The agent never writes to OT, never
assigns technicians, never approves repairs and never closes tickets (CMMS or a supervisor does).
"""
from collections import Counter
from datetime import timedelta
from statistics import mean, pstdev

from sqlalchemy import and_, func, or_, select

from services import bus
from services.db import iso, utcnow
from services.llm import MAINTENANCE_SYSTEM_PROMPT, MaintenanceDraftOutput, RiskExplanationOutput
from services.models import (
    AgentConfiguration, AgentEvent, AutomationJob, Batch, BreakdownHistory, BreakdownReport, DowntimeRecord, Machine,
    MachineAbnormality, MachineEvent, MachineReading, MachineRiskScore, MachineStatus, MaintenanceActivity,
    MaintenanceTicket, PreventiveMaintenance, ReadingImport, RepairUpdate, SensorReading, WorkOrder,
)

AGENT = "AG-06"
# Abnormalities a person can report by hand (what they saw, heard or smelt at the machine).
MANUAL_TYPES = {
    "ABNORMAL_NOISE": "Abnormal noise", "EXCESS_VIBRATION": "Excess vibration felt", "OVERHEATING": "Overheating",
    "LEAK": "Oil / coolant / air leak", "SMOKE_OR_BURNING_SMELL": "Smoke or burning smell",
    "ALARM_ON_HMI": "Alarm on machine screen (HMI)", "SAFETY_DEVICE_FAULT": "Guard / safety device fault",
    "TOOL_OR_DIE_DAMAGE": "Tool or die damage", "QUALITY_DEFECT_SEEN": "Defect seen on parts",
    "OTHER": "Other",
}
TICKET_TYPES = {"REPEATED_STOPPAGES", "CYCLE_TIME_VARIATION", "SENSOR_THRESHOLD", "UNEXPECTED_DOWNTIME",
                "RECURRING_FAILURE", "HEARTBEAT_MISSING", "BREAKDOWN_REPORTED", "LONG_DOWNTIME", *MANUAL_TYPES}
CLOSED_TICKET = {"Closed", "Rejected"}
REVIEW_TICKET = {"Draft", "Pending Review"}                 # waiting for the supervisor's decision
TICKET_STATUSES = ["Draft", "Pending Review", "Approved", "In Progress", "Awaiting Spare Parts", "Repair Completed",
                   "Verification Pending", "Closed", "Rejected"]
SENSOR_UNITS = {"temperature": "°C", "vibration": "mm/s", "current": "A", "pressure": "bar"}
PEOPLE_FED = {"Manual", "CSV"}       # data sources whose machine state comes from people, not MES / IoT
RECORD_EVENTS = {"machine.reading.recorded", "machine.readings.imported", "machine.breakdown.reported",
                 "maintenance.repair.updated", "maintenance.activity.recorded"}

# Machine-specific rule thresholds (Machine.rules) and the plant-wide AG-06 setting used when a machine has none.
# None = the rule is off unless it is configured for the machine.
RULE_DEFAULTS = {
    "max_stoppages": ("stop_threshold", lambda s: s.stop_threshold),
    "stoppage_window_minutes": ("stop_window_minutes", lambda s: s.stop_window_minutes),
    "cycle_deviation_pct": ("cycle_variation_pct", lambda s: 25),
    "heartbeat_timeout_seconds": ("heartbeat_timeout_seconds", lambda s: s.heartbeat_timeout_seconds),
    "risk_levels": ("risk_levels", lambda s: {"medium": 30, "high": 55, "critical": 75}),
    "cycle_stdev_s": None, "min_utilisation_pct": None, "max_downtime_minutes": None,
}

BREAKDOWN_CAUSES = {
    "Mechanical": [("Bearing, gearbox or drive-train wear or failure", "Inspect bearings and gearbox for play, noise and "
                    "temperature; check the lubrication condition."),
                   ("Loose, misaligned or broken mechanical part", "Check fasteners, couplings, belts and alignment.")],
    "Electrical": [("Motor, drive or power-supply fault", "Read the drive fault log; check motor insulation and supply voltage."),
                   ("Sensor, switch or wiring fault", "Check limit switches, proximity sensors, connectors and cables.")],
    "Hydraulic": [("Hydraulic leak or loss of pressure", "Check oil level, hoses, seals and pump pressure."),
                  ("Contaminated oil or blocked filter", "Check the filter differential pressure and oil condition.")],
    "Pneumatic": [("Air leak, low supply pressure or faulty valve", "Check supply pressure, the FRL unit, valves and hoses.")],
    "Control / PLC": [("Control parameter or I/O fault", "Review the PLC / CNC alarm history and I/O status (read-only); "
                       "no program changes are made from the hub.")],
    "Tooling / die": [("Tool or die wear, breakage or wrong setting", "Inspect tool / die condition, offsets and tool-life counters.")],
    "Lubrication / coolant": [("Lubrication or coolant supply failure", "Check level, pump, lines and concentration.")],
    "Utility (power, air, water)": [("External supply problem", "Check the utility supply records with Facilities.")],
}
SYMPTOM_CAUSES = {
    "Overheating": ("Insufficient cooling or lubrication causing overheating", "Check cooling fans, coolant flow and lubrication."),
    "Will not start": ("Interlock, safety circuit or control power not available",
                       "Check E-stop, guard interlocks, main isolator and control power."),
    "Tripped breaker": ("Electrical overload or short circuit", "Find the tripped circuit and test the load before resetting."),
    "Leak": ("Seal or hose failure", "Locate the leak and check seals, hoses and fittings."),
}


def config(session, key, default):
    row = session.query(AgentConfiguration).filter_by(agent_id=AGENT, key=key).first()
    return row.value if row and row.value is not None else default


def fed_by_people(machine):
    return machine.data_source in PEOPLE_FED


def source_label(source, is_simulated=False):
    """Data-source label shown with every record: Manual, Imported, IoT, MES, CMMS or Simulated."""
    if is_simulated:
        return "Simulated"
    text_ = (source or "").lower()
    if text_.startswith("imported"):
        return "Imported"
    if text_.startswith(("manual", "breakdown", "return to service")):
        return "Manual"
    if "mqtt" in text_ or "iot" in text_:
        return "IoT"
    if "cmms" in text_:
        return "CMMS"
    return "MES" if text_ else "Unknown"


def overlaps(start_a, end_a, start_b, end_b):
    return start_a <= end_b and end_a >= start_b


def affected_batches(session, machine_id, start, end):
    """Batches processed on (or cast upstream on) the machine during the window."""
    rows = session.scalars(select(Batch).where(
        or_(Batch.machine_id == machine_id, Batch.upstream_machine_id == machine_id),
        or_(Batch.started_at.is_(None), Batch.started_at <= end),
        or_(Batch.ended_at.is_(None), Batch.ended_at >= start),
    )).all()
    found = {row.id: {"batch_id": row.id, "product_id": row.product_id, "work_order_id": row.work_order_id,
                      "role": "upstream" if row.upstream_machine_id == machine_id else "processed"} for row in rows}
    for batch_id, in session.execute(select(MachineEvent.batch_id).where(
            MachineEvent.machine_id == machine_id, MachineEvent.batch_id.is_not(None),
            MachineEvent.occurred_at.between(start, end)).distinct()):
        if batch_id not in found:
            batch = session.get(Batch, batch_id)
            found[batch_id] = {"batch_id": batch_id, "product_id": batch.product_id if batch else None,
                               "work_order_id": batch.work_order_id if batch else None, "role": "processed"}
    return sorted(found.values(), key=lambda item: item["batch_id"])


def open_tickets(session, machine_id, blocking_only=False):
    query = select(MaintenanceTicket).where(MaintenanceTicket.machine_id == machine_id,
                                            MaintenanceTicket.status.not_in(CLOSED_TICKET))
    if blocking_only:
        query = query.where(MaintenanceTicket.blocking.is_(True))
    return session.scalars(query.order_by(MaintenanceTicket.id)).all()


def availability(session, machine_id):
    status = session.get(MachineStatus, machine_id)
    blocking = open_tickets(session, machine_id, blocking_only=True)
    state = status.state if status else "UNKNOWN"
    available = state in {"RUN", "IDLE"} and not blocking
    if blocking:
        reason = f"Blocked by open CMMS ticket(s): {', '.join(t.ticket_no for t in blocking)}"
    elif state in {"DOWN", "UNKNOWN"}:
        reason = f"Machine state is {state}"
    else:
        reason = "Running or idle with no blocking ticket"
    return {"machine_id": machine_id, "state": state, "available": available, "reason": reason,
            "blocking_tickets": [t.ticket_no for t in blocking]}


def cycle_stats(session, machine, start, end):
    cycles = [value for value, in session.execute(select(MachineEvent.cycle_time_s).where(
        MachineEvent.machine_id == machine.id, MachineEvent.event_type == "CYCLE",
        MachineEvent.cycle_time_s.is_not(None), MachineEvent.occurred_at.between(start, end)))]
    if not cycles:
        return None
    avg = mean(cycles)
    standard = machine.standard_cycle_s
    return {"count": len(cycles), "mean_s": round(avg, 1), "stdev_s": round(pstdev(cycles), 1),
            "min_s": min(cycles), "max_s": max(cycles), "standard_s": standard,
            "deviation_pct": round(100 * (avg - standard) / standard, 1) if standard else None}


def sensor_summary(session, machine, start, end):
    result = {}
    for tag in machine.sensors:
        rows = session.execute(select(SensorReading.value, SensorReading.observed_at).where(
            SensorReading.machine_id == machine.id, SensorReading.tag == tag,
            SensorReading.observed_at.between(start, end)).order_by(SensorReading.observed_at)).all()
        limit = machine.thresholds.get(tag, {})
        if not rows:
            result[tag] = {"available": False, "reason": "No readings received in the window"}
            continue
        values = [value for value, _ in rows]
        out = [value for value in values if ("max" in limit and value > limit["max"]) or ("min" in limit and value < limit["min"])]
        result[tag] = {"available": True, "unit": SENSOR_UNITS.get(tag, ""), "count": len(values),
                       "min": round(min(values), 2), "max": round(max(values), 2), "mean": round(mean(values), 2),
                       "latest": round(values[-1], 2), "latest_at": iso(rows[-1][1]), "limits": limit,
                       "out_of_limit_readings": len(out)}
    return result


def machine_evidence(session, machine_id, start, end):
    """Everything AG-06 knows about a machine in a window. Used for correlation and LLM tools."""
    machine = session.get(Machine, machine_id)
    if machine is None:
        return {"machine_id": machine_id, "machine_known": False,
                "note": "Machine is not registered with AG-06; no machine evidence available"}
    stops = session.scalars(select(MachineEvent).where(
        MachineEvent.machine_id == machine_id, MachineEvent.event_type.in_(["STOP", "FAULT"]),
        MachineEvent.occurred_at.between(start, end)).order_by(MachineEvent.occurred_at)).all()
    downtime = session.scalars(select(DowntimeRecord).where(
        DowntimeRecord.machine_id == machine_id, DowntimeRecord.started_at <= end,
        or_(DowntimeRecord.ended_at.is_(None), DowntimeRecord.ended_at >= start))).all()
    abnormalities = session.scalars(select(MachineAbnormality).where(
        MachineAbnormality.machine_id == machine_id, MachineAbnormality.window_start <= end,
        MachineAbnormality.window_end >= start)).all()
    tickets = session.scalars(select(MaintenanceTicket).where(
        MaintenanceTicket.machine_id == machine_id,
        MaintenanceTicket.created_at >= start - timedelta(days=30)).order_by(MaintenanceTicket.id.desc()).limit(10)).all()
    history = session.scalars(select(BreakdownHistory).where(
        BreakdownHistory.machine_id == machine_id,
        BreakdownHistory.started_at >= end - timedelta(days=90)).order_by(BreakdownHistory.started_at.desc()).limit(10)).all()
    status = session.get(MachineStatus, machine_id)
    not_installed = sorted({"temperature", "vibration", "current", "pressure"} - set(machine.sensors))
    return {
        "machine_id": machine_id, "machine_known": True, "name": machine.name, "process": machine.process,
        "window": {"start": iso(start), "end": iso(end)},
        "current_state": status.state if status else "UNKNOWN",
        "stoppages": [{"id": f"EV-EVT-{e.id}", "at": iso(e.occurred_at), "type": e.event_type,
                       "failure_code": e.failure_code, "duration_s": e.duration_s} for e in stops],
        "downtime": [{"id": f"EV-DT-{d.id}", "start": iso(d.started_at), "end": iso(d.ended_at),
                      "duration_s": d.duration_s, "reason": d.reason, "failure_code": d.failure_code,
                      "planned": d.planned} for d in downtime],
        "cycle_time": cycle_stats(session, machine, start, end),
        "sensors": sensor_summary(session, machine, start, end),
        "sensors_not_installed": not_installed,
        "abnormalities": [{"id": f"EV-ABN-{a.id}", "abnormality_id": a.id, "type": a.abnormality_type,
                           "priority": a.priority, "summary": a.summary, "window_start": iso(a.window_start),
                           "window_end": iso(a.window_end), "status": a.status} for a in abnormalities],
        "tickets": [{"id": f"EV-TKT-{t.id}", "ticket_no": t.ticket_no, "title": t.title, "status": t.status,
                     "created_at": iso(t.created_at)} for t in tickets],
        "breakdown_history": [{"id": f"EV-BH-{b.id}", "failure_code": b.failure_code, "description": b.description,
                               "started_at": iso(b.started_at)} for b in history],
        "note": "Observations only. Overlap in time does not establish that a machine condition caused a defect.",
    }


def risk_level(score, levels):
    if score >= levels["critical"]:
        return "Critical"
    if score >= levels["high"]:
        return "High"
    if score >= levels["medium"]:
        return "Medium"
    return "Low"


class MaintenanceAgent:
    id = AGENT

    def __init__(self, hub):
        self.hub = hub

    # ------------------------------------------------------------------ cycle
    def run_cycle(self, run_id, full=True):
        summary = {"abnormalities": 0, "tickets": 0, "events": 0, "jobs": 0}
        db = self.hub.db
        if full:
            with db.session() as session:
                bus.log(session, AGENT, run_id, "monitor", "Monitoring cycle started: reading machine status, "
                        "events, sensor readings and CMMS state")
                self.refresh_states(session, run_id)
                new = self.detect(session, run_id)
                summary["abnormalities"] = len(new)
                for abnormality in new:
                    summary["tickets"] += self.handle_abnormality(session, run_id, abnormality)
                self.cmms_sync(session, run_id)
                self.production_impact(session, run_id)
                self.monitor_open_tickets(session, run_id)
                bus.wake_after_commit(session)
            with db.session() as session:
                self.score_risk(session, run_id)
                self.recommend_pm(session, run_id)
                from services.integrations import publish_underperforming  # local import: integrations uses this module
                publish_underperforming(session, self.hub, run_id)     # UAT-MN-05 data for the external Master
                total = session.scalar(select(func.count()).select_from(MachineStatus))
                bus.bump(session, AGENT, "records_processed", total or 0)
                bus.bump(session, AGENT, "cycles")
        summary["events"] = self.process_events(run_id)
        summary["jobs"] = self.hub.run_jobs(AGENT, run_id)
        if full:
            with db.session() as session:
                bus.log(session, AGENT, run_id, "monitor",
                        f"Cycle complete: {summary['abnormalities']} new abnormalit{'y' if summary['abnormalities'] == 1 else 'ies'}, "
                        f"{summary['tickets']} ticket draft(s), {summary['events']} event(s) handled")
        return summary

    # ------------------------------------------------------------------ state
    def rule(self, session, machine, key):
        """Machine-specific threshold if configured, otherwise the plant-wide AG-06 setting (None = rule off).
        Read on every evaluation, so a threshold change applies from the next check on."""
        value = (machine.rules or {}).get(key)
        if value is not None:
            return value
        fallback = RULE_DEFAULTS.get(key)
        return config(session, fallback[0], fallback[1](self.hub.settings)) if fallback else None

    def refresh_states(self, session, run_id, machine_ids=None):
        now = utcnow()
        # A state entered by a person is valid for one shift; after that the machine is UNKNOWN again (never assumed).
        manual_timeout = timedelta(hours=config(session, "manual_entry_valid_hours", 8))
        machines = {m.id: m for m in session.scalars(select(Machine)).all()}
        query = select(MachineStatus)
        if machine_ids:
            query = query.where(MachineStatus.machine_id.in_(machine_ids))
        for status in session.scalars(query).all():
            machine = machines.get(status.machine_id)
            if machine is None or not machine.active:
                continue
            own = (machine.rules or {}).get("heartbeat_timeout_seconds")
            limit = timedelta(seconds=own) if own else manual_timeout if fed_by_people(machine) \
                else timedelta(seconds=self.rule(session, machine, "heartbeat_timeout_seconds"))
            stale = status.last_heartbeat is None or now - status.last_heartbeat > limit
            target = "UNKNOWN" if stale else (status.reported_state or "UNKNOWN")
            if target not in {"RUN", "IDLE", "DOWN", "UNKNOWN"}:
                target = "UNKNOWN"
            if target != status.state:
                previous = status.state
                status.state, status.state_since = target, now
                bus.publish(session, "machine.status.updated", AGENT,
                            dedupe_key=f"status:{status.machine_id}:{target}:{iso(now)}",
                            correlation_id=bus.new_correlation_id(), machine_id=status.machine_id,
                            payload={"from": previous, "to": target,
                                     "reason": "Heartbeat missing - state not coerced to RUN" if stale else "Reported by source"},
                            is_simulated=status.is_simulated)

    # ------------------------------------------------------------------ detection
    def _open_cluster(self, session, machine_id, kind, since, tag=None):
        rows = session.scalars(select(MachineAbnormality).where(
            MachineAbnormality.machine_id == machine_id, MachineAbnormality.abnormality_type == kind,
            MachineAbnormality.status == "Open", MachineAbnormality.window_end >= since)).all()
        for row in rows:
            if tag is None or row.evidence.get("tag") == tag:
                return row
        return None

    def _resolved_end(self, session, machine_id, kind):
        from datetime import datetime
        value = session.scalar(select(func.max(MachineAbnormality.window_end)).where(
            MachineAbnormality.machine_id == machine_id, MachineAbnormality.abnormality_type == kind,
            MachineAbnormality.status == "Resolved"))
        return value or datetime(2000, 1, 1)

    def _priority(self, machine, severity):
        if machine.critical or machine.sole_constraint or machine.criticality == "High":
            return "P1"
        return "P2" if severity in {"high", "critical"} else "P3"

    def _abnormality(self, session, machine, kind, severity, start, end, summary, evidence, dedupe, tag=None):
        cluster = self._open_cluster(session, machine.id, kind, start, tag)
        if cluster:
            cluster.window_end = max(cluster.window_end, end)
            cluster.evidence = {**cluster.evidence, **evidence}
            cluster.summary = summary
            return None
        if session.scalar(select(MachineAbnormality.id).where(MachineAbnormality.dedupe_key == dedupe)):
            return None
        row = MachineAbnormality(
            dedupe_key=dedupe, machine_id=machine.id, abnormality_type=kind, severity=severity,
            priority=self._priority(machine, severity), window_start=start, window_end=end, summary=summary,
            evidence={**evidence, **({"tag": tag} if tag else {})},
            affected_batches=affected_batches(session, machine.id, start, end),
            correlation_id=bus.new_correlation_id(), is_simulated=machine.is_simulated)
        session.add(row)
        session.flush()
        return row

    def report_abnormality(self, session, run_id, machine, kind, severity, observed_at, description, reported_by,
                           affected_batch=None):
        """A person reports what they observed. Stored as an abnormality (source "Manual report") and handled exactly
        like a detected one: ticket draft for supervisor review, notifications, machine.abnormal to AG-07.
        Returns (abnormality, created). A second report of the same open type on the machine joins the open one."""
        priority = "P1" if machine.critical or machine.sole_constraint or machine.criticality == "High" \
            or severity == "critical" else "P2" if severity == "high" else "P3"
        label = MANUAL_TYPES[kind]
        summary = f"{label} reported by {reported_by}: {description}"
        evidence = {"reported_by": reported_by, "observation": description, "observed_at": iso(observed_at),
                    "severity_given": severity}
        existing = self._open_cluster(session, machine.id, kind, observed_at - timedelta(hours=8))
        if existing:
            reports = list(existing.evidence.get("further_reports", []))
            existing.evidence = {**existing.evidence, "further_reports": reports + [evidence]}
            existing.window_end = max(existing.window_end, observed_at)
            bus.log(session, AGENT, run_id, "detect", f"Further manual report of {label.lower()} on {machine.id} added to "
                    f"open abnormality #{existing.id}", correlation_id=existing.correlation_id, machine_id=machine.id)
            return existing, False
        batches = affected_batches(session, machine.id, observed_at - timedelta(hours=1), observed_at)
        if affected_batch and affected_batch not in {b["batch_id"] for b in batches}:
            batches.append({"batch_id": affected_batch, "product_id": None, "work_order_id": None, "role": "reported"})
        row = MachineAbnormality(
            dedupe_key=f"{machine.id}:{kind}:MANUAL:{observed_at:%Y%m%d%H%M%S}:{bus.new_correlation_id()[:8]}",
            machine_id=machine.id, abnormality_type=kind, severity=severity, priority=priority,
            window_start=observed_at, window_end=observed_at, summary=summary, evidence=evidence,
            affected_batches=batches, correlation_id=bus.new_correlation_id(), source="Manual report",
            reported_by=reported_by, is_simulated=False)
        session.add(row)
        session.flush()
        bus.log(session, AGENT, run_id, "detect", f"Manual report on {machine.id} ({priority}): {summary}",
                correlation_id=row.correlation_id, level="warning", abnormality_id=row.id, machine_id=machine.id)
        bus.bump(session, AGENT, "abnormalities_detected")
        self.handle_abnormality(session, run_id, row)
        return row, True

    def _announce(self, session, run_id, rows):
        for row in rows:
            bus.log(session, AGENT, run_id, "detect", f"Detected {row.abnormality_type.replace('_', ' ').lower()} on "
                    f"{row.machine_id} ({row.priority}): {row.summary}", correlation_id=row.correlation_id,
                    level="warning", abnormality_id=row.id, machine_id=row.machine_id)
            bus.bump(session, AGENT, "abnormalities_detected")

    def _stoppages(self, session, machine, since, until):
        """Stop / fault events plus stoppage counts reported in manual or imported readings in (since, until]."""
        stops = session.scalars(select(MachineEvent).where(
            MachineEvent.machine_id == machine.id, MachineEvent.event_type.in_(["STOP", "FAULT"]),
            MachineEvent.occurred_at > since, MachineEvent.occurred_at <= until).order_by(MachineEvent.occurred_at)).all()
        reported = session.execute(select(MachineReading.id, MachineReading.observed_at, MachineReading.stoppage_count).where(
            MachineReading.machine_id == machine.id, MachineReading.stoppage_count > 0,
            MachineReading.observed_at > since, MachineReading.observed_at <= until)).all()
        return stops, reported

    def _stoppage_abnormality(self, session, machine, since, until, threshold, window):
        stops, reported = self._stoppages(session, machine, since, until)
        from_readings = sum(count for _, _, count in reported)
        total = len(stops) + from_readings
        if total < threshold:
            return None, total
        times = [e.occurred_at for e in stops] + [at for _, at, _ in reported]
        codes = Counter(e.failure_code for e in stops if e.failure_code)
        row = self._abnormality(
            session, machine, "REPEATED_STOPPAGES", "high", min(times), max(times),
            f"{total} stoppages within {int(window.total_seconds() // 60)} minutes (threshold {threshold})"
            + (f", {from_readings} of them reported in machine readings" if from_readings else "")
            + (f"; codes {', '.join(f'{c}×{n}' for c, n in codes.most_common())}" if codes else ""),
            {"stop_count": total, "threshold": threshold, "window_minutes": int(window.total_seconds() // 60),
             "stop_event_ids": [e.id for e in stops], "reading_ids": [rid for rid, _, _ in reported],
             "failure_codes": dict(codes)},
            f"{machine.id}:REPEATED_STOPPAGES:{min(times):%Y%m%d%H%M%S}")
        return row, total

    def detect(self, session, run_id, machine_ids=None):
        now = utcnow()
        recurring_days = config(session, "recurring_failure_window_days", 30)
        found = []
        query = select(Machine).where(Machine.active.is_(True)).order_by(Machine.id)
        if machine_ids:
            query = query.where(Machine.id.in_(machine_ids))
        for machine in session.scalars(query).all():
            status = session.get(MachineStatus, machine.id)
            threshold = self.rule(session, machine, "max_stoppages")
            window = timedelta(minutes=self.rule(session, machine, "stoppage_window_minutes"))
            variation = self.rule(session, machine, "cycle_deviation_pct")
            # 1. repeated stoppages (stops already covered by a resolved episode are not counted again)
            since = max(now - window, self._resolved_end(session, machine.id, "REPEATED_STOPPAGES"))
            row, _ = self._stoppage_abnormality(session, machine, since, now, threshold, window)
            if row:
                found.append(row)
            # 2. cycle time variation (mean deviation, spread, or an absolute standard-deviation limit)
            cycle_since = max(now - timedelta(minutes=60), self._resolved_end(session, machine.id, "CYCLE_TIME_VARIATION"))
            stats = cycle_stats(session, machine, cycle_since + timedelta(microseconds=1), now)
            stdev_limit = self.rule(session, machine, "cycle_stdev_s")
            if stats and stats["count"] >= 3 and machine.standard_cycle_s:
                spread = 100 * stats["stdev_s"] / machine.standard_cycle_s
                if abs(stats["deviation_pct"]) >= variation or spread >= variation or (stdev_limit and stats["stdev_s"] >= stdev_limit):
                    row = self._abnormality(
                        session, machine, "CYCLE_TIME_VARIATION", "medium", now - timedelta(minutes=60), now,
                        f"Mean cycle {stats['mean_s']} s vs standard {machine.standard_cycle_s:g} s "
                        f"({stats['deviation_pct']:+.0f}%), σ {stats['stdev_s']} s over {stats['count']} cycles",
                        {"cycle": stats, "limit_pct": variation, "stdev_limit_s": stdev_limit},
                        f"{machine.id}:CYCLE_TIME_VARIATION:{now:%Y%m%d%H}")
                    if row:
                        found.append(row)
            # 3. sensor threshold violations - only tags that physically exist
            for tag in machine.sensors:
                limit = machine.thresholds.get(tag)
                if not limit:
                    continue
                reading = session.scalars(select(SensorReading).where(
                    SensorReading.machine_id == machine.id, SensorReading.tag == tag,
                    SensorReading.observed_at >= now - timedelta(minutes=15)).order_by(SensorReading.observed_at.desc()).limit(1)).first()
                if reading and (("max" in limit and reading.value > limit["max"]) or ("min" in limit and reading.value < limit["min"])):
                    row = self._abnormality(
                        session, machine, "SENSOR_THRESHOLD", "high", reading.observed_at, reading.observed_at,
                        f"{tag.title()} {reading.value:g} {reading.unit} outside approved limit {limit}",
                        {"reading_id": reading.id, "value": reading.value, "unit": reading.unit, "limits": limit,
                         "data_source": source_label(reading.source, reading.is_simulated)},
                        f"{machine.id}:SENSOR_THRESHOLD:{tag}:{reading.observed_at:%Y%m%d%H%M}", tag=tag)
                    if row:
                        found.append(row)
            # 4. missing heartbeat
            if status and status.state == "UNKNOWN" and status.last_heartbeat is not None:
                row = self._abnormality(
                    session, machine, "HEARTBEAT_MISSING", "medium", status.last_heartbeat, now,
                    f"No heartbeat since {iso(status.last_heartbeat)}; state reported as UNKNOWN (not assumed running)",
                    {"last_heartbeat": iso(status.last_heartbeat)},
                    f"{machine.id}:HEARTBEAT_MISSING:{status.last_heartbeat:%Y%m%d%H%M%S}")
                if row:
                    found.append(row)
            # 5. unexpected downtime
            if status and status.state == "DOWN":
                planned = session.scalar(select(DowntimeRecord.id).where(
                    DowntimeRecord.machine_id == machine.id, DowntimeRecord.planned.is_(True),
                    DowntimeRecord.ended_at.is_(None)))
                if not planned:
                    since = status.state_since or now
                    row = self._abnormality(
                        session, machine, "UNEXPECTED_DOWNTIME", "critical", since, now,
                        f"Machine DOWN since {iso(since)} without planned downtime",
                        {"state_since": iso(since)}, f"{machine.id}:UNEXPECTED_DOWNTIME:{since:%Y%m%d%H%M%S}")
                    if row:
                        found.append(row)
            # 5b. downtime longer than the machine's maximum (only when configured for the machine)
            max_downtime = self.rule(session, machine, "max_downtime_minutes")
            if max_downtime:
                for record in session.scalars(select(DowntimeRecord).where(
                        DowntimeRecord.machine_id == machine.id, DowntimeRecord.planned.is_(False),
                        DowntimeRecord.ended_at.is_(None))).all():
                    minutes = (now - record.started_at).total_seconds() / 60
                    if minutes >= max_downtime:
                        row = self._abnormality(
                            session, machine, "LONG_DOWNTIME", "high", record.started_at, now,
                            f"Unplanned downtime ({record.reason}) running for {minutes:.0f} min, above the {max_downtime:g} min limit",
                            {"downtime_id": record.id, "minutes": round(minutes, 1), "limit_minutes": max_downtime},
                            f"{machine.id}:LONG_DOWNTIME:{record.id}")
                        if row:
                            found.append(row)
            # 5c. utilisation below the machine's minimum (only when configured)
            min_util = self.rule(session, machine, "min_utilisation_pct")
            if min_util and status and status.state != "UNKNOWN" and status.utilization_pct is not None \
                    and status.utilization_pct < min_util:
                row = self._abnormality(
                    session, machine, "LOW_UTILISATION", "medium", now - timedelta(hours=1), now,
                    f"Utilisation {status.utilization_pct:.1f}% below the {min_util:g}% minimum",
                    {"utilisation_pct": status.utilization_pct, "limit_pct": min_util},
                    f"{machine.id}:LOW_UTILISATION:{now:%Y%m%d}")
                if row:
                    found.append(row)
            # 6. recurring failure codes (uncoded breakdowns are not grouped as one failure mode)
            recent = session.scalars(select(BreakdownHistory).where(
                BreakdownHistory.machine_id == machine.id,
                BreakdownHistory.started_at >= now - timedelta(days=recurring_days))).all()
            for code, count in Counter(b.failure_code for b in recent if not b.failure_code.startswith("UNCODED")).items():
                if count >= 2:
                    latest = max((b for b in recent if b.failure_code == code), key=lambda b: b.started_at)
                    row = self._abnormality(
                        session, machine, "RECURRING_FAILURE", "high", now - timedelta(days=recurring_days), now,
                        f"Failure code {code} recorded {count} times in {recurring_days} days",
                        {"failure_code": code, "count": count, "history_ids": [b.id for b in recent if b.failure_code == code]},
                        f"{machine.id}:RECURRING_FAILURE:{code}:{latest.id}", tag=code)
                    if row:
                        found.append(row)
            # 7. overdue inspection
            if machine.next_inspection_due and machine.next_inspection_due < now:
                row = self._abnormality(
                    session, machine, "INSPECTION_OVERDUE", "medium", machine.next_inspection_due, now,
                    f"Statutory/approved inspection overdue since {iso(machine.next_inspection_due)}",
                    {"due": iso(machine.next_inspection_due)},
                    f"{machine.id}:INSPECTION_OVERDUE:{machine.next_inspection_due:%Y%m%d}")
                if row:
                    found.append(row)
        self._announce(session, run_id, found)
        return found

    # ------------------------------------------------------------------ response
    def _evidence_list(self, session, abnormality):
        machine = session.get(Machine, abnormality.machine_id)
        start = abnormality.window_start - timedelta(hours=2)
        data = machine_evidence(session, machine.id, start, max(abnormality.window_end, utcnow()))
        evidence = [{"id": f"EV-ABN-{abnormality.id}", "kind": "abnormality", "summary": abnormality.summary,
                     "observed_at": iso(abnormality.window_end)}]
        for item in data["stoppages"]:
            evidence.append({"id": item["id"], "kind": "machine_event",
                             "summary": f"{item['type']} at {item['at']} code {item['failure_code'] or 'none'}"})
        for item in data["downtime"]:
            evidence.append({"id": item["id"], "kind": "downtime", "summary": f"{item['reason']} from {item['start']}"})
        if data["cycle_time"]:
            evidence.append({"id": f"EV-CYC-{machine.id}", "kind": "cycle_time",
                             "summary": f"Mean {data['cycle_time']['mean_s']} s vs standard {data['cycle_time']['standard_s']} s"})
        for tag, item in data["sensors"].items():
            if item.get("available"):
                evidence.append({"id": f"EV-SEN-{machine.id}-{tag}", "kind": "sensor",
                                 "summary": f"{tag} latest {item['latest']} {item['unit']} (range {item['min']}–{item['max']}, limits {item['limits']})"})
        for item in data["breakdown_history"]:
            evidence.append({"id": item["id"], "kind": "breakdown_history",
                             "summary": f"{item['failure_code']}: {item['description']} ({item['started_at']})"})
        return data, evidence

    def rules_draft(self, machine, abnormality, data, evidence):
        ids = {item["id"] for item in evidence}
        primary = f"EV-ABN-{abnormality.id}"
        def refs(*candidates):
            chosen = [ref for ref in candidates if ref in ids]
            return chosen or [primary]
        cycle_ref = f"EV-CYC-{machine.id}"
        sensors = {tag: f"EV-SEN-{machine.id}-{tag}" for tag in machine.sensors}
        stop_refs = [item["id"] for item in data["stoppages"][:4]]
        history_refs = [item["id"] for item in data["breakdown_history"][:3]]
        causes = []
        kind = abnormality.abnormality_type
        if kind == "BREAKDOWN_REPORTED":
            # reported breakdown: causes typical for the breakdown type and the symptoms come first (still hypotheses)
            info = abnormality.evidence or {}
            for cause, check in BREAKDOWN_CAUSES.get(info.get("breakdown_type"), []):
                causes.append((cause, "machine condition", "medium",
                               f"Typical for a {info.get('breakdown_type', '').lower()} breakdown; matches the report.",
                               refs(primary), check))
            for symptom in info.get("symptoms", []):
                if symptom in SYMPTOM_CAUSES:
                    cause, check = SYMPTOM_CAUSES[symptom]
                    causes.append((cause, "machine condition", "medium", f"Reported symptom: {symptom.lower()}.",
                                   refs(primary), check))
            if info.get("recurring"):
                causes.insert(0, (f"Recurrence of failure code {info.get('failure_code')} "
                                  f"({info.get('same_code_count')} times in {info.get('recurring_window_days')} days)",
                                  "machine condition", "high", "The same failure code is in this machine's breakdown history; "
                                  "the earlier repair may not have removed the cause.", history_refs or refs(primary),
                                  "Compare with the earlier repair records and verify that fix before repeating it."))
        if machine.process == "machining":
            causes += [
                ("Tool wear or tool breakage increasing cutting load and triggering stops", "machine condition", "high",
                 "Stoppages together with longer cycle times are consistent with load-related interruptions.",
                 refs(primary, cycle_ref, sensors.get("current"), *stop_refs),
                 "Inspect cutting tools, check tool-life counters and spindle load trend."),
                ("Spindle or axis condition (bearing, ball-screw) causing alarms", "machine condition", "medium",
                 "Vibration evidence is required to support or discard this." if "vibration" in machine.sensors
                 else "No vibration sensor is installed, so this cannot be assessed from data.",
                 refs(sensors.get("vibration"), primary), "Run spindle vibration analysis and review axis alarm log."),
                ("Workpiece variation from the upstream casting (hard spots, porosity, stock allowance) causing interrupted cuts",
                 "material", "medium", "Upstream casting variation can change cutting conditions; requires batch traceability.",
                 refs(primary, *stop_refs), "Check incoming casting batch, stock allowance and hardness on suspect parts."),
                ("Coolant or chip-evacuation problem interrupting the cycle", "method", "low",
                 "Common cause of intermittent stoppages on VMCs; no direct evidence in the data.",
                 refs(primary), "Check coolant concentration/flow and chip-conveyor alarms."),
            ]
        elif machine.process == "casting":
            causes += [
                ("Die thermal imbalance or die-temperature control fault", "machine condition", "medium",
                 "Die temperature excursions affect fill and solidification.",
                 refs(sensors.get("temperature"), primary), "Verify die thermocouples and thermal control unit."),
                ("Shot-end hydraulic pressure instability", "machine condition", "medium",
                 "Intensification pressure variation affects stoppages and casting density.",
                 refs(sensors.get("pressure"), primary), "Check accumulator pre-charge and shot pressure curves."),
                ("Cell automation (ladle, extractor, spray) faults stopping the cycle", "method", "low",
                 "Frequent cause of casting-cell stoppages.", refs(*stop_refs, primary), "Review cell automation alarm log."),
            ]
        else:
            causes += [
                ("Mechanical or control fault on the machine", "machine condition", "medium",
                 "Inferred from the abnormality; requires inspection.", refs(primary, *stop_refs),
                 "Inspect the machine and review its alarm history."),
            ]
        if kind == "HEARTBEAT_MISSING":
            causes.insert(0, ("Data connectivity loss (gateway, network or PLC communication) rather than a machine fault",
                              "other", "high", "Heartbeat absence alone does not show the machine stopped.",
                              refs(primary), "Check the edge gateway, network switch and PLC communication status."))
        if history_refs:
            causes.append(("Recurrence of a previously recorded failure mode", "machine condition", "medium",
                           "Breakdown history shows earlier failures on this machine.", history_refs,
                           "Compare with the previous repair record and verify the earlier fix."))
        missing = []
        if not data["sensors_not_installed"] == []:
            missing.append(f"Sensors not installed on {machine.id}: {', '.join(data['sensors_not_installed'])}")
        if not data["cycle_time"]:
            missing.append("No cycle-time data in the window")
        missing.append("Repair duration estimate (only available once CMMS provides it)")
        return MaintenanceDraftOutput(
            summary=f"{abnormality.summary} on {machine.id} ({machine.name}). Potential causes below are hypotheses.",
            possible_causes=[
                {"rank": index, "cause": cause, "process_stage": stage, "likelihood": likelihood, "rationale": why,
                 "evidence_refs": ev, "verification": check}
                for index, (cause, stage, likelihood, why, ev, check) in enumerate(causes[:6], start=1)],
            recommendation=(f"Maintenance inspection of {machine.id} recommended for supervisor approval: "
                            "verify the top-ranked hypotheses in order before any repair decision."),
            inspection_steps=[cause[5] for cause in causes[:5]],
            suggested_skill="Mechanical / CNC maintenance technician" if machine.process == "machining"
            else "Die-casting maintenance technician" if machine.process == "casting" else "Maintenance technician",
            missing_information=missing,
        )

    def handle_abnormality(self, session, run_id, abnormality):
        machine = session.get(Machine, abnormality.machine_id)
        created_ticket = 0
        window = (abnormality.window_start - timedelta(hours=2), max(abnormality.window_end, utcnow()))
        ticket = None
        if abnormality.abnormality_type in TICKET_TYPES:
            # One open ticket per machine episode: related abnormalities attach to it instead of duplicating.
            recent = [t for t in open_tickets(session, machine.id) if t.created_at >= utcnow() - timedelta(hours=4)]
            data, evidence = self._evidence_list(session, abnormality)
            if recent:
                ticket = recent[0]
                related = list(ticket.evidence.get("related_abnormalities", []))
                if abnormality.id not in related:
                    ticket.evidence = {**ticket.evidence, "related_abnormalities": related + [abnormality.id]}
                    ticket.title = f"{ticket.title} + {abnormality.abnormality_type.replace('_', ' ').lower()}"[:240]
                bus.log(session, AGENT, run_id, "ticket", f"Attached {abnormality.abnormality_type.lower()} to open "
                        f"ticket {ticket.ticket_no} (duplicate ticket prevented)", correlation_id=abnormality.correlation_id)
                self.queue_ticket_enrichment(session, ticket, abnormality, force_key=f"{ticket.id}:{abnormality.id}")
            else:
                draft = self.rules_draft(machine, abnormality, data, evidence)
                count = session.scalar(select(func.count()).select_from(MaintenanceTicket)) or 0
                recurring = bool(data["breakdown_history"]) or abnormality.abnormality_type == "RECURRING_FAILURE"
                downtime = sum(d["duration_s"] or 0 for d in data["downtime"])
                ticket = MaintenanceTicket(
                    ticket_no=f"MT-{utcnow():%y%m}-{count + 1:04d}", dedupe_key=f"ticket:{abnormality.dedupe_key}",
                    abnormality_id=abnormality.id, machine_id=machine.id,
                    title=f"{machine.id}: {abnormality.abnormality_type.replace('_', ' ').lower()}",
                    priority=abnormality.priority,
                    # heartbeat loss is a data problem; a low/medium observation or a machine still running does not
                    # stop production by itself
                    blocking=abnormality.abnormality_type != "HEARTBEAT_MISSING" and not (
                        abnormality.abnormality_type in MANUAL_TYPES and abnormality.severity in {"low", "medium"}) and not (
                        abnormality.abnormality_type == "BREAKDOWN_REPORTED"
                        and str((abnormality.evidence or {}).get("machine_condition", "")).startswith("Running")
                        and abnormality.priority == "P3"),
                    breakdown_at=abnormality.window_start, known_downtime_s=downtime or None, recurring=recurring,
                    possible_causes=[cause.model_dump() for cause in draft.possible_causes],
                    recommendation=draft.recommendation,
                    affected_work_orders=self.affected_work_orders(session, machine.id, abnormality.affected_batches),
                    evidence={"items": evidence, "missing_information": draft.missing_information,
                              "inspection_steps": draft.inspection_steps, "related_abnormalities": [abnormality.id]},
                    suggested_skill=draft.suggested_skill, engine="Rules engine",
                    department="Maintenance", is_simulated=abnormality.is_simulated)
                session.add(ticket)
                session.flush()
                created_ticket = 1
                bus.bump(session, AGENT, "tickets_drafted")
                bus.bump(session, AGENT, "recommendations")
                bus.log(session, AGENT, run_id, "history", f"Analyzed {len(data['breakdown_history'])} historical breakdown "
                        f"record(s), {len(data['stoppages'])} stop event(s) and {len(machine.sensors)} installed sensor tag(s) "
                        f"for {machine.id}", correlation_id=abnormality.correlation_id)
                bus.log(session, AGENT, run_id, "ticket", f"Generated maintenance ticket draft {ticket.ticket_no} "
                        f"({ticket.priority}) for {machine.id} - pending supervisor review", correlation_id=abnormality.correlation_id,
                        ticket=ticket.ticket_no)
                bus.publish(session, "maintenance.ticket.drafted", AGENT, dedupe_key=f"ticket-drafted:{ticket.ticket_no}",
                            correlation_id=abnormality.correlation_id, machine_id=machine.id,
                            payload={"ticket_no": ticket.ticket_no, "priority": ticket.priority, "title": ticket.title},
                            evidence_refs=[f"EV-ABN-{abnormality.id}"], is_simulated=abnormality.is_simulated)
                self.queue_ticket_enrichment(session, ticket, abnormality)
        recipients = ["Maintenance", "Production", "Master"]
        bus.notify(session, recipients,
                   f"{abnormality.priority} {machine.id}: {abnormality.abnormality_type.replace('_', ' ').title()}",
                   f"{abnormality.summary}." + (f" Ticket draft {ticket.ticket_no} awaits supervisor review." if ticket else ""),
                   source=AGENT, dedupe_key=f"abn:{abnormality.id}",
                   severity="critical" if abnormality.priority == "P1" else "warning", priority=abnormality.priority,
                   ref_type="abnormality", ref_id=str(abnormality.id), correlation_id=abnormality.correlation_id,
                   is_simulated=abnormality.is_simulated)
        bus.log(session, AGENT, run_id, "notify", f"Notified Maintenance Supervisor, Production and Master about "
                f"{machine.id} ({abnormality.priority})", correlation_id=abnormality.correlation_id)
        if abnormality.abnormality_type == "INSPECTION_OVERDUE":
            return created_ticket
        event_type = "machine.down" if abnormality.abnormality_type == "UNEXPECTED_DOWNTIME" else "machine.abnormal"
        published = bus.publish(
            session, event_type, AGENT, target="AG-07", dedupe_key=f"{event_type}:{abnormality.id}",
            correlation_id=abnormality.correlation_id, machine_id=machine.id, window=window,
            payload={"abnormality_id": abnormality.id, "type": abnormality.abnormality_type, "priority": abnormality.priority,
                     "summary": abnormality.summary, "machine_process": machine.process,
                     "affected_batches": abnormality.affected_batches, "ticket_no": ticket.ticket_no if ticket else None},
            evidence_refs=[f"EV-ABN-{abnormality.id}"], is_simulated=abnormality.is_simulated)
        if published:
            bus.log(session, AGENT, run_id, "handoff", f"Sent {event_type} for {machine.id} to AG-07 with "
                    f"{len(abnormality.affected_batches)} affected batch(es)", correlation_id=abnormality.correlation_id)
        return created_ticket

    def affected_work_orders(self, session, machine_id, batches):
        orders = {b["work_order_id"] for b in batches if b.get("work_order_id")}
        orders |= {wo for wo, in session.execute(select(WorkOrder.id).where(
            WorkOrder.machine_id == machine_id, WorkOrder.status.in_(["released", "in_progress"])))}
        result = []
        for wo_id in sorted(orders):
            wo = session.get(WorkOrder, wo_id)
            if wo:
                result.append({"work_order_id": wo.id, "product_id": wo.product_id, "quantity": wo.quantity,
                               "due_date": iso(wo.due_date), "customer_order": wo.customer_order})
        return result

    def queue_ticket_enrichment(self, session, ticket, abnormality, force_key=None):
        self.hub.queue_job(session, AGENT, "ticket_enrichment", f"ticket_enrichment:{force_key or ticket.id}",
                           {"ticket_id": ticket.id, "abnormality_id": abnormality.id})

    def job_ticket_enrichment(self, session, payload, run_id, use_rules=False, reason=None):
        ticket = session.get(MaintenanceTicket, payload["ticket_id"])
        abnormality = session.get(MachineAbnormality, payload["abnormality_id"])
        machine = session.get(Machine, ticket.machine_id)
        data, evidence = self._evidence_list(session, abnormality)
        fallback = lambda: self.rules_draft(machine, abnormality, data, evidence)  # noqa: E731
        provider = self.hub.rules if use_rules else self.hub.llm
        tools = {"read_machine_history": {
            "description": "Read AG-06 machine evidence (stops, downtime, cycle times, installed sensor summaries, "
                           "tickets, breakdown history) for a machine and ISO time window.",
            "input_schema": {"type": "object", "properties": {
                "machine_id": {"type": "string"}, "start": {"type": "string"}, "end": {"type": "string"}},
                "required": ["machine_id", "start", "end"], "additionalProperties": False},
            "run": lambda machine_id, start, end: self.hub.read_machine_history(machine_id, start, end)}}
        output, engine = provider.complete(
            "maintenance ticket draft", MAINTENANCE_SYSTEM_PROMPT,
            {"machine": {"id": machine.id, "name": machine.name, "process": machine.process,
                         "installed_sensors": machine.sensors, "standard_cycle_s": machine.standard_cycle_s},
             "abnormality": {"type": abnormality.abnormality_type, "summary": abnormality.summary,
                             "priority": abnormality.priority},
             "machine_evidence": data}, evidence, MaintenanceDraftOutput, fallback, tools)
        if reason:
            engine = f"Rules fallback ({reason})"
        ticket.possible_causes = [cause.model_dump() for cause in output.possible_causes]
        ticket.recommendation = output.recommendation
        ticket.suggested_skill = output.suggested_skill
        ticket.evidence = {**ticket.evidence, "items": evidence, "missing_information": output.missing_information,
                           "inspection_steps": output.inspection_steps, "summary": output.summary}
        ticket.engine = engine
        if ticket.status == "Draft":          # analysis finished: the draft is ready for the supervisor
            ticket.status = "Pending Review"
        bus.log(session, AGENT, run_id, "analysis", f"{engine} drafted {len(output.possible_causes)} ranked possible "
                f"cause(s) for {ticket.ticket_no}; ready for supervisor review", correlation_id=abnormality.correlation_id,
                ticket=ticket.ticket_no)
        return {"ticket": ticket.ticket_no, "engine": engine}

    # ------------------------------------------------------------------ CMMS + impact
    def cmms_sync(self, session, run_id):
        for ticket in session.scalars(select(MaintenanceTicket).where(
                MaintenanceTicket.cmms_status == "Closed", MaintenanceTicket.status.not_in(CLOSED_TICKET))).all():
            ticket.status, ticket.closed_at, ticket.closed_by = "Closed", utcnow(), f"CMMS ({ticket.cmms_ref})"
            for abnormality in session.scalars(select(MachineAbnormality).where(
                    MachineAbnormality.id.in_(ticket.evidence.get("related_abnormalities", [ticket.abnormality_id])))).all():
                abnormality.status = "Resolved"
            correlation = session.get(MachineAbnormality, ticket.abnormality_id).correlation_id if ticket.abnormality_id else bus.new_correlation_id()
            bus.log(session, AGENT, run_id, "cmms", f"CMMS reports {ticket.ticket_no} closed; tracked repair complete "
                    f"for {ticket.machine_id}", correlation_id=correlation)
            bus.publish(session, "maintenance.ticket.closed", AGENT, target="AG-07",
                        dedupe_key=f"ticket-closed:{ticket.ticket_no}", correlation_id=correlation,
                        machine_id=ticket.machine_id, payload={"ticket_no": ticket.ticket_no, "closed_by": ticket.closed_by,
                                                               "incident_id": ticket.incident_id},
                        is_simulated=ticket.is_simulated)
            bus.notify(session, ["Maintenance", "Production", "Quality"], f"{ticket.ticket_no} closed in CMMS",
                       f"Repair of {ticket.machine_id} recorded as complete in CMMS. Quality should verify subsequent lots.",
                       source=AGENT, dedupe_key=f"ticket-closed:{ticket.ticket_no}", ref_type="ticket",
                       ref_id=ticket.ticket_no, correlation_id=correlation, is_simulated=ticket.is_simulated)

    def impact_report(self, session, machine_id):
        machine = session.get(Machine, machine_id)
        now = utcnow()
        status = session.get(MachineStatus, machine_id)
        tickets = open_tickets(session, machine_id)
        open_down = session.scalars(select(DowntimeRecord).where(DowntimeRecord.machine_id == machine_id,
                                                                  DowntimeRecord.ended_at.is_(None))).all()
        today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        closed_today = session.scalar(select(func.coalesce(func.sum(DowntimeRecord.duration_s), 0)).where(
            DowntimeRecord.machine_id == machine_id, DowntimeRecord.ended_at.is_not(None),
            DowntimeRecord.started_at >= today)) or 0
        ongoing = sum((now - d.started_at).total_seconds() for d in open_down)
        batches = affected_batches(session, machine_id, now - timedelta(hours=8), now)
        estimate = next((t.estimated_repair_minutes for t in tickets if t.estimated_repair_minutes is not None), None)
        update = session.scalars(select(RepairUpdate).where(
            RepairUpdate.ticket_id.in_([t.id for t in tickets]), RepairUpdate.estimated_completion_at.is_not(None))
            .order_by(RepairUpdate.id.desc()).limit(1)).first() if tickets else None
        return {
            "engineer_estimated_completion": iso(update.estimated_completion_at) if update else None,
            "engineer_estimate_by": update.entered_by if update else None,
            "machine_id": machine_id, "machine_name": machine.name if machine else machine_id,
            "state": status.state if status else "UNKNOWN", "availability": availability(session, machine_id),
            "open_tickets": [{"ticket_no": t.ticket_no, "priority": t.priority, "status": t.status, "blocking": t.blocking,
                              "cmms_ref": t.cmms_ref} for t in tickets],
            "known_downtime_minutes": round((ongoing + closed_today) / 60, 1),
            "ongoing_downtime_minutes": round(ongoing / 60, 1),
            "estimated_repair_minutes": estimate,
            "estimated_repair_source": "CMMS" if estimate is not None else "Not provided by CMMS - not estimated",
            "affected_work_orders": self.affected_work_orders(session, machine_id, batches),
            "affected_batches": batches,
            "production_loss": "Not calculated: requires an approved rate and schedule from Production",
            "generated_at": iso(now),
        }

    def production_impact(self, session, run_id):
        for status in session.scalars(select(MachineStatus).where(MachineStatus.state == "DOWN")).all():
            key = f"impact:{status.machine_id}:{iso(status.state_since)}"
            report = self.impact_report(session, status.machine_id)
            if bus.notify(session, ["Production", "Master"], f"Production impact: {status.machine_id} unavailable",
                          f"{len(report['affected_work_orders'])} work order(s) affected; known downtime "
                          f"{report['known_downtime_minutes']} min; repair estimate: "
                          f"{report['estimated_repair_minutes'] if report['estimated_repair_minutes'] is not None else 'not provided by CMMS'}.",
                          source=AGENT, dedupe_key=key, severity="warning", ref_type="machine",
                          ref_id=status.machine_id, is_simulated=status.is_simulated):
                bus.log(session, AGENT, run_id, "impact", f"Production impact report issued for {status.machine_id}: "
                        f"{len(report['affected_work_orders'])} work order(s)")

    # ------------------------------------------------------------------ predictive
    def risk_factors(self, session, machine):
        now = utcnow()
        factors, missing = [], []
        breakdowns = session.scalars(select(BreakdownHistory).where(
            BreakdownHistory.machine_id == machine.id, BreakdownHistory.started_at >= now - timedelta(days=30))).all()
        factors.append(("Breakdown frequency (30 d)", 25, min(1.0, len(breakdowns) / 3), f"{len(breakdowns)} breakdown(s)"))
        def downtime_hours(start, end):
            rows = session.scalars(select(DowntimeRecord).where(
                DowntimeRecord.machine_id == machine.id, DowntimeRecord.planned.is_(False),
                DowntimeRecord.started_at.between(start, end))).all()
            return sum(((r.ended_at or now) - r.started_at).total_seconds() for r in rows) / 3600
        last7, prev7 = downtime_hours(now - timedelta(days=7), now), downtime_hours(now - timedelta(days=14), now - timedelta(days=7))
        trend = min(1.0, last7 / 4) if last7 > prev7 or last7 > 2 else min(1.0, last7 / 8)
        factors.append(("Unplanned downtime trend (7 d)", 15, trend, f"{last7:.1f} h vs {prev7:.1f} h prior week"))
        codes = Counter(b.failure_code for b in breakdowns)
        repeat = max(codes.values(), default=0)
        factors.append(("Repeated failure codes", 15, 1.0 if repeat >= 2 else 0.0,
                        f"most frequent code ×{repeat}" if repeat else "no repeats"))
        stats = cycle_stats(session, machine, now - timedelta(hours=2), now)
        if stats and stats["deviation_pct"] is not None:
            factors.append(("Cycle-time variation", 15, min(1.0, abs(stats["deviation_pct"]) / 50),
                            f"{stats['deviation_pct']:+.0f}% vs standard"))
        else:
            missing.append("Cycle-time data (last 2 h)")
        if machine.sensors:
            readings = session.scalars(select(SensorReading).where(
                SensorReading.machine_id == machine.id, SensorReading.observed_at >= now - timedelta(hours=24))).all()
            if readings:
                out = sum(1 for r in readings if (lim := machine.thresholds.get(r.tag)) and
                          (("max" in lim and r.value > lim["max"]) or ("min" in lim and r.value < lim["min"])))
                factors.append(("Sensor abnormalities (24 h)", 15, min(1.0, out / max(1, len(readings)) * 5),
                                f"{out} of {len(readings)} readings outside limits"))
            else:
                missing.append("Sensor readings (24 h)")
        else:
            missing.append("No condition sensors installed")
        if machine.pm_interval_hours:
            status = session.get(MachineStatus, machine.id)
            if status and status.operating_hours is not None:
                ratio = (status.operating_hours - machine.hours_at_last_pm) / machine.pm_interval_hours
                factors.append(("Hours since preventive maintenance", 10, min(1.0, max(0.0, ratio)),
                                f"{ratio * 100:.0f}% of PM interval"))
            else:
                missing.append("Operating hours")
        if machine.next_inspection_due:
            days = (machine.next_inspection_due - now).total_seconds() / 86400
            factors.append(("Inspection due date", 5, 1.0 if days < 0 else 0.5 if days < 7 else 0.0,
                            "overdue" if days < 0 else f"due in {days:.0f} d"))
        return factors, missing

    def score_risk(self, session, run_id, machine_ids=None):
        total_weight = 100
        query = select(Machine).where(Machine.active.is_(True))
        if machine_ids:
            query = query.where(Machine.id.in_(machine_ids))
        for machine in session.scalars(query).all():
            levels = self.rule(session, machine, "risk_levels")
            factors, missing = self.risk_factors(session, machine)
            weight = sum(f[1] for f in factors)
            score = round(100 * sum(f[1] * f[2] for f in factors) / weight, 1) if weight else 0.0
            level = risk_level(score, levels)
            latest = session.scalars(select(MachineRiskScore).where(MachineRiskScore.machine_id == machine.id)
                                     .order_by(MachineRiskScore.computed_at.desc()).limit(1)).first()
            if latest and latest.level == level and abs(latest.score - score) < 1 and utcnow() - latest.computed_at < timedelta(hours=1):
                continue
            session.add(MachineRiskScore(
                machine_id=machine.id, score=score, level=level, completeness_pct=round(100 * weight / total_weight, 0),
                missing_data=missing, factors=[{"factor": f[0], "weight": f[1], "value": round(f[2], 2),
                                                 "contribution": round(f[1] * f[2] * 100 / weight, 1) if weight else 0,
                                                 "evidence": f[3]} for f in factors],
                explanation=self.rules_risk_text(machine, score, level, factors, missing)))
            if latest is None or latest.level != level:
                bus.log(session, AGENT, run_id, "risk", f"{machine.id} risk {level} ({score:.0f}/100, data completeness "
                        f"{round(100 * weight / total_weight)}%)", level="warning" if level in {"High", "Critical"} else "info")
            if level in {"High", "Critical"} and (latest is None or latest.level != level):
                self.hub.queue_job(session, AGENT, "risk_explanation", f"risk:{machine.id}:{level}:{utcnow():%Y%m%d%H}",
                                   {"machine_id": machine.id})

    @staticmethod
    def rules_risk_text(machine, score, level, factors, missing):
        top = sorted(factors, key=lambda f: f[1] * f[2], reverse=True)[:3]
        text = f"{machine.id} scores {score:.0f}/100 ({level}) under rules-v1. Main contributors: " + "; ".join(
            f"{f[0]} ({f[3]})" for f in top if f[2] > 0) if any(f[2] > 0 for f in top) else \
            f"{machine.id} scores {score:.0f}/100 ({level}); no factor currently contributes materially."
        if missing:
            text += f" Not assessed (data unavailable): {', '.join(missing)}."
        return text

    def job_risk_explanation(self, session, payload, run_id, use_rules=False, reason=None):
        machine = session.get(Machine, payload["machine_id"])
        latest = session.scalars(select(MachineRiskScore).where(MachineRiskScore.machine_id == machine.id)
                                 .order_by(MachineRiskScore.computed_at.desc()).limit(1)).first()
        evidence = [{"id": f"EV-RISK-{i}", "kind": "risk_factor", "summary": f"{f['factor']}: {f['evidence']} (weight {f['weight']})"}
                    for i, f in enumerate(latest.factors, start=1)]
        fallback = lambda: RiskExplanationOutput(  # noqa: E731
            explanation=latest.explanation,
            verification_checks=[f"Verify: {f['factor'].lower()} - {f['evidence']}" for f in latest.factors if f["value"] > 0][:5]
            or ["Review machine condition with the maintenance supervisor"])
        provider = self.hub.rules if use_rules else self.hub.llm
        output, engine = provider.complete("risk explanation", MAINTENANCE_SYSTEM_PROMPT,
                                           {"machine": machine.id, "score": latest.score, "level": latest.level,
                                            "missing_data": latest.missing_data}, evidence, RiskExplanationOutput, fallback)
        latest.explanation = output.explanation + " Checks: " + "; ".join(output.verification_checks)
        return {"machine": machine.id, "engine": reason and f"Rules fallback ({reason})" or engine}

    def recommend_pm(self, session, run_id, machine_ids=None):
        query = select(Machine).where(Machine.active.is_(True))
        if machine_ids:
            query = query.where(Machine.id.in_(machine_ids))
        for machine in session.scalars(query).all():
            status = session.get(MachineStatus, machine.id)
            basis, key = [], None
            if machine.pm_interval_hours and status and status.operating_hours is not None:
                used = status.operating_hours - machine.hours_at_last_pm
                if used >= 0.9 * machine.pm_interval_hours:
                    basis.append(f"{used:.0f} h since last PM vs approved interval {machine.pm_interval_hours:g} h")
                    key = f"pm:{machine.id}:hours:{int(status.operating_hours // machine.pm_interval_hours)}"
            if machine.next_inspection_due and machine.next_inspection_due < utcnow() + timedelta(days=7):
                basis.append(f"Inspection due {iso(machine.next_inspection_due)}")
                key = key or f"pm:{machine.id}:inspection:{machine.next_inspection_due:%Y%m%d}"
            recurring = session.scalar(select(func.count()).select_from(MachineAbnormality).where(
                MachineAbnormality.machine_id == machine.id, MachineAbnormality.abnormality_type == "RECURRING_FAILURE"))
            if recurring:
                basis.append("Recurring failure code detected")
                key = key or f"pm:{machine.id}:recurring:{recurring}"
            risk = session.scalars(select(MachineRiskScore).where(MachineRiskScore.machine_id == machine.id)
                                   .order_by(MachineRiskScore.computed_at.desc()).limit(1)).first()
            if risk and risk.level in {"High", "Critical"}:
                basis.append(f"Predictive risk {risk.level} ({risk.score:.0f})")
                key = key or f"pm:{machine.id}:risk:{risk.level}:{utcnow():%Y%m%d}"
            if not key or session.scalar(select(PreventiveMaintenance.id).where(PreventiveMaintenance.dedupe_key == key)):
                continue
            session.add(PreventiveMaintenance(
                dedupe_key=key, machine_id=machine.id, basis=basis, recommended_by=utcnow() + timedelta(days=3),
                recommendation=f"Schedule preventive maintenance on {machine.id} per the manufacturer-approved service "
                               "plan; supervisor approval required.", is_simulated=machine.is_simulated))
            bus.bump(session, AGENT, "recommendations")
            bus.log(session, AGENT, run_id, "pm", f"Preventive maintenance recommended for {machine.id}: {'; '.join(basis)}")

    # ------------------------------------------------------------------ records entered by people
    # Each form / import is saved by the API and published as an event; AG-06 processes it here (event handlers below).
    def ticket_for(self, session, abnormality):
        for ticket in session.scalars(select(MaintenanceTicket).where(
                MaintenanceTicket.machine_id == abnormality.machine_id).order_by(MaintenanceTicket.id.desc()).limit(30)).all():
            if abnormality.id in (ticket.evidence or {}).get("related_abnormalities", []) or ticket.abnormality_id == abnormality.id:
                return ticket
        return None

    def _raise(self, session, machine, kind, severity, start, end, summary, evidence, dedupe, result, rows, tag=None):
        """Create an abnormality, or join the open one of the same machine, type and window (duplicate suppressed)."""
        cluster = self._open_cluster(session, machine.id, kind, start, tag)
        row = self._abnormality(session, machine, kind, severity, start, end, summary, evidence, dedupe, tag=tag)
        if row:
            rows.append(row)
        elif cluster:
            result["joined"].append({"abnormality_id": cluster.id, "type": kind,
                                     "note": "Same machine, type and window as an open alert - duplicate suppressed"})
        return row

    def evaluate_reading(self, session, machine, reading, result):
        """Compare one reading with the machine's configured thresholds. Returns new abnormalities."""
        rows, at, checks = [], reading.observed_at, result["checks"]
        ref = f"RDG-{reading.id}"
        for tag in ("temperature", "vibration", "current"):
            value = getattr(reading, tag)
            if value is None:
                continue
            limit = machine.thresholds.get(tag) or {}
            if not limit:
                checks.append({"check": tag.title(), "value": value, "limit": None, "outcome": "No limit configured"})
                continue
            out = ("max" in limit and value > limit["max"]) or ("min" in limit and value < limit["min"])
            checks.append({"check": tag.title(), "value": value, "limit": limit, "outcome": "Outside limit" if out else "Within limit"})
            if out:
                self._raise(session, machine, "SENSOR_THRESHOLD", "high", at, at,
                            f"{tag.title()} {value:g} {SENSOR_UNITS[tag]} outside approved limit {limit} "
                            f"({reading.data_source.lower()} reading)",
                            {"reading_id": ref, "value": value, "unit": SENSOR_UNITS[tag], "limits": limit,
                             "data_source": reading.data_source, "measurement_source": reading.measurement_source},
                            f"{machine.id}:SENSOR_THRESHOLD:{tag}:{at:%Y%m%d%H%M}", result, rows, tag=tag)
        if reading.cycle_time_s:
            if machine.standard_cycle_s:
                deviation = 100 * (reading.cycle_time_s - machine.standard_cycle_s) / machine.standard_cycle_s
                limit = self.rule(session, machine, "cycle_deviation_pct")
                out = abs(deviation) >= limit
                checks.append({"check": "Cycle time", "value": reading.cycle_time_s, "limit": f"±{limit:g}% of {machine.standard_cycle_s:g} s",
                               "outcome": f"{deviation:+.0f}% - outside limit" if out else f"{deviation:+.0f}% - within limit"})
                if out:
                    self._raise(session, machine, "CYCLE_TIME_VARIATION", "medium", at, at,
                                f"Cycle {reading.cycle_time_s:g} s vs standard {machine.standard_cycle_s:g} s ({deviation:+.0f}%, "
                                f"limit ±{limit:g}%)", {"reading_id": ref, "cycle_time_s": reading.cycle_time_s,
                                                        "standard_s": machine.standard_cycle_s, "deviation_pct": round(deviation, 1),
                                                        "limit_pct": limit},
                                f"{machine.id}:CYCLE_TIME_VARIATION:{at:%Y%m%d%H}", result, rows)
            else:
                checks.append({"check": "Cycle time", "value": reading.cycle_time_s, "limit": None,
                               "outcome": "No standard cycle in the machine master"})
        if reading.stoppage_count is not None:
            threshold = self.rule(session, machine, "max_stoppages")
            window = timedelta(minutes=self.rule(session, machine, "stoppage_window_minutes"))
            cluster = self._open_cluster(session, machine.id, "REPEATED_STOPPAGES", at - window)
            row, total = self._stoppage_abnormality(session, machine, at - window, at, threshold, window)
            checks.append({"check": "Stoppages", "value": total, "limit": f"< {threshold} in {int(window.total_seconds() // 60)} min",
                           "outcome": "Repeated stoppages" if total >= threshold else "Within limit"})
            if row:
                rows.append(row)
            elif cluster and total >= threshold:
                result["joined"].append({"abnormality_id": cluster.id, "type": "REPEATED_STOPPAGES",
                                         "note": "Same machine, type and window as an open alert - duplicate suppressed"})
        if reading.downtime_minutes:
            limit = self.rule(session, machine, "max_downtime_minutes")
            out = bool(limit) and reading.downtime_minutes >= limit
            checks.append({"check": "Downtime", "value": reading.downtime_minutes, "limit": f"< {limit:g} min" if limit else None,
                           "outcome": "Above limit" if out else "Within limit" if limit else "No limit configured"})
            if out:
                self._raise(session, machine, "LONG_DOWNTIME", "high", at - timedelta(minutes=reading.downtime_minutes), at,
                            f"{reading.downtime_minutes:g} min downtime reported, above the {limit:g} min limit",
                            {"reading_id": ref, "minutes": reading.downtime_minutes, "limit_minutes": limit},
                            f"{machine.id}:LONG_DOWNTIME:{ref}", result, rows)
        if reading.utilisation_pct is not None:
            limit = self.rule(session, machine, "min_utilisation_pct")
            out = bool(limit) and reading.utilisation_pct < limit
            checks.append({"check": "Utilisation", "value": reading.utilisation_pct, "limit": f"≥ {limit:g}%" if limit else None,
                           "outcome": "Below minimum" if out else "Within limit" if limit else "No limit configured"})
            if out:
                self._raise(session, machine, "LOW_UTILISATION", "medium", at, at,
                            f"Utilisation {reading.utilisation_pct:.1f}% below the {limit:g}% minimum",
                            {"reading_id": ref, "utilisation_pct": reading.utilisation_pct, "limit_pct": limit},
                            f"{machine.id}:LOW_UTILISATION:{at:%Y%m%d}", result, rows)
        return rows

    def apply_reading(self, session, machine, reading, result):
        """Store what the reading says in the shared tables (status, sensor readings, cycle event, downtime).
        Only measured values are written; nothing is filled in."""
        at, now = reading.observed_at, utcnow()
        label = "Imported" if reading.data_source == "Imported" else "Manual"
        source = f"{label} - {reading.entered_by}"[:40]
        applied, notes = result["applied"], result["notes"]
        status = session.get(MachineStatus, machine.id)
        if status is None:
            status = MachineStatus(machine_id=machine.id, state="UNKNOWN", is_simulated=False)
            session.add(status)
        if fed_by_people(machine):
            newer = status.last_heartbeat is None or at >= status.last_heartbeat
            if reading.state and newer:
                status.reported_state, status.last_heartbeat = reading.state, at
                applied.append(f"state {reading.state}")
                if reading.state == "RUN":
                    for record in session.scalars(select(DowntimeRecord).where(
                            DowntimeRecord.machine_id == machine.id, DowntimeRecord.ended_at.is_(None))).all():
                        record.ended_at = max(at, record.started_at)
                        record.duration_s = (record.ended_at - record.started_at).total_seconds()
                        applied.append(f"closed open downtime ({record.reason})")
                elif reading.state == "DOWN" and not reading.downtime_minutes and not session.scalar(select(DowntimeRecord.id).where(
                        DowntimeRecord.machine_id == machine.id, DowntimeRecord.ended_at.is_(None))):
                    session.add(DowntimeRecord(record_key=f"RDG-{reading.id}-DOWN", machine_id=machine.id, started_at=at,
                                               reason="Unplanned stop (reading shows DOWN)", planned=False))
                    applied.append("opened unplanned downtime")
            elif reading.state:
                notes.append(f"State {reading.state} kept as history: a newer entry already exists for {machine.id}")
            if newer and reading.utilisation_pct is not None:
                status.utilization_pct = reading.utilisation_pct
                applied.append(f"utilisation {reading.utilisation_pct:.1f}%")
            if newer and reading.cycle_time_s:
                status.cycle_time_s = reading.cycle_time_s
            if reading.operating_minutes:
                status.operating_hours = round((status.operating_hours or 0) + reading.operating_minutes / 60, 2)
                applied.append(f"operating hours +{reading.operating_minutes / 60:.2f} h")
            status.source, status.updated_at, status.is_simulated = source, now, False
        elif reading.state:
            notes.append(f"State not applied: {machine.id} gets its state from {machine.data_source} automatically; "
                         "the reading is kept as history")
        for tag in ("temperature", "vibration", "current"):
            value = getattr(reading, tag)
            if value is None or tag not in machine.sensors:
                continue
            if not session.scalar(select(SensorReading.id).where(SensorReading.machine_id == machine.id,
                                                                 SensorReading.tag == tag, SensorReading.observed_at == at)):
                session.add(SensorReading(machine_id=machine.id, tag=tag, value=value, unit=SENSOR_UNITS[tag],
                                          observed_at=at, source=source, is_simulated=False))
                applied.append(f"{tag} {value:g} {SENSOR_UNITS[tag]}")
        if reading.cycle_time_s and not session.scalar(select(MachineEvent.id).where(MachineEvent.event_key == f"RDG-{reading.id}-CYCLE")):
            session.add(MachineEvent(event_key=f"RDG-{reading.id}-CYCLE", machine_id=machine.id, event_type="CYCLE",
                                     occurred_at=at, cycle_time_s=reading.cycle_time_s, batch_id=status.current_batch_id,
                                     details=reading.observations, source=source))
            applied.append(f"cycle {reading.cycle_time_s:g} s")
        if reading.downtime_minutes and not session.scalar(select(DowntimeRecord.id).where(
                DowntimeRecord.record_key == f"RDG-{reading.id}-DT")):
            session.add(DowntimeRecord(record_key=f"RDG-{reading.id}-DT", machine_id=machine.id,
                                       started_at=at - timedelta(minutes=reading.downtime_minutes), ended_at=at,
                                       duration_s=reading.downtime_minutes * 60, reason=f"Downtime reported in {label.lower()} reading",
                                       planned=False))
            applied.append(f"downtime {reading.downtime_minutes:g} min")
        session.flush()

    def process_reading(self, session, run_id, reading, evaluate=True, detect_rules=True):
        """Validate -> store -> compare with thresholds -> stoppages, cycle, utilisation, downtime -> abnormalities
        (ticket draft, notifications, AG-07) -> risk. A normal reading only updates the dashboards."""
        now = utcnow()
        result = {"checks": [], "applied": [], "joined": [], "abnormalities": [], "notes": [], "validation": []}
        machine = session.get(Machine, reading.machine_id)
        if machine is None or not machine.active:
            reading.status, reading.processed_at = "Rejected", now
            reading.result = {**result, "outcome": "Rejected",
                              "notes": [f"{reading.machine_id} is not an active machine; the reading is kept but not evaluated"]}
            return reading.result
        result["validation"] = ["Machine is in the master and active", "Time is not in the future",
                                "Only sensors configured on the machine carry values", "Missing values left empty"]
        self.apply_reading(session, machine, reading, result)
        rows = []
        if evaluate and reading.observed_at >= now - timedelta(hours=24):
            rows = self.evaluate_reading(session, machine, reading, result)
            self._announce(session, run_id, rows)
            if detect_rules:
                self.refresh_states(session, run_id, [machine.id])
                rows += self.detect(session, run_id, [machine.id])
        elif evaluate:
            result["notes"].append("Older than 24 h: stored as history for trends and risk; no live alert raised")
        for row in rows:
            self.handle_abnormality(session, run_id, row)
        for row in rows:
            ticket = self.ticket_for(session, row)
            result["abnormalities"].append({"abnormality_id": row.id, "type": row.abnormality_type, "priority": row.priority,
                                            "summary": row.summary, "ticket_no": ticket.ticket_no if ticket else None})
        if detect_rules:
            self.score_risk(session, run_id, [machine.id])
        result["outcome"] = "Abnormal" if rows else "Duplicate of open alert" if result["joined"] else "Normal"
        if not rows and not result["joined"]:
            result["notes"].append("All checks within configured limits: dashboards updated, no alert raised")
        reading.result, reading.status, reading.processed_at = result, "Processed", now
        bus.log(session, AGENT, run_id, "reading", f"Processed {reading.data_source.lower()} reading #{reading.id} for "
                f"{machine.id}: {result['outcome'].lower()}; stored {', '.join(result['applied']) or 'no new values'}",
                level="warning" if rows else "info", machine_id=machine.id)
        bus.bump(session, AGENT, "records_processed")
        return result

    def process_import(self, session, run_id, batch):
        readings = session.scalars(select(MachineReading).where(
            MachineReading.import_id == batch.id, MachineReading.status == "Received").order_by(MachineReading.observed_at)).all()
        machines, abnormal = set(), 0
        for reading in readings:
            result = self.process_reading(session, run_id, reading, evaluate=True, detect_rules=False)
            machines.add(reading.machine_id)
            abnormal += len(result.get("abnormalities", []))
        found = []
        if machines:                     # state rules and risk once per machine, not once per row
            self.refresh_states(session, run_id, sorted(machines))
            found = self.detect(session, run_id, sorted(machines))
            for row in found:
                self.handle_abnormality(session, run_id, row)
            self.score_risk(session, run_id, sorted(machines))
        batch.status = "Processed"
        bus.log(session, AGENT, run_id, "import", f"Processed import #{batch.id} ({batch.filename}): {len(readings)} reading(s) "
                f"for {', '.join(sorted(machines)) or 'no machine'}; {abnormal + len(found)} abnormalit"
                f"{'y' if abnormal + len(found) == 1 else 'ies'} raised")

    def process_breakdown(self, session, run_id, report):
        now = utcnow()
        machine = session.get(Machine, report.machine_id)
        analysis = {"validation": [], "steps": []}
        if machine is None or not machine.active:
            report.status, report.processed_at = "Rejected", now
            report.analysis = {"validation": [f"{report.machine_id} is not an active machine"]}
            return
        analysis["validation"] = ["Machine is in the master and active", "Breakdown time is not in the future",
                                  "Description and machine condition given"]
        recurring_days = config(session, "recurring_failure_window_days", 30)
        history = session.scalars(select(BreakdownHistory).where(
            BreakdownHistory.machine_id == machine.id, BreakdownHistory.started_at >= report.occurred_at - timedelta(days=90))
            .order_by(BreakdownHistory.started_at.desc())).all()
        same_code = [h for h in history if report.failure_code and h.failure_code == report.failure_code
                     and h.started_at >= report.occurred_at - timedelta(days=recurring_days)]
        same_type = session.scalar(select(func.count()).select_from(BreakdownReport).where(
            BreakdownReport.machine_id == machine.id, BreakdownReport.breakdown_type == report.breakdown_type,
            BreakdownReport.id != report.id, BreakdownReport.occurred_at >= report.occurred_at - timedelta(days=90))) or 0
        analysis["history"] = {"breakdowns_90d": len(history), "same_failure_code": len(same_code),
                               "same_type_reports_90d": same_type,
                               "records": [{"id": f"EV-BH-{h.id}", "failure_code": h.failure_code, "started_at": iso(h.started_at),
                                            "description": h.description} for h in history[:8]]}
        analysis["steps"].append(f"Read {len(history)} breakdown record(s) from the last 90 days")
        # duplicate: an earlier report for the same machine and problem within 4 h whose ticket is still open
        for other in session.scalars(select(BreakdownReport).where(
                BreakdownReport.machine_id == machine.id, BreakdownReport.id != report.id,
                BreakdownReport.status == "Processed", BreakdownReport.occurred_at >= report.occurred_at - timedelta(hours=4),
                BreakdownReport.occurred_at <= report.occurred_at + timedelta(hours=4))).all():
            same_problem = other.breakdown_type == report.breakdown_type or (report.failure_code and other.failure_code == report.failure_code)
            ticket = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.ticket_no == other.ticket_no)).first() \
                if other.ticket_no else None
            if same_problem and (ticket is None or ticket.status not in CLOSED_TICKET):
                report.status, report.duplicate_of, report.processed_at = "Duplicate", other.report_no, now
                report.ticket_no, report.abnormality_id, report.priority = other.ticket_no, other.abnormality_id, other.priority
                if ticket:
                    ticket.evidence = {**ticket.evidence, "related_reports": list(ticket.evidence.get("related_reports", []))
                                       + [report.report_no]}
                abnormality = session.get(MachineAbnormality, other.abnormality_id) if other.abnormality_id else None
                if abnormality:
                    abnormality.evidence = {**abnormality.evidence, "further_reports": list(abnormality.evidence.get(
                        "further_reports", [])) + [{"report_no": report.report_no, "reported_by": report.reported_by,
                                                    "description": report.description}]}
                analysis["duplicate_of"] = other.report_no
                analysis["steps"].append(f"Duplicate of {other.report_no} (same machine and problem within 4 h); "
                                         f"added to {other.ticket_no or 'its record'} - no second ticket or alert")
                report.analysis = analysis
                bus.log(session, AGENT, run_id, "breakdown", f"{report.report_no} on {machine.id} is a duplicate of "
                        f"{other.report_no}; attached to {other.ticket_no or 'the open report'}", machine_id=machine.id)
                return
        code = report.failure_code or f"UNCODED-{report.breakdown_type.split()[0].upper()}"
        session.add(BreakdownHistory(record_key=f"BR-{report.report_no}", machine_id=machine.id, failure_code=code[:40],
                                     description=f"{report.breakdown_type}: {report.description}"[:2000],
                                     started_at=report.occurred_at, source="Breakdown report", is_simulated=False))
        stopped = report.machine_condition in {"Stopped", "Unsafe - isolated"}
        if fed_by_people(machine) and stopped:
            status = session.get(MachineStatus, machine.id)
            if status and (status.last_heartbeat is None or report.occurred_at >= status.last_heartbeat):
                status.reported_state, status.last_heartbeat = "DOWN", report.occurred_at
                status.source, status.updated_at = f"Breakdown - {report.reported_by}"[:40], now
            if not session.scalar(select(DowntimeRecord.id).where(DowntimeRecord.machine_id == machine.id,
                                                                  DowntimeRecord.ended_at.is_(None))):
                session.add(DowntimeRecord(record_key=f"BR-{report.report_no}-DT", machine_id=machine.id,
                                           started_at=report.occurred_at, reason="Breakdown", failure_code=report.failure_code,
                                           planned=False))
            session.add(MachineEvent(event_key=f"BR-{report.report_no}-FAULT", machine_id=machine.id, event_type="FAULT",
                                     occurred_at=report.occurred_at, failure_code=report.failure_code,
                                     details=report.description[:2000], source=f"Breakdown - {report.reported_by}"[:40]))
        rule_priority = "P1" if machine.critical or machine.sole_constraint or machine.criticality == "High" \
            or report.machine_condition == "Unsafe - isolated" or (report.production_interrupted and stopped) \
            else "P2" if report.production_interrupted or stopped else "P3"
        priority = min(rule_priority, report.priority_recommended or "P3")
        analysis["priority"] = {"recommended_by_reporter": report.priority_recommended, "rules": rule_priority, "final": priority,
                                "reason": "The more urgent of the reporter's recommendation and the AG-06 rule (machine criticality, "
                                          "condition, production interruption)"}
        recurring = len(same_code) >= 1
        batches = affected_batches(session, machine.id, report.occurred_at - timedelta(hours=1), max(report.occurred_at, now))
        row = MachineAbnormality(
            dedupe_key=f"{machine.id}:BREAKDOWN_REPORTED:{report.report_no}", machine_id=machine.id,
            abnormality_type="BREAKDOWN_REPORTED", severity={"P1": "critical", "P2": "high"}.get(priority, "medium"),
            priority=priority, window_start=report.occurred_at, window_end=report.occurred_at,
            summary=f"{report.breakdown_type} breakdown reported by {report.reported_by}: {report.description}"[:2000],
            evidence={"report_no": report.report_no, "breakdown_type": report.breakdown_type, "failure_code": report.failure_code,
                      "machine_condition": report.machine_condition, "symptoms": report.symptoms,
                      "production_interrupted": report.production_interrupted, "work_order_id": report.work_order_id,
                      "recurring": recurring, "same_code_count": len(same_code) + 1, "recurring_window_days": recurring_days},
            affected_batches=batches, correlation_id=bus.new_correlation_id(), source="Breakdown report",
            reported_by=report.reported_by, is_simulated=False)
        session.add(row)
        session.flush()
        self._announce(session, run_id, [row])
        self.handle_abnormality(session, run_id, row)
        ticket = self.ticket_for(session, row)
        if ticket and report.work_order_id and report.work_order_id not in {w.get("work_order_id") for w in ticket.affected_work_orders}:
            order = session.get(WorkOrder, report.work_order_id)
            ticket.affected_work_orders = list(ticket.affected_work_orders) + [
                {"work_order_id": order.id, "product_id": order.product_id, "quantity": order.quantity,
                 "due_date": iso(order.due_date), "customer_order": order.customer_order} if order else
                {"work_order_id": report.work_order_id, "product_id": None, "quantity": None, "due_date": None,
                 "customer_order": None, "note": "Given by the reporter; not found in MES / ERP"}]
        analysis.update({
            "recurring": {"failure_code": report.failure_code, "count": len(same_code) + 1, "window_days": recurring_days,
                          "recurring": recurring},
            "potential_causes": ticket.possible_causes[:6] if ticket else [],
            "recommended_checks": (ticket.evidence or {}).get("inspection_steps", []) if ticket else [],
            "affected_work_orders": ticket.affected_work_orders if ticket else [],
            "affected_batches": [b["batch_id"] for b in batches],
            "notified": ["Maintenance Supervisor", "Production", "Master"],
            "note": "Potential causes are hypotheses with evidence; a root cause is confirmed only by a person after inspection.",
        })
        analysis["steps"] += [f"Recurring pattern: {'yes' if recurring else 'no'}", "No duplicate open report found",
                              f"Ticket draft {ticket.ticket_no if ticket else '-'} for supervisor review",
                              "Notified Maintenance Supervisor, Production and Master; evidence shared with AG-07"]
        report.status, report.priority, report.processed_at = "Processed", priority, now
        report.abnormality_id, report.ticket_no, report.analysis = row.id, ticket.ticket_no if ticket else None, analysis
        bus.log(session, AGENT, run_id, "breakdown", f"Processed breakdown {report.report_no} on {machine.id} ({priority}): "
                f"ticket {report.ticket_no or '-'}", correlation_id=row.correlation_id, machine_id=machine.id)

    def process_repair_update(self, session, run_id, update):
        ticket = session.get(MaintenanceTicket, update.ticket_id)
        if ticket is None:
            return
        machine_id = ticket.machine_id
        correlation = bus.new_correlation_id()
        if update.status == "Awaiting Spare Parts":
            parts = ", ".join(f"{p.get('part')} ×{p.get('qty', 1)}" for p in update.spare_parts) or "parts not listed"
            bus.notify(session, ["Maintenance", "Production"], f"{ticket.ticket_no} waiting for spare parts",
                       f"Repair of {machine_id} is waiting for spare parts ({parts}). Engineer's estimated completion: "
                       f"{iso(update.estimated_completion_at) or 'not given'}.", source=AGENT,
                       dedupe_key=f"repair:{update.id}:parts", severity="warning", ref_type="ticket", ref_id=ticket.ticket_no,
                       correlation_id=correlation)
        elif update.status in {"Repair Completed", "Verification Pending"}:
            bus.notify(session, ["Maintenance", "Production"], f"{ticket.ticket_no}: {update.status.lower()} on {machine_id}",
                       f"{update.status} recorded by {update.entered_by}. A Maintenance Supervisor verifies and closes the ticket; "
                       "the machine is released only through an approved return to service.", source=AGENT,
                       dedupe_key=f"repair:{update.id}:done", severity="info", ref_type="ticket", ref_id=ticket.ticket_no,
                       correlation_id=correlation)
        else:
            bus.notify(session, ["Maintenance"], f"{ticket.ticket_no}: {update.status.lower()} on {machine_id}",
                       f"Repair update by {update.entered_by}: {update.status}."
                       + (f" Action: {update.repair_action}" if update.repair_action else ""), source=AGENT,
                       dedupe_key=f"repair:{update.id}:update", severity="info", ref_type="ticket", ref_id=ticket.ticket_no,
                       correlation_id=correlation)
        if update.verified_cause:
            bus.log(session, AGENT, run_id, "repair", f"Engineer {update.entered_by} recorded a verified cause on {ticket.ticket_no}; "
                    "AG-06 keeps its own causes as hypotheses", ticket=ticket.ticket_no, machine_id=machine_id)
        bus.log(session, AGENT, run_id, "repair", f"Repair update on {ticket.ticket_no} ({update.status}); AG-06 keeps monitoring "
                f"{machine_id} until the ticket is closed", ticket=ticket.ticket_no, machine_id=machine_id)

    def process_activity(self, session, run_id, activity):
        """Analyse a maintenance record and recommend future preventive maintenance (supervisor approval needed)."""
        now = utcnow()
        machine = session.get(Machine, activity.machine_id)
        if machine is None:
            activity.status = "Rejected"
            return
        steps, recommendations = [], []
        if machine.last_maintenance_at is None or activity.actual_date > machine.last_maintenance_at:
            machine.last_maintenance_at = activity.actual_date
            steps.append("Machine master: last maintenance date updated")
        status = session.get(MachineStatus, machine.id)
        if activity.maintenance_type == "Preventive" and status and status.operating_hours is not None:
            machine.hours_at_last_pm = status.operating_hours
            steps.append(f"PM hour counter reset at {status.operating_hours:g} h")
        if activity.pm_id:
            pm = session.get(PreventiveMaintenance, activity.pm_id)
            if pm and pm.machine_id == machine.id and pm.status == "Approved":
                pm.status = "Completed"
                steps.append(f"Approved recommendation #{pm.id} marked completed")
        # 1. next preventive maintenance date
        basis, dates = [], []
        if machine.pm_interval_hours and machine.planned_hours_per_day:
            days = machine.pm_interval_hours / machine.planned_hours_per_day
            dates.append(activity.actual_date + timedelta(days=days))
            basis.append(f"PM interval {machine.pm_interval_hours:g} h at {machine.planned_hours_per_day:g} planned h/day "
                         f"= every {days:.0f} days")
        if activity.next_recommended_date:
            dates.append(activity.next_recommended_date)
            basis.append(f"Engineer {activity.engineer} recommends {activity.next_recommended_date:%d %b %Y}")
        if dates:
            recommendations.append(("Preventive", min(dates), basis,
                                    f"Next preventive maintenance on {machine.id} by {min(dates):%d %b %Y}"))
        # 2. checklist items that were not OK
        failed = [c for c in activity.checklist if str(c.get("result", "")).lower() in {"not ok", "nok", "fail"}]
        if failed:
            recommendations.append(("Inspection", activity.actual_date + timedelta(days=7),
                                    [f"Checklist item not OK: {c.get('item')}" + (f" ({c['note']})" if c.get("note") else "") for c in failed],
                                    f"Follow-up check on {machine.id} for {len(failed)} checklist item(s) not OK"))
        # 3. abnormal conditions seen during maintenance
        if activity.observed_abnormalities:
            recommendations.append(("Inspection", activity.actual_date + timedelta(days=3),
                                    [f"Observed during {activity.maintenance_type.lower()} maintenance: {activity.observed_abnormalities}"],
                                    f"Follow-up inspection on {machine.id} for the abnormal condition seen during maintenance"))
        # 4. components replaced repeatedly (180 days)
        history = session.scalars(select(MaintenanceActivity).where(
            MaintenanceActivity.machine_id == machine.id, MaintenanceActivity.actual_date >= activity.actual_date - timedelta(days=180))).all()
        counts = Counter(str(p.get("part", "")).strip().lower() for a in history for p in a.components_replaced if p.get("part"))
        for part in {str(p.get("part", "")).strip().lower() for p in activity.components_replaced if p.get("part")}:
            if counts[part] >= 2:
                recommendations.append(("Condition-based", activity.actual_date + timedelta(days=14),
                                        [f"'{part}' replaced {counts[part]} times on {machine.id} in 180 days"],
                                        f"Review the failure mode and replacement interval of '{part}' on {machine.id}"))
        created = []
        for index, (kind, due, why, text_) in enumerate(recommendations):
            key = f"pm:activity:{activity.id}:{index}"
            if session.scalar(select(PreventiveMaintenance.id).where(PreventiveMaintenance.dedupe_key == key)):
                continue
            pm = PreventiveMaintenance(dedupe_key=key, machine_id=machine.id, basis=why, recommended_by=due,
                                       recommendation=f"{text_}; supervisor approval required before anything is scheduled.",
                                       source="Maintenance record analysis", activity_id=activity.id, maintenance_type=kind,
                                       is_simulated=False)
            session.add(pm)
            session.flush()
            created.append({"id": pm.id, "type": kind, "due": iso(due), "recommendation": pm.recommendation, "basis": why})
        if created:
            bus.bump(session, AGENT, "recommendations", len(created))
            bus.notify(session, ["Maintenance"], f"{len(created)} maintenance recommendation(s) for {machine.id}",
                       f"AG-06 analysed {activity.activity_no} and recommends: " + "; ".join(c["recommendation"] for c in created),
                       source=AGENT, dedupe_key=f"activity:{activity.id}", ref_type="machine", ref_id=machine.id)
        activity.analysis = {"steps": steps, "recommendations": created,
                             "note": "Recommendations wait for Maintenance Supervisor approval; nothing is scheduled automatically."}
        activity.status, activity.processed_at = "Processed", now
        bus.log(session, AGENT, run_id, "pm", f"Analysed {activity.activity_no} on {machine.id}: {len(created)} PM recommendation(s) "
                "pending supervisor approval", machine_id=machine.id)

    def monitor_open_tickets(self, session, run_id):
        """AG-06 keeps watching a machine until its ticket is closed: new alerts and the latest data are noted on the ticket."""
        for ticket in session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.status.not_in(CLOSED_TICKET))).all():
            status = session.get(MachineStatus, ticket.machine_id)
            related = set(ticket.evidence.get("related_abnormalities", []))
            newer = [a.id for a in session.scalars(select(MachineAbnormality).where(
                MachineAbnormality.machine_id == ticket.machine_id, MachineAbnormality.detected_at >= ticket.created_at)).all()
                if a.id not in related]
            snapshot = {"state": status.state if status else "UNKNOWN", "new_abnormalities": newer,
                        "last_data_at": iso(status.last_heartbeat) if status else None}
            previous = {k: v for k, v in (ticket.evidence.get("monitoring") or {}).items() if k != "checked_at"}
            if previous != snapshot:
                ticket.evidence = {**ticket.evidence, "monitoring": {**snapshot, "checked_at": iso(utcnow())}}
                if set(newer) - set(previous.get("new_abnormalities", [])):
                    bus.log(session, AGENT, run_id, "monitor", f"{ticket.machine_id} still under ticket {ticket.ticket_no}: "
                            f"{len(newer)} new alert(s) since the ticket was raised", ticket=ticket.ticket_no,
                            machine_id=ticket.machine_id, level="warning")

    def on_record_event(self, session, run_id, event):
        payload = event.payload or {}
        if event.event_type == "machine.reading.recorded":
            reading = session.get(MachineReading, payload["reading_id"])
            if reading and reading.status == "Received":
                self.process_reading(session, run_id, reading)
        elif event.event_type == "machine.readings.imported":
            batch = session.get(ReadingImport, payload["import_id"])
            if batch and batch.status == "Received":
                self.process_import(session, run_id, batch)
        elif event.event_type == "machine.breakdown.reported":
            report = session.get(BreakdownReport, payload["report_id"])
            if report and report.status == "Received":
                self.process_breakdown(session, run_id, report)
        elif event.event_type == "maintenance.repair.updated":
            update = session.get(RepairUpdate, payload["update_id"])
            if update:
                self.process_repair_update(session, run_id, update)
        elif event.event_type == "maintenance.activity.recorded":
            activity = session.get(MaintenanceActivity, payload["activity_id"])
            if activity and activity.status == "Received":
                self.process_activity(session, run_id, activity)

    # ------------------------------------------------------------------ inter-agent
    def process_events(self, run_id):
        handled = 0
        with self.hub.db.session() as session:
            ids = bus.claim(session, AGENT)
        for event_id in ids:
            with self.hub.db.session() as session:
                event = session.get(AgentEvent, event_id)
                try:
                    with session.begin_nested():
                        if event.event_type == "quality.correlation.requested":
                            self.answer_correlation(session, run_id, event)
                        elif event.event_type in RECORD_EVENTS:
                            self.on_record_event(session, run_id, event)
                    bus.finish(event)
                    handled += 1
                except Exception as exc:  # retried with backoff by the bus
                    bus.finish(event, f"{type(exc).__name__}: {exc}")
                    bus.bump(session, AGENT, "failed_tasks")
                    bus.log(session, AGENT, run_id, "event", f"Failed to process {event.event_type}: {exc}", level="error",
                            correlation_id=event.correlation_id)
                bus.wake_after_commit(session)
        return handled

    def answer_correlation(self, session, run_id, event):
        start = event.production_start or utcnow() - timedelta(hours=4)
        end = event.production_end or utcnow()
        machines = event.payload.get("machines") or [event.machine_id]
        bus.log(session, AGENT, run_id, "correlation", f"Received machine-history request from AG-07 for "
                f"{', '.join(m for m in machines if m)} (batch {event.batch_id})", correlation_id=event.correlation_id)
        evidence = {m: machine_evidence(session, m, start, end) for m in machines if m}
        refs = [item["id"] for data in evidence.values() if data.get("machine_known")
                for key in ("abnormalities", "stoppages", "downtime") for item in data[key]]
        abnormal = sum(len(data.get("abnormalities", [])) for data in evidence.values())
        bus.publish(session, "maintenance.correlation.completed", AGENT, target="AG-07",
                    dedupe_key=f"correlation-response:{event.event_id}", correlation_id=event.correlation_id,
                    causation_id=event.event_id, hop=event.hop + 1, machine_id=event.machine_id, batch_id=event.batch_id,
                    product_id=event.product_id, window=(start, end),
                    payload={"spike_id": event.payload.get("spike_id"), "machines": evidence}, evidence_refs=refs,
                    is_simulated=event.is_simulated)
        bus.log(session, AGENT, run_id, "correlation", f"Returned evidence to AG-07: {abnormal} abnormalit"
                f"{'y' if abnormal == 1 else 'ies'}, {len(refs)} referenced record(s) in the production window",
                correlation_id=event.correlation_id)
