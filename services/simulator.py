"""Real-time manufacturing demo simulator (demo mode only; every record is flagged is_simulated).

It plays the part of the plant's source systems: MES/MQTT (machine status, cycles, stops, sensor
readings), CMMS (repair progress/closure) and QMS (inspection lots and complaints into AG-07). It never
calls agent logic directly: the agents discover the data through their own monitoring, exactly as they
would with live integrations.
"""
from datetime import datetime, timedelta
import math
import random

from sqlalchemy import select

from services import bus
from services.db import utcnow
from services.models import (
    AgentConfiguration, Batch, BreakdownHistory, DowntimeRecord, Machine, MachineEvent, MachineStatus,
    MaintenanceTicket, QualityHold, SensorReading,
)
from services.seed import MACHINE_PRODUCT

NORMAL = {"temperature": {"casting": (215, 8), "machining": (48, 3), "assembly": (238, 4), "default": (40, 3)},
          "vibration": (2.6, 0.5), "current": (19, 2), "pressure": {"casting": (820, 40), "forming": (160, 12),
                                                                     "testing": (5.4, 0.2), "default": (100, 5)}}
UNITS = {"temperature": "°C", "vibration": "mm/s", "current": "A", "pressure": "bar"}

# Realistic behaviour per machine: target utilisation %, minor stops per day, its usual stop codes, cycle-time bias.
PROFILE = {
    "DIE-01": (84, 6, ("DIE-SPRAY-FAULT", "EXTRACTOR-JAM", "LADLE-TIMEOUT"), 1.00),
    "DIE-02": (80, 7, ("EXTRACTOR-JAM", "DIE-SPRAY-FAULT", "TRIM-PRESS-WAIT"), 1.02),
    "DIE-03": (82, 6, ("LADLE-TIMEOUT", "DIE-SPRAY-FAULT", "EXTRACTOR-JAM"), 1.00),
    "DIE-04": (86, 5, ("DIE-SPRAY-FAULT", "LADLE-TIMEOUT", "VACUUM-FAULT"), 1.01),
    "VMC-01": (88, 4, ("TOOL-CHANGE-FAIL", "CHIP-JAM", "DOOR-OPEN"), 1.00),
    "VMC-02": (85, 6, ("TOOL-CHANGE-FAIL", "CHIP-JAM", "PROBE-FAIL"), 1.02),
    "VMC-03": (90, 4, ("CHIP-JAM", "DOOR-OPEN", "TOOL-CHANGE-FAIL"), 1.00),
    "VMC-04": (78, 5, ("PROBE-FAIL", "CHIP-JAM", "DOOR-OPEN"), 1.04),
    "CNC-12": (72, 8, ("BAR-FEED-JAM", "COOLANT-LOW", "CHUCK-PRESSURE"), 1.06),
    "PRS-02": (76, 6, ("MISFEED", "DIE-PROTECT", "LIGHT-CURTAIN"), 1.00),
    "LT-01": (64, 3, ("FIXTURE-SEAL", "PART-WAIT"), 1.00),
    "SMT-07": (91, 5, ("FEEDER-EMPTY", "NOZZLE-PICKUP", "PCB-JAM"), 1.00),
}
DEFAULT_PROFILE = (80, 5, ("MINOR-JAM", "MATERIAL-WAIT"), 1.00)
# Idle episodes while the machine is healthy: name, min / max minutes, planned?, weight
IDLE_REASONS = (("Changeover", 15, 35, True, 0.35), ("Material wait", 5, 20, False, 0.35),
                ("Quality check", 5, 12, True, 0.30))
WEAR_MM_S_PER_DAY = {"VMC-02": 0.05, "CNC-12": 0.04}       # slow bearing wear shows as slowly rising vibration
# Product quality: normal rejection % and the defects that usually cause it (weights)
PRODUCT_QUALITY = {
    "PH-300": (1.9, {"POROSITY": 5, "BLOWHOLE": 2, "LEAK": 2, "DIMENSIONAL": 1}),
    "BRK-110": (1.6, {"BURR": 4, "DIMENSIONAL": 3, "SURFACE": 1}),
    "GBX-220": (2.1, {"DIMENSIONAL": 3, "SURFACE": 3, "POROSITY": 1}),
    "VLV-80": (2.0, {"THREAD": 3, "POROSITY": 2, "DIMENSIONAL": 2}),
    "SHF-500": (1.3, {"RUNOUT": 3, "DIMENSIONAL": 3, "SURFACE": 1}),
    "BKT-40": (1.2, {"BURR": 3, "DIMENSIONAL": 2, "CRACK": 1}),
}
SHIFT_FACTOR = {"A": 1.0, "B": 1.0, "C": 1.12}           # the night shift runs slightly worse
# Incoming material (IQC): material, supplier, normal rejection %, sample size, typical defects.
# One supplier per material, so a supplier's rate is compared only with its own history.
MATERIALS = [
    ("ALU-INGOT-ADC12", "Sunrise Alloys", 0.9, 500, {"CHEMISTRY-OUT": 2, "INCLUSION": 3}),
    ("ALU-INGOT-A380", "Eastgate Metals", 5.8, 250, {"INCLUSION": 4, "CHEMISTRY-OUT": 2, "OXIDE": 2}),
    ("STEEL-BAR-EN8", "Northfield Steel", 1.6, 300, {"HARDNESS": 2, "DIMENSIONAL": 3}),
    ("O-RING-NBR-40", "Riverside Seals", 1.0, 800, {"FLASH": 3, "DIMENSIONAL": 2}),
    ("PCB-CTRL-07", "Prime Electro Parts", 1.4, 400, {"SOLDER-MASK": 2, "WARPAGE": 1, "SHORT": 1}),
]
HISTORY_BREAKDOWNS = [   # one-off past breakdowns with distinct codes, so they do not count as recurring failures
    ("SIM-H2-BH-DIE02", "DIE-02", "EJECTOR-PIN-BREAK", 21, 150, "Ejector pin broken; die pulled and pin replaced"),
    ("SIM-H2-BH-VMC02", "VMC-02", "ATC-ARM-ALIGN", 16, 90, "Tool changer arm misaligned; arm re-taught"),
    ("SIM-H2-BH-PRS02", "PRS-02", "CLUTCH-BRAKE-WEAR", 27, 240, "Clutch-brake wear; friction pads replaced"),
    ("SIM-H2-BH-SMT07", "SMT-07", "CONVEYOR-BELT", 8, 60, "Board conveyor belt slipping; belt replaced"),
    ("SIM-H2-BH-LT01", "LT-01", "FIXTURE-SEAL-WORN", 5, 45, "Fixture seal worn; seal replaced"),
    ("SIM-H2-BH-VMC04", "VMC-04", "SPINDLE-DRAWBAR", 13, 120, "Drawbar clamping force low; disc springs replaced"),
]

SCENARIOS = {
    "normal_production": "Normal production: clear all simulated faults",
    "machine_breakdown": "Machine breakdown on VMC-01 (unexpected DOWN state with fault code)",
    "repeated_stoppages": "Repeated stoppages on VMC-02 (4 stops in 90 minutes)",
    "abnormal_cycle_time": "Abnormal cycle time on CNC-12 (+45% vs standard)",
    "sensor_threshold_violation": "Sensor threshold violation: VMC-02 vibration 9.4 mm/s",
    "missing_sensor_data": "Missing sensor data: VMC-04 heartbeat and readings stop",
    "high_product_rejection": "High product rejection: BRK-110 lot at 9% (no machine fault)",
    "customer_complaint": "Customer complaint email about PH-300 porosity leaks (batch CAST-105)",
    "combined_incident": "Combined incident: VMC-03 5 stops/2 h + 95 s cycles, then CAST-105 36/300 rejected",
    "machine_recovery": "Machine recovery: faults cleared, CMMS closes open repair tickets",
    "quality_verification": "Quality verification after corrective action: next PH-300 lot at normal rate",
}


class Simulator:
    def __init__(self, hub, seed=None):
        self.hub = hub
        self.random = random.Random(seed)

    # ------------------------------------------------------------------ state
    def _get(self, session, key, default=None):
        row = session.query(AgentConfiguration).filter_by(agent_id="SIMULATOR", key=key).first()
        return row.value if row else default

    def _put(self, session, key, value):
        row = session.query(AgentConfiguration).filter_by(agent_id="SIMULATOR", key=key).first()
        if row:
            row.value = value
        else:
            session.add(AgentConfiguration(agent_id="SIMULATOR", key=key, value=value))

    def status(self):
        with self.hub.db.session() as session:
            return {"enabled": self.hub.settings.demo, "running": bool(self._get(session, "running", True)),
                    "interval_seconds": self.hub.settings.simulator_seconds, "ticks": self._get(session, "ticks", 0),
                    "last_tick_at": self._get(session, "last_tick_at"), "overrides": self._get(session, "overrides", {}),
                    "pending": self._get(session, "pending", []), "history": self._get(session, "history", [])[-20:],
                    "scenarios": [{"id": key, "description": text} for key, text in SCENARIOS.items()]}

    def control(self, action):
        if not self.hub.settings.demo:
            raise PermissionError("The simulator is disabled in live mode")
        with self.hub.db.session() as session:
            if action in {"start", "pause"}:
                self._put(session, "running", action == "start")
            elif action == "reset":
                self._put(session, "overrides", {})
                self._put(session, "pending", [])
                self._put(session, "running", True)
                self._put(session, "machine_state", {})
                for status in session.scalars(select(MachineStatus).where(MachineStatus.is_simulated.is_(True))).all():
                    status.reported_state = "RUN"
                for record in session.scalars(select(DowntimeRecord).where(DowntimeRecord.ended_at.is_(None),
                                                                           DowntimeRecord.is_simulated.is_(True))).all():
                    record.ended_at = utcnow()
                    record.duration_s = (record.ended_at - record.started_at).total_seconds()
        if action in {"start", "reset"}:
            self.tick()

    def trigger(self, scenario):
        if not self.hub.settings.demo:
            raise PermissionError("The simulator is disabled in live mode")
        if scenario not in SCENARIOS:
            raise KeyError(scenario)
        result = getattr(self, f"scenario_{scenario}")()
        with self.hub.db.session() as session:
            history = self._get(session, "history", [])
            history.append({"scenario": scenario, "at": utcnow().isoformat() + "Z", "result": result})
            self._put(session, "history", history[-50:])
        return result

    # ------------------------------------------------------------------ seeding
    def ensure_seeded(self):
        with self.hub.db.session() as session:
            seeded = bool(self._get(session, "seeded"))
        if seeded:
            self._ensure_history_v2()
            return
        now = utcnow()
        service = self.hub.quality_service
        if service is not None:
            from services.quality.models import InspectionLot, Snapshot
            service.sync(Snapshot(products=sorted(set(MACHINE_PRODUCT.values()))))
            lots = []
            for machine_id, product in MACHINE_PRODUCT.items():
                for week in range(1, 5):
                    rejected = 20 if product == "PH-300" else self.random.randint(14, 24)
                    lots.append(InspectionLot.model_validate({
                        "source_id": f"SIM-BASE-{product}-W{week}", "source_timestamp": (now - timedelta(days=7 * week - 0.5)).isoformat() + "+00:00",
                        "product": product, "batch": f"{product}-HIST{week}", "stage": "IPQC", "machine": machine_id,
                        "shift": "A", "inspected": 1000, "rejected": rejected,
                        "defect_codes": ["POROSITY"] if product == "PH-300" else ["DIMENSIONAL"]}))
            service.intake_lots(lots, "Hub simulator (QMS history)")
        with self.hub.db.session() as session:
            for key, machine, code, days, text in [
                ("SIM-BH-CNC12-1", "CNC-12", "COOLANT-PUMP", 24, "Coolant pump motor tripped; pump replaced"),
                ("SIM-BH-CNC12-2", "CNC-12", "COOLANT-PUMP", 10, "Coolant pump overload; impeller cleaned"),
                ("SIM-BH-VMC03-1", "VMC-03", "SPINDLE-OVERLOAD", 18, "Spindle overload alarm; tool holder replaced"),
                ("SIM-BH-DIE01-1", "DIE-01", "HYD-LEAK", 12, "Hydraulic leak at shot cylinder seal"),
            ]:
                if not session.scalar(select(BreakdownHistory.id).where(BreakdownHistory.record_key == key)):
                    session.add(BreakdownHistory(record_key=key, machine_id=machine, failure_code=code, description=text,
                                                 started_at=now - timedelta(days=days),
                                                 ended_at=now - timedelta(days=days) + timedelta(hours=3), is_simulated=True))
                    session.add(DowntimeRecord(record_key=f"{key}-DT", machine_id=machine, started_at=now - timedelta(days=days),
                                               ended_at=now - timedelta(days=days) + timedelta(hours=3), duration_s=10800,
                                               reason="Breakdown", failure_code=code, is_simulated=True))
            for status in session.scalars(select(MachineStatus)).all():
                status.operating_hours = status.operating_hours or self.random.uniform(150, 380)
                if status.machine_id == "PRS-02":
                    status.operating_hours = 285.0   # near its 300 h PM interval
            self._put(session, "seeded", True)
        self._ensure_history_v2()

    def _ensure_history_v2(self):
        """Run the 30-day realistic history once per database (also for databases seeded by older versions)."""
        with self.hub.db.session() as session:
            if self._get(session, "history_v2"):
                return
            self._put(session, "history_v2", True)        # set first, so a failure never inserts the history twice
            if not self._get(session, "seeded_at"):
                self._put(session, "seeded_at", utcnow().isoformat())
        self._seed_history_v2()

    def _seed_history_v2(self):
        """30 days of plant history: changeovers, shift handovers, material waits, short stops, one planned
        maintenance and a few one-off breakdowns per machine; a daily IPQC lot per product and IQC receipts."""
        now = utcnow()
        r = self.random
        with self.hub.db.session() as session:
            known = {m for m, in session.execute(select(Machine.id))}
            for machine_id, (_, stops_per_day, codes, _) in PROFILE.items():
                if machine_id not in known:
                    continue
                pm_day = r.randint(7, 28)
                for day in range(1, 31):
                    midnight = (now - timedelta(days=day)).replace(hour=0, minute=0, second=0, microsecond=0)
                    changeovers = 0 if machine_id == "LT-01" else r.choice((1, 1, 2))
                    events = [("Changeover", r.randint(15, 35), True, None) for _ in range(changeovers)]
                    if r.random() < 0.7:
                        events.append(("Shift handover", r.randint(8, 15), True, None))
                    if r.random() < 0.3:
                        events.append(("Material wait", r.randint(10, 40), False, None))
                    if day == pm_day:
                        events.append(("Planned maintenance", r.randint(120, 240), True, None))
                    events += [("Minor stop", r.randint(1, 4), False, r.choice(codes)) for _ in range(self._poisson(stops_per_day))]
                    for index, (reason, minutes, planned, code) in enumerate(events):
                        start = midnight + timedelta(minutes=r.randint(0, 24 * 60 - minutes - 1))
                        session.add(DowntimeRecord(record_key=f"SIM-H2-DT-{machine_id}-{day}-{index}", machine_id=machine_id,
                                                   started_at=start, ended_at=start + timedelta(minutes=minutes),
                                                   duration_s=minutes * 60, reason=reason, failure_code=code, planned=planned,
                                                   is_simulated=True))
            for key, machine_id, code, days, minutes, text in HISTORY_BREAKDOWNS:
                if machine_id not in known or session.scalar(select(BreakdownHistory.id).where(BreakdownHistory.record_key == key)):
                    continue
                start = (now - timedelta(days=days)).replace(minute=0, second=0, microsecond=0)
                session.add(BreakdownHistory(record_key=key, machine_id=machine_id, failure_code=code, description=text,
                                             started_at=start, ended_at=start + timedelta(minutes=minutes), is_simulated=True))
                session.add(DowntimeRecord(record_key=f"{key}-DT", machine_id=machine_id, started_at=start,
                                           ended_at=start + timedelta(minutes=minutes), duration_s=minutes * 60,
                                           reason="Breakdown", failure_code=code, is_simulated=True))
        if self.hub.quality_service is None:
            return
        lots = []
        for day in range(1, 27):     # after the 4-week QMS baseline lots, so every daily lot has a baseline to compare with
            midnight = (now - timedelta(days=day)).replace(hour=0, minute=0, second=0, microsecond=0)
            for machine_id, product in MACHINE_PRODUCT.items():
                at = midnight + timedelta(hours=r.randint(8, 20), minutes=r.randint(0, 59))
                inspected, shift = r.randint(800, 1200), self._shift(at)
                rejected, defects = self._rejections(product, inspected, at, shift)
                lots.append({"source_id": f"SIM-H2-IPQC-{product}-D{day:02d}", "source_timestamp": at.isoformat() + "+00:00",
                             "product": product, "batch": f"{product}-D{midnight:%m%d}", "stage": "IPQC", "machine": machine_id,
                             "shift": shift, "inspected": inspected, "rejected": rejected, "defect_codes": defects})
            for material, supplier, rate_pct, sample, mix in MATERIALS:
                if day % 2 == 0 or material == "ALU-INGOT-ADC12":      # receipts every one or two days
                    at = midnight + timedelta(hours=r.randint(8, 16), minutes=r.randint(0, 59))
                    lots.append(self._iqc_lot(material, supplier, rate_pct, sample, mix, at, f"{midnight:%y%m%d}"))
        lots.sort(key=lambda lot: lot["source_timestamp"])
        # finished history batches passed final inspection and were cleared in QMS (as were the 4 weekly baseline batches)
        with self.hub.db.session() as session:
            finished = [(lot["batch"], lot["product"], lot["machine"], datetime.fromisoformat(lot["source_timestamp"][:19]))
                        for lot in lots if lot["stage"] == "IPQC"]
            finished += [(f"{product}-HIST{week}", product, machine_id, now - timedelta(days=7 * week - 0.5))
                         for machine_id, product in MACHINE_PRODUCT.items() for week in range(1, 5)]
            for batch_id, product, machine_id, ended in finished:
                if not session.get(Batch, batch_id):
                    session.add(Batch(id=batch_id, product_id=product, machine_id=machine_id, shift=self._shift(ended),
                                      started_at=ended - timedelta(hours=8), ended_at=ended, final_inspection="pass",
                                      clearance_confirmed=True, qms_observed_at=ended, is_simulated=True))
        self._send_lots(lots)

    def _poisson(self, mean):
        count, limit, product = 0, math.exp(-mean), self.random.random()
        while product > limit:
            count += 1
            product *= self.random.random()
        return count

    # ------------------------------------------------------------------ tick
    def tick(self):
        if not self.hub.settings.demo:
            return {"skipped": "live mode"}
        self.ensure_seeded()
        with self.hub.db.session() as session:
            if not self._get(session, "running", True):
                return {"skipped": "paused"}
            now = utcnow()
            overrides = self._get(session, "overrides", {})
            machine_state = dict(self._get(session, "machine_state", {}))
            seeded_at = datetime.fromisoformat(self._get(session, "seeded_at", now.isoformat()))
            wear_days = max(0.0, (now - seeded_at).total_seconds() / 86400)
            # machines fed by people (data source Manual / CSV) and deactivated machines are never simulated
            for machine in session.scalars(select(Machine).where(Machine.is_simulated.is_(True), Machine.active.is_(True),
                                                                 Machine.data_source.not_in(["Manual", "CSV"]))).all():
                sim = dict(machine_state.get(machine.id, {}))
                self._machine_tick(session, machine, overrides.get(machine.id, {}), now, sim, wear_days)
                machine_state[machine.id] = sim
            self._put(session, "machine_state", machine_state)
            self._put(session, "ticks", self._get(session, "ticks", 0) + 1)
            self._put(session, "last_tick_at", now.isoformat() + "Z")
        lots = self._close_batches()
        lots += self._receive_materials()
        self._advance_pending()
        return {"lots": lots}

    def _shift(self, now):
        return "A" if 6 <= now.hour < 14 else "B" if 14 <= now.hour < 22 else "C"

    def _end_idle(self, session, sim, now):
        record = session.scalars(select(DowntimeRecord).where(DowntimeRecord.record_key == sim.get("idle_record"))).first()
        if record and record.ended_at is None:
            record.ended_at = max(record.started_at, min(now, datetime.fromisoformat(sim["idle_until"])))
            record.duration_s = (record.ended_at - record.started_at).total_seconds()
        sim.pop("idle_until", None)
        sim.pop("idle_record", None)

    def _normal_state(self, session, machine, sim, now, interval, target):
        """RUN most of the time, with real idle episodes: shift handover, changeovers, material waits, quality checks."""
        if sim.get("idle_until"):
            if now < datetime.fromisoformat(sim["idle_until"]):
                return "IDLE"
            self._end_idle(session, sim, now)
        reason = None
        if now.hour in (6, 14, 22) and now.minute * 60 + now.second < interval and self.random.random() < 0.6:
            reason = ("Shift handover", 8, 15, True)
        else:
            idle_share = max(0.02, 1 - target / 100)
            per_hour = idle_share / ((1 - idle_share) * 15 / 60)         # idle episodes last ~15 min on average
            if self.random.random() < per_hour * interval / 3600:
                reason = self.random.choices(IDLE_REASONS, weights=[item[4] for item in IDLE_REASONS])[0][:4]
        if not reason:
            return "RUN"
        name, low, high, planned = reason
        key = f"SIM-{machine.id}-IDLE-{now.isoformat()}"
        session.add(DowntimeRecord(record_key=key, machine_id=machine.id, started_at=now, reason=name, planned=planned,
                                   is_simulated=True))
        sim.update(idle_until=(now + timedelta(minutes=self.random.randint(low, high))).isoformat(), idle_record=key)
        return "IDLE"

    def _sensor_value(self, machine, tag, state, sim, now, wear_days):
        spec = NORMAL[tag]
        mean_value, sd = (spec.get(machine.process, spec["default"]) if isinstance(spec, dict) else spec)
        drift = sim.setdefault("drift", {})
        drift[tag] = 0.95 * drift.get(tag, 0.0) + self.random.gauss(0, sd * 0.3)     # slow, correlated wander
        value = mean_value + drift[tag] + self.random.gauss(0, sd * 0.35)
        if tag == "temperature":      # warmer in the afternoon, cooler at night
            value += sd * 0.6 * math.sin(2 * math.pi * (now.hour + now.minute / 60 - 9) / 24)
        if tag == "vibration" and machine.id in WEAR_MM_S_PER_DAY:
            limit = machine.thresholds.get("vibration", {}).get("max", mean_value * 3)
            value += min(0.5 * (limit - mean_value), WEAR_MM_S_PER_DAY[machine.id] * wear_days)
        if state != "RUN":            # no cutting / forming load while idle (hydraulic pressure stays up)
            if tag == "current":
                value = mean_value * 0.22 + self.random.gauss(0, 0.3)
            elif tag == "vibration":
                value = abs(self.random.gauss(0.6, 0.1))
            elif tag == "temperature":
                value -= 1.5 * sd
        return round(value, 2)

    def _machine_tick(self, session, machine, override, now, sim=None, wear_days=0.0):
        sim = {} if sim is None else sim
        status = session.get(MachineStatus, machine.id)
        if override.get("silent"):
            return  # no heartbeat, no readings: AG-06 must report UNKNOWN, never invent values
        target, stops_per_day, codes, bias = PROFILE.get(machine.id, DEFAULT_PROFILE)
        interval = self.hub.settings.simulator_seconds
        if override:      # a scenario is driving this machine: no random idle episodes
            if sim.get("idle_until"):
                self._end_idle(session, sim, now)
            state = override.get("state", "RUN")
        else:
            state = self._normal_state(session, machine, sim, now, interval, target)
        status.reported_state = state
        status.last_heartbeat = now
        status.updated_at = now
        status.source = "Simulator (MES/MQTT)"
        interval_h = interval / 3600
        if state == "RUN":
            status.operating_hours = (status.operating_hours or 0) + interval_h
        utilisation = sim.get("util", float(status.utilization_pct or target))       # rolling ~4 h share of RUN time
        utilisation += ((100.0 if state == "RUN" else 0.0) - utilisation) * min(1.0, interval / (4 * 3600))
        sim["util"] = utilisation
        status.utilization_pct = round(utilisation, 1)
        if machine.standard_cycle_s and state == "RUN":
            factor = override.get("cycle_factor", bias)
            for n in range(2):
                cycle = round(machine.standard_cycle_s * factor * self.random.uniform(0.97, 1.04), 1)
                at = now - timedelta(seconds=n * 7)
                session.add(MachineEvent(event_key=f"SIM-{machine.id}-CYCLE-{at.isoformat()}-{n}", machine_id=machine.id,
                                         event_type="CYCLE", occurred_at=at, cycle_time_s=cycle,
                                         batch_id=status.current_batch_id, source="Simulator (MES)", is_simulated=True))
            status.cycle_time_s = cycle
        for tag in machine.sensors:
            if tag in override.get("sensor_values", {}):
                value = override["sensor_values"][tag]
            else:
                value = self._sensor_value(machine, tag, state, sim, now, wear_days)
            session.add(SensorReading(machine_id=machine.id, tag=tag, value=value, unit=UNITS[tag], observed_at=now,
                                      source="Simulator (MQTT)", is_simulated=True))
        product = MACHINE_PRODUCT.get(machine.id)
        if product and not override.get("hold_batch"):
            slot = now.replace(minute=0, second=0, microsecond=0)
            batch_id = f"{product}-{slot:%m%d%H}"
            if status.current_batch_id != batch_id:
                if not session.get(Batch, batch_id):
                    session.add(Batch(id=batch_id, product_id=product, machine_id=machine.id,
                                      upstream_machine_id=next((m for m in ("DIE-04", "DIE-01", "DIE-02", "DIE-03")
                                                                if {"PH-300": "DIE-04", "BRK-110": "DIE-01", "GBX-220": "DIE-02",
                                                                    "VLV-80": "DIE-03"}.get(product) == m), None),
                                      work_order_id=f"WO-{machine.id}", shift=self._shift(now), started_at=slot,
                                      final_inspection="pending", is_simulated=True))
                status.current_batch_id = batch_id
                status.current_work_order_id = f"WO-{machine.id}"
        # short stops at the machine's real rate (a few per day), with its own typical stop codes
        if state == "RUN" and not override and self.random.random() < stops_per_day * interval / 86400:
            self._stop(session, machine, now, self.random.choice(codes), self.random.randint(40, 240))

    def _stop(self, session, machine, at, code, seconds):
        key = f"SIM-{machine.id}-STOP-{at.isoformat()}"
        if session.scalar(select(MachineEvent.id).where(MachineEvent.event_key == key)):
            return
        session.add(MachineEvent(event_key=key, machine_id=machine.id, event_type="STOP", occurred_at=at,
                                 duration_s=seconds, failure_code=code, source="Simulator (MES)", is_simulated=True,
                                 batch_id=session.get(MachineStatus, machine.id).current_batch_id))
        session.add(DowntimeRecord(record_key=f"{key}-DT", machine_id=machine.id, started_at=at,
                                   ended_at=at + timedelta(seconds=seconds), duration_s=seconds, reason="Unplanned stop",
                                   failure_code=code, is_simulated=True))

    def _close_batches(self):
        """Finished hourly batches get an IPQC lot (QMS) plus a final inspection result."""
        service = self.hub.quality_service
        now = utcnow()
        lots = []
        with self.hub.db.session() as session:
            done = session.scalars(select(Batch).where(
                Batch.is_simulated.is_(True), Batch.ended_at.is_(None), Batch.started_at.is_not(None),
                Batch.started_at <= now - timedelta(hours=1), Batch.id.not_like("CAST-1%"))).all()
            for batch in done:
                batch.ended_at = batch.started_at + timedelta(hours=1)
                inspected = self.random.choice([200, 250, 300])
                rejected, defects = self._rejections(batch.product_id, inspected, batch.ended_at, batch.shift)
                batch.final_inspection, batch.clearance_confirmed, batch.qms_observed_at = "pass", True, now
                lots.append({"source_id": f"SIM-LOT-{batch.id}", "source_timestamp": batch.ended_at.isoformat() + "+00:00",
                             "product": batch.product_id, "batch": batch.id, "stage": "IPQC", "machine": batch.machine_id,
                             "shift": batch.shift, "inspected": inspected, "rejected": rejected,
                             "inspection_started_at": (batch.ended_at - timedelta(minutes=20)).isoformat() + "+00:00",
                             "defect_codes": defects})
        if lots and service is not None:
            self._send_lots(lots)
        return len(lots)

    def _binomial(self, n, p):
        return sum(1 for _ in range(n) if self.random.random() < p)

    def _rejections(self, product, inspected, when, shift):
        """Normal-day rejections: product rate x daily process drift x shift effect, capped well below spike level."""
        base, mix = PRODUCT_QUALITY.get(product, (1.8, {"DIMENSIONAL": 1}))
        daily = random.Random(f"{product}:{when:%Y%m%d}").uniform(0.8, 1.2)       # the same drift for the whole day
        rate = base / 100 * daily * SHIFT_FACTOR.get(shift or "A", 1.0)
        rejected = min(self._binomial(inspected, rate), int(inspected * base / 100 * 1.6))
        return rejected, self._defects(mix, rejected)

    def _defects(self, mix, rejected):
        if not rejected:
            return []
        count = min(len(mix), 1 + (rejected >= 4) + (rejected >= 10))
        return sorted(set(self.random.choices(list(mix), weights=list(mix.values()), k=count)))

    def _iqc_lot(self, material, supplier, rate_pct, sample, mix, at, tag):
        # A supplier's first receipts are compared only with each other, so keep normal lots within 75-145 % of its
        # usual count: two normal lots are then never 2x apart (which AG-07 would rightly call a spike).
        expected = sample * rate_pct / 100
        rejected = min(max(self._binomial(sample, rate_pct / 100), math.ceil(0.75 * expected)), math.floor(1.45 * expected))
        return {"source_id": f"SIM-IQC-{material}-{tag}", "source_timestamp": at.isoformat() + "+00:00",
                "product": material, "batch": f"{material}-GRN{tag}", "stage": "IQC", "supplier": supplier,
                "material_batch": f"{supplier.split()[0].upper()}-{tag}", "shift": self._shift(at),
                "inspected": sample, "rejected": rejected, "defect_codes": self._defects(mix, rejected)}

    def _receive_materials(self):
        """Incoming material arrives every day after 08:00; each receipt gets an IQC lot."""
        now = utcnow()
        if self.hub.quality_service is None or now.hour < 8:
            return 0
        with self.hub.db.session() as session:
            received = dict(self._get(session, "iqc_last", {}))
            lots = []
            for material, supplier, rate_pct, sample, mix in MATERIALS:
                if received.get(material) == now.date().isoformat():
                    continue
                received[material] = now.date().isoformat()
                lots.append(self._iqc_lot(material, supplier, rate_pct, sample, mix, now, f"{now:%y%m%d}"))
            self._put(session, "iqc_last", received)
        if lots:
            self._send_lots(lots)
        return len(lots)

    def _send_lots(self, lots):
        from services.quality.models import InspectionLot
        result = self.hub.quality_service.intake_lots([InspectionLot.model_validate(item) for item in lots],
                                                      "Hub simulator (MES/QMS)")
        self.hub.wake_quality()
        return result

    def _override(self, machine_id, **values):
        with self.hub.db.session() as session:
            overrides = self._get(session, "overrides", {})
            if values:
                overrides[machine_id] = {**overrides.get(machine_id, {}), **values}
            else:
                overrides.pop(machine_id, None)
            self._put(session, "overrides", overrides)

    def _advance_pending(self):
        with self.hub.db.session() as session:
            pending = self._get(session, "pending", [])
            ticket = session.scalar(select(MaintenanceTicket.id).where(MaintenanceTicket.machine_id == "VMC-03",
                                                                       MaintenanceTicket.status != "Closed"))
        remaining = []
        for item in pending:
            if item == "combined_phase2" and ticket:
                self._combined_phase2()
            elif item == "combined_phase2":
                remaining.append(item)
        with self.hub.db.session() as session:
            self._put(session, "pending", remaining)

    # ------------------------------------------------------------------ scenarios
    def scenario_normal_production(self):
        with self.hub.db.session() as session:
            self._put(session, "overrides", {})
        self.tick()
        return "All simulated machines returned to normal behaviour"

    def scenario_machine_breakdown(self, machine_id="VMC-01"):
        now = utcnow()
        with self.hub.db.session() as session:
            machine = session.get(Machine, machine_id)
            status = session.get(MachineStatus, machine_id)
            status.reported_state, status.last_heartbeat = "DOWN", now
            session.add(MachineEvent(event_key=f"SIM-{machine_id}-FAULT-{now.isoformat()}", machine_id=machine_id,
                                     event_type="FAULT", occurred_at=now, failure_code="AXIS-SERVO-ALARM",
                                     details="Servo alarm X-axis; machine stopped", source="Simulator (MES)", is_simulated=True,
                                     batch_id=status.current_batch_id))
            session.add(DowntimeRecord(record_key=f"SIM-{machine_id}-BD-{now.isoformat()}", machine_id=machine_id,
                                       started_at=now, reason="Breakdown", failure_code="AXIS-SERVO-ALARM", is_simulated=True))
            critical = machine.critical or machine.sole_constraint
        self._override(machine_id, state="DOWN")
        self.hub.refresh_and_wake("AG-06")
        return f"{machine_id} DOWN with AXIS-SERVO-ALARM" + (" (P1: AG-06 woken immediately)" if critical else "")

    def scenario_repeated_stoppages(self, machine_id="VMC-02"):
        now = utcnow()
        with self.hub.db.session() as session:
            machine = session.get(Machine, machine_id)
            for minutes, code in ((88, "TOOL-CHANGE-FAIL"), (61, "SPINDLE-OVERLOAD"), (34, "TOOL-CHANGE-FAIL"), (6, "SPINDLE-OVERLOAD")):
                self._stop(session, machine, now - timedelta(minutes=minutes), code, 240)
        self.hub.refresh_and_wake("AG-06")
        return f"4 stoppages recorded on {machine_id} within 90 minutes"

    def scenario_abnormal_cycle_time(self, machine_id="CNC-12"):
        now = utcnow()
        with self.hub.db.session() as session:
            machine = session.get(Machine, machine_id)
            for n in range(6):
                at = now - timedelta(minutes=n * 4)
                session.add(MachineEvent(event_key=f"SIM-{machine_id}-SLOWCYCLE-{at.isoformat()}", machine_id=machine_id,
                                         event_type="CYCLE", occurred_at=at,
                                         cycle_time_s=round(machine.standard_cycle_s * self.random.uniform(1.4, 1.5), 1),
                                         source="Simulator (MES)", is_simulated=True))
        self._override(machine_id, cycle_factor=1.45)
        self.hub.refresh_and_wake("AG-06")
        return f"{machine_id} cycle time running ~45% above standard"

    def scenario_sensor_threshold_violation(self, machine_id="VMC-02"):
        now = utcnow()
        with self.hub.db.session() as session:
            session.add(SensorReading(machine_id=machine_id, tag="vibration", value=9.4, unit="mm/s", observed_at=now,
                                      source="Simulator (MQTT)", is_simulated=True))
        self._override(machine_id, sensor_values={"vibration": 9.4})
        self.hub.refresh_and_wake("AG-06")
        return f"{machine_id} vibration 9.4 mm/s (limit 7.1)"

    def scenario_missing_sensor_data(self, machine_id="VMC-04"):
        with self.hub.db.session() as session:
            status = session.get(MachineStatus, machine_id)
            status.last_heartbeat = utcnow() - timedelta(seconds=self.hub.settings.heartbeat_timeout_seconds + 60)
        self._override(machine_id, silent=True)
        self.hub.refresh_and_wake("AG-06")
        return f"{machine_id} stopped sending heartbeat and readings"

    def scenario_high_product_rejection(self):
        now = utcnow()
        batch_id = f"BRK-110-X{now:%H%M%S}"
        with self.hub.db.session() as session:
            session.add(Batch(id=batch_id, product_id="BRK-110", machine_id="VMC-01", upstream_machine_id="DIE-01",
                              work_order_id="WO-VMC-01", shift=self._shift(now), started_at=now - timedelta(hours=1),
                              ended_at=now, final_inspection="pending", is_simulated=True))
        self._send_lots([{"source_id": f"SIM-LOT-{batch_id}", "source_timestamp": now.isoformat() + "+00:00",
                          "product": "BRK-110", "batch": batch_id, "stage": "IPQC", "machine": "VMC-01",
                          "shift": self._shift(now), "inspected": 300, "rejected": 27,
                          "defect_codes": ["BURR", "DIMENSIONAL"], "severity": "major"}])
        return f"{batch_id}: 27 of 300 rejected (9%)"

    def scenario_customer_complaint(self):
        from services.quality.models import ComplaintMessage
        now = utcnow()
        message = ComplaintMessage(
            source_id=f"SIM-MAIL-{now:%Y%m%d%H%M%S}", source_timestamp=now.isoformat() + "+00:00", channel="email",
            subject="Leaking PH-300 housings - porosity at port face",
            description="Customer: Apex Pumps\nProduct: PH-300\nBatch: CAST-105\n"
                        "Defect: Porosity at the machined port face causing leak test failures at our line\n"
                        "Contact email: quality@apexpumps.example")
        self.hub.quality_service.intake_message(message)
        self.hub.wake_quality()
        return "Complaint email queued for AG-07 classification"

    def scenario_combined_incident(self):
        now = utcnow()
        with self.hub.db.session() as session:
            machine = session.get(Machine, "VMC-03")
            batch = session.get(Batch, "CAST-105")
            batch.started_at, batch.ended_at, batch.shift = now - timedelta(hours=3), None, "B"
            batch.final_inspection, batch.clearance_confirmed = "pending", False
            status = session.get(MachineStatus, "VMC-03")
            status.current_batch_id, status.current_work_order_id = "CAST-105", "WO-5105"
            for minutes, code in ((112, "SPINDLE-OVERLOAD"), (86, "TOOL-BREAK"), (58, "SPINDLE-OVERLOAD"),
                                  (31, "AXIS-FOLLOWING-ERROR"), (9, "SPINDLE-OVERLOAD")):
                at = now - timedelta(minutes=minutes)
                key = f"SIM-VMC-03-STOP-{at.isoformat()}"
                session.add(MachineEvent(event_key=key, machine_id="VMC-03", event_type="STOP", occurred_at=at,
                                         duration_s=300, failure_code=code, batch_id="CAST-105", work_order_id="WO-5105",
                                         source="Simulator (MES)", is_simulated=True))
                session.add(DowntimeRecord(record_key=f"{key}-DT", machine_id="VMC-03", started_at=at,
                                           ended_at=at + timedelta(minutes=5), duration_s=300, reason="Unplanned stop",
                                           failure_code=code, is_simulated=True))
            for n in range(8):
                at = now - timedelta(minutes=5 + n * 9)
                session.add(MachineEvent(event_key=f"SIM-VMC-03-SLOW-{at.isoformat()}", machine_id="VMC-03",
                                         event_type="CYCLE", occurred_at=at, cycle_time_s=round(self.random.uniform(92, 98), 1),
                                         batch_id="CAST-105", source="Simulator (MES)", is_simulated=True))
            for n in range(5):   # upstream casting cell readings while CAST-105 was cast
                at = now - timedelta(minutes=170 - n * 10)
                session.add(SensorReading(machine_id="DIE-04", tag="temperature", value=[268, 272, 275, 270, 266][n],
                                          unit="°C", observed_at=at, source="Simulator (MQTT)", is_simulated=True))
            del machine
        self._override("VMC-03", cycle_factor=95 / 60, hold_batch=True)
        self.hub.refresh_and_wake("AG-06")
        with self.hub.db.session() as session:
            pending = self._get(session, "pending", [])
            self._put(session, "pending", pending + ["combined_phase2"])
        return ("Phase 1: VMC-03 5 stoppages in 2 h, cycle 95 s vs 60 s standard. Phase 2 (CAST-105 inspection) "
                "follows once AG-06 has drafted its ticket.")

    def _combined_phase2(self):
        now = utcnow()
        service = self.hub.quality_service
        with self.hub.db.session() as session:
            batch = session.get(Batch, "CAST-105")
            batch.ended_at = now
            has_qms = False
            if service is not None:
                with service.store.connect() as db:
                    has_qms = service.store.get(db, "batch", "CAST-105") is not None
            if not has_qms and not session.scalars(select(QualityHold).where(QualityHold.batch_id == "CAST-105")).first():
                session.add(QualityHold(batch_id="CAST-105", active=True, reason="Casting integrity review",
                                        source="QMS (simulated)", observed_at=now, is_simulated=True))
        self._send_lots([{"source_id": "SIM-CAST-105-IPQC", "source_timestamp": now.isoformat() + "+00:00",
                          "product": "PH-300", "batch": "CAST-105", "stage": "IPQC", "machine": "VMC-03", "shift": "B",
                          "inspected": 300, "rejected": 36, "defect_codes": ["POROSITY", "BLOWHOLE"], "severity": "critical",
                          "defect_category": "Casting integrity",
                          "inspection_started_at": (now - timedelta(minutes=25)).isoformat() + "+00:00"}])

    def scenario_machine_recovery(self):
        now = utcnow()
        closed = []
        with self.hub.db.session() as session:
            overrides = self._get(session, "overrides", {})
            machines = set(overrides) | {t.machine_id for t in session.scalars(select(MaintenanceTicket).where(
                MaintenanceTicket.status.not_in(["Closed", "Rejected"]), MaintenanceTicket.is_simulated.is_(True))).all()}
            for machine_id in machines:
                status = session.get(MachineStatus, machine_id)
                if status:
                    status.reported_state, status.last_heartbeat = "RUN", now
                for record in session.scalars(select(DowntimeRecord).where(DowntimeRecord.machine_id == machine_id,
                                                                           DowntimeRecord.ended_at.is_(None))).all():
                    record.ended_at, record.duration_s = now, (now - record.started_at).total_seconds()
                for ticket in session.scalars(select(MaintenanceTicket).where(
                        MaintenanceTicket.machine_id == machine_id,
                        MaintenanceTicket.status.not_in(["Closed", "Rejected"]))).all():
                    ticket.cmms_ref = ticket.cmms_ref or f"CMMS-{ticket.id:05d}"
                    ticket.cmms_status = "Closed"
                    ticket.repair_progress = ticket.repair_progress + [
                        {"at": now.isoformat() + "Z", "by": "CMMS (simulated)", "note": "Repair completed and verified in CMMS"}]
                    closed.append(ticket.ticket_no)
            self._put(session, "overrides", {})
        self.hub.refresh_and_wake("AG-06")
        return f"Faults cleared on {len(machines)} machine(s); CMMS closed {', '.join(closed) or 'no tickets'}"

    def scenario_quality_verification(self):
        now = utcnow()
        with self.hub.db.session() as session:
            if not session.get(Batch, "CAST-106"):
                session.add(Batch(id="CAST-106", product_id="PH-300", machine_id="VMC-03", upstream_machine_id="DIE-04",
                                  work_order_id="WO-5106", shift=self._shift(now), started_at=now - timedelta(hours=1),
                                  ended_at=now, final_inspection="pending", is_simulated=True))
        self._send_lots([{"source_id": f"SIM-CAST-106-IPQC-{now:%H%M%S}", "source_timestamp": now.isoformat() + "+00:00",
                          "product": "PH-300", "batch": "CAST-106", "stage": "IPQC", "machine": "VMC-03",
                          "shift": self._shift(now), "inspected": 300, "rejected": 5, "defect_codes": ["POROSITY"]}])
        return "CAST-106 verification lot: 5 of 300 rejected (1.7%)"
