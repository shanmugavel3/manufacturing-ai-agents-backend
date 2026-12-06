"""Agent definitions (always) and the simulated demo plant (demo mode only, flagged is_simulated)."""
from datetime import timedelta

from services.db import utcnow
from services.llm import MAINTENANCE_SYSTEM_PROMPT, QUALITY_SYSTEM_PROMPT
from services.models import Agent, AgentConfiguration, Batch, Machine, MachineStatus, Product, WorkOrder

AGENTS = {
    "AG-06": dict(
        name="Maintenance and Machine Intelligence Agent", department="Maintenance",
        system_prompt=MAINTENANCE_SYSTEM_PROMPT,
        tools=["read_machine_status", "read_sensor_readings", "read_machine_events", "read_downtime",
               "read_breakdown_history", "read_cmms_tickets", "draft_maintenance_ticket", "recommend_pm",
               "compute_risk_score", "publish_event", "notify"],
        permissions=["OT read-only", "CMMS draft-only", "notify Maintenance/Production/Master",
                     "underperforming-machine data and production impact for external Master / Production"],
    ),
    "AG-07": dict(
        name="Quality Intelligence Agent", department="Quality",
        system_prompt=QUALITY_SYSTEM_PROMPT,
        tools=["read_inspections", "read_baselines", "read_capa_history", "read_complaints", "read_qms_holds",
               "request_machine_history", "draft_capa", "check_clearance", "publish_event", "notify"],
        permissions=["QMS read-only", "CAPA draft-only", "no AP-QHOLD release", "notify Quality/Production/Master",
                     "clearance to Logistics, supplier statistics to Procurement, filtered complaint status to Sales"],
    ),
}

DEFAULT_CONFIG = {
    ("AG-06", "stop_threshold"): 3,
    ("AG-06", "stop_window_minutes"): 120,
    ("AG-06", "cycle_variation_pct"): 25,
    ("AG-06", "heartbeat_timeout_seconds"): 180,
    ("AG-06", "recurring_failure_window_days"): 30,
    ("AG-06", "manual_entry_valid_hours"): 8,        # a hand-entered machine state is trusted for one shift
    ("AG-06", "cmms_sync_enabled"): False,           # True when a live CMMS sends repair progress (no duplicate manual entry)
    ("AG-06", "risk_levels"): {"medium": 30, "high": 55, "critical": 75},
    ("AG-07", "spike_multiplier"): 2,
    ("AG-07", "baseline_days"): 28,
    ("AG-07", "default_production_window_hours"): 4,
    ("AG-06", "utilisation_floor_pct"): 60,          # underperforming machines (external Master query)
    ("AG-06", "cycle_deviation_pct"): 15,
    ("AG-06", "downtime_hours_7d"): 2,
    ("AG-07", "supplier_iqc_threshold_pct"): 5,      # supplier quality review flags (to Procurement)
    ("AG-07", "supplier_min_inspected"): 100,
    ("SIMULATOR", "running"): True,
    ("SIMULATOR", "queue"): [],
}

# id, name, type, process, line, critical, sole_constraint, cycle_s, sensors, thresholds, pm_hours
MACHINES = [
    ("DIE-01", "HPDC Cell 1 (800 T)", "Casting", "casting", "Casting", False, False, 75,
     ["temperature", "pressure"], {"temperature": {"min": 180, "max": 260}, "pressure": {"min": 600, "max": 1100}}, 500),
    ("DIE-02", "HPDC Cell 2 (800 T)", "Casting", "casting", "Casting", False, False, 75, [], {}, 500),
    ("DIE-03", "HPDC Cell 3 (1200 T)", "Casting", "casting", "Casting", False, False, 90,
     ["temperature", "pressure"], {"temperature": {"min": 180, "max": 260}, "pressure": {"min": 600, "max": 1100}}, 500),
    ("DIE-04", "HPDC Cell 4 (1200 T)", "Casting", "casting", "Casting", True, True, 90,
     ["temperature", "pressure"], {"temperature": {"min": 180, "max": 260}, "pressure": {"min": 600, "max": 1100}}, 500),
    ("VMC-01", "Vertical Machining Centre 1", "VMC", "machining", "Machining", False, False, 55,
     ["vibration", "current"], {"vibration": {"max": 7.1}, "current": {"max": 30}}, 400),
    ("VMC-02", "Vertical Machining Centre 2", "VMC", "machining", "Machining", False, False, 58,
     ["vibration", "current", "temperature"], {"vibration": {"max": 7.1}, "current": {"max": 30}, "temperature": {"max": 65}}, 400),
    ("VMC-03", "Vertical Machining Centre 3", "VMC", "machining", "Machining", True, True, 60,
     ["vibration", "current", "temperature"], {"vibration": {"max": 7.1}, "current": {"max": 32}, "temperature": {"max": 65}}, 400),
    ("VMC-04", "Vertical Machining Centre 4", "VMC", "machining", "Machining", False, False, 62,
     ["current"], {"current": {"max": 30}}, 400),
    ("CNC-12", "CNC Turning Centre 12", "CNC", "machining", "Shafts", False, False, 48,
     ["vibration", "current"], {"vibration": {"max": 6.0}, "current": {"max": 28}}, 450),
    ("PRS-02", "Servo Press 2 (250 T)", "Press", "forming", "Forming", True, False, 12,
     ["pressure", "vibration"], {"pressure": {"max": 210}, "vibration": {"max": 9.0}}, 300),
    ("LT-01", "Leak Test Station 1", "Other", "testing", "Assembly", False, False, 40,
     ["pressure"], {"pressure": {"min": 4.5, "max": 6.5}}, 800),
    ("SMT-07", "SMT Placement Line 7", "Other", "assembly", "Electronics", False, False, 30,
     ["temperature"], {"temperature": {"max": 255}}, 600),
]

PRODUCTS = [
    ("PH-300", "PH-300 Pump Housing", ["DIE-04", "VMC-03", "LT-01"]),
    ("BRK-110", "BRK-110 Caliper Bracket", ["DIE-01", "VMC-01"]),
    ("GBX-220", "GBX-220 Gearbox Cover", ["DIE-02", "VMC-02"]),
    ("VLV-80", "VLV-80 Valve Body", ["DIE-03", "VMC-04", "LT-01"]),
    ("SHF-500", "SHF-500 Drive Shaft", ["CNC-12"]),
    ("BKT-40", "BKT-40 Pressed Bracket", ["PRS-02"]),
]

# Product produced on each downstream (inspected) machine in the simulation
MACHINE_PRODUCT = {"VMC-03": "PH-300", "VMC-01": "BRK-110", "VMC-02": "GBX-220", "VMC-04": "VLV-80",
                   "CNC-12": "SHF-500", "PRS-02": "BKT-40"}


def seed_agents(session):
    # Agents removed from scope keep their row (and all history) but are marked retired and never run.
    for agent in session.query(Agent).filter(Agent.id.notin_(list(AGENTS))).all():
        agent.status, agent.paused, agent.current_task, agent.lease_owner, agent.lease_until = "Retired", True, None, None, None
    for agent_id, spec in AGENTS.items():
        agent = session.get(Agent, agent_id)
        if agent is None:
            session.add(Agent(id=agent_id, counters={}, **spec))
        else:
            for key, value in spec.items():
                setattr(agent, key, value)
    for (agent_id, key), value in DEFAULT_CONFIG.items():
        if not session.query(AgentConfiguration).filter_by(agent_id=agent_id, key=key).first():
            session.add(AgentConfiguration(agent_id=agent_id, key=key, value=value))


def seed_demo_plant(session):
    now = utcnow()
    for (mid, name, mtype, process, line, critical, sole, cycle, sensors, thresholds, pm) in MACHINES:
        if session.get(Machine, mid):
            continue
        session.add(Machine(
            id=mid, name=name, machine_type=mtype, process=process, line=line, critical=critical,
            sole_constraint=sole, standard_cycle_s=cycle, sensors=sensors, thresholds=thresholds,
            pm_interval_hours=pm, hours_at_last_pm=0, is_simulated=True, data_source="MES", plant="Plant 1",
            location=f"{line} area", criticality="High" if critical or sole else "Medium", planned_hours_per_day=22,
            next_inspection_due=now - timedelta(days=2) if mid == "PRS-02" else now + timedelta(days=12),
        ))
        session.add(MachineStatus(machine_id=mid, state="UNKNOWN", source="Simulator", is_simulated=True))
    session.flush()
    for pid, name, route in PRODUCTS:
        if not session.get(Product, pid):
            session.add(Product(id=pid, name=name, route=route, is_simulated=True))
    session.flush()
    if not session.get(WorkOrder, "WO-5105"):
        session.add(WorkOrder(id="WO-5105", product_id="PH-300", machine_id="VMC-03", quantity=1200,
                              due_date=now + timedelta(days=3), customer_order="SO-9105", is_simulated=True))
        session.add(WorkOrder(id="WO-5106", product_id="PH-300", machine_id="VMC-03", quantity=800,
                              due_date=now + timedelta(days=5), customer_order="SO-9106", is_simulated=True))
        session.flush()
    for machine_id, product_id in MACHINE_PRODUCT.items():
        wo = f"WO-{machine_id}"
        if not session.get(WorkOrder, wo):
            session.add(WorkOrder(id=wo, product_id=product_id, machine_id=machine_id, quantity=1000,
                                  due_date=now + timedelta(days=4), customer_order=f"SO-{machine_id}", is_simulated=True))
    session.flush()
    if not session.get(Batch, "CAST-105"):
        session.add(Batch(id="CAST-105", product_id="PH-300", machine_id="VMC-03", upstream_machine_id="DIE-04",
                          work_order_id="WO-5105", shift="B", is_simulated=True))
