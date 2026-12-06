"""Live feed for the Live Machine Monitoring page: a new sample every few seconds (HUB_LIVE_SECONDS, default 3).

* Demo machines (simulated, demo mode, simulator running): the simulator stores a full reading once per cycle
  (60 s). Between cycles this feed moves the values slightly around the latest stored reading, so the cards tick
  like a machine HMI. These samples are labelled simulated, kept in memory only (last 100 per machine), never stored
  in the database and never used by AG-06 for alerts: AG-06 works on the stored readings only.
* Machines in UNKNOWN state get no live feed (no current data means nothing to show).
* Every other machine (MES / IoT / manual entry): only the latest stored values are returned. Nothing is invented,
  so "live" is false and there is no live trend.
"""
from collections import deque
from datetime import datetime, timezone
import os
import random
import threading
import time

from fastapi import Depends, Request
from sqlalchemy import and_, func, select

from routes.hub import hub_of, need, router
from services.db import iso, utcnow
from agents.maintenance_agent import source_label
from services.models import AgentConfiguration, Machine, MachineStatus, SensorReading

KEEP = 100            # samples kept per machine
SEND = 40             # samples sent per machine (about 2 minutes at 3 s)
BACKFILL = 30         # samples built when a page opens, so the trend line is not empty
# relative step size of each value while running (temperature drifts slowly, vibration jumps more)
SIGMA = {"cycle_time_s": .010, "temperature": .004, "vibration": .030, "current": .018, "pressure": .008}
PEOPLE_FED = ("Manual", "CSV")


def live_seconds():
    try:
        return max(1, min(30, int(os.getenv("HUB_LIVE_SECONDS", "3"))))
    except ValueError:
        return 3


class LiveFeed:
    def __init__(self, seed=None):
        self.random = random.Random(seed)
        self.lock = threading.Lock()
        self.machines = {}

    def advance(self, machine_id, base, state, now, step):
        """Add the samples due since the last call (at most BACKFILL) and return the machine's samples."""
        entry = self.machines.setdefault(machine_id, {"last": now - (BACKFILL + 1) * step, "drift": {}, "points": deque(maxlen=KEEP)})
        due = int((now - entry["last"]) // step)
        if due <= 0:
            return entry["points"]
        due = min(due, BACKFILL)
        first = now - (due - 1) * step
        scale = 1.0 if state == "RUN" else .25 if state == "IDLE" else 0.0     # a stopped machine does not wobble
        for i in range(due):
            at = first + i * step
            sample = {"t": datetime.fromtimestamp(at, timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds") + "Z",
                      "state": state}
            for key, value in base.items():
                if value is None:
                    sample[key] = None
                    continue
                drift = .75 * entry["drift"].get(key, 0.0) + self.random.gauss(0, SIGMA.get(key, .01) * scale)
                entry["drift"][key] = drift
                sample[key] = round(value * (1 + drift), 2)
            entry["points"].append(sample)
        entry["last"] = first + (due - 1) * step
        return entry["points"]


def feed_of(hub):
    feed = getattr(hub, "_live_feed", None)
    if feed is None:
        feed = hub._live_feed = LiveFeed()
    return feed


@router.get("/maintenance/live")
def live_machines(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    step = live_seconds()
    now = time.time()
    feed = feed_of(hub)
    with hub.db.session(readonly=True) as session:
        running = session.scalar(select(AgentConfiguration.value).where(AgentConfiguration.agent_id == "SIMULATOR",
                                                                        AgentConfiguration.key == "running"))
        simulator_on = hub.settings.demo and running is not False
        machines = session.scalars(select(Machine).where(Machine.active.is_(True)).order_by(Machine.id)).all()
        statuses = {s.machine_id: s for s in session.scalars(select(MachineStatus)).all()}
        newest = select(SensorReading.machine_id, SensorReading.tag, func.max(SensorReading.observed_at).label("at")) \
            .group_by(SensorReading.machine_id, SensorReading.tag).subquery()
        latest = {(r.machine_id, r.tag): r for r in session.scalars(select(SensorReading).join(newest, and_(
            SensorReading.machine_id == newest.c.machine_id, SensorReading.tag == newest.c.tag,
            SensorReading.observed_at == newest.c.at))).all()}
        result = []
        for machine in machines:
            status = statuses.get(machine.id)
            state = status.state if status else "UNKNOWN"
            known = state != "UNKNOWN"
            base = {"cycle_time_s": status.cycle_time_s if status and state == "RUN" else None}
            units, stored_at = {}, [status.updated_at] if status and status.updated_at else []
            for tag in machine.sensors:
                reading = latest.get((machine.id, tag))
                base[tag] = reading.value if reading and known else None
                if reading:
                    units[tag] = reading.unit
                    stored_at.append(reading.observed_at)
            is_live = known and simulator_on and machine.is_simulated and machine.data_source not in PEOPLE_FED
            if is_live:
                with feed.lock:
                    points = list(feed.advance(machine.id, base, state, now, step))[-SEND:]
            else:
                points = []
            result.append({
                "id": machine.id, "state": state, "live": is_live,
                "label": "Simulated live feed" if is_live else
                         source_label(status.source, status.is_simulated) if status else "No data yet",
                "latest": points[-1] if points else {"t": iso(max(stored_at)) if stored_at else None, "state": state, **base},
                "points": points, "limits": machine.thresholds or {}, "units": units})
    return {"interval_seconds": step, "server_time": iso(utcnow()), "simulator_running": simulator_on, "machines": result}
