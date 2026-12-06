from datetime import datetime, timedelta
import json
from threading import Lock
from uuid import uuid4

import httpx

from services.quality.models import InspectionLot, Snapshot
from services.quality.store import timestamp


def audit(service, db, action, reference, **details):
    now = service.clock()
    service.store.put(db, "audit", uuid4().hex, now, {
        "time": timestamp(now), "action": action, "reference": reference, **details,
    })


class Automation:
    def __init__(self, service, interval, simulator_seconds=0):
        self.service = service
        self.store = service.store
        self.interval = interval
        self.simulator_seconds = simulator_seconds
        self.lock = Lock()

    def state(self, db):
        return self.store.get(db, "automation", "monitor") or {
            "paused": False, "last_monitoring_at": None, "next_monitoring_at": None,
            "source_status": "Pending", "last_error": None,
        }

    def control(self, action):
        with self.store.connect(write=True) as db:
            state = self.state(db)
            if action in {"start", "resume", "pause"}:
                state["paused"] = action == "pause"
                state["next_monitoring_at"] = None
            if action in {"start", "resume"}:
                state["last_error"] = None
            self.save(db, state)
            audit(self.service, db, "agent_control", action)

    def save(self, db, state):
        self.store.put(db, "automation", "monitor", self.service.clock(), state, derived=True)

    def should_run(self):
        with self.store.connect() as db:
            return not self.state(db)["paused"]

    def view(self):
        with self.store.connect() as db:
            state = self.state(db)
            counts = dict(db.execute("SELECT kind, count(*) FROM records GROUP BY kind").fetchall())
            sent = db.execute("""
                SELECT count(*) FROM outbox o LEFT JOIN records r
                ON r.kind='delivery' AND r.key=o.id
                WHERE o.delivered_at IS NOT NULL OR json_extract(r.payload,'$.status')='Sent'
            """).fetchone()[0]
            batches = self.store.records(db, "batch")
            blocked = sum(state["source_status"] == "Unavailable" or not self.service.dispatch(item["batch"], item)["clear"]
                          for item in batches)
            history = [json.loads(item[0]) for item in db.execute(
                "SELECT payload FROM records WHERE kind='execution' ORDER BY ts DESC, rowid DESC LIMIT 15"
            )]
            events = [json.loads(item[0]) for item in db.execute(
                "SELECT payload FROM records WHERE kind='audit' ORDER BY ts DESC, rowid DESC LIMIT 25"
            )]
            return {
                **state, "status": "Paused" if state["paused"] else "Error" if state["last_error"] else "Running",
                "interval_seconds": self.interval, "simulated": self.service.demo,
                "analysis_engine": self.service.analyst.name,
                "records_processed": counts.get("lot", 0), "spikes_detected": counts.get("spike", 0),
                "investigations_completed": counts.get("investigation", 0), "capa_drafts": counts.get("draft", 0),
                "notifications_sent": sent, "complaints_processed": counts.get("ticket", 0), "batches_blocked": blocked,
                "history": history, "audit": events,
                "revision": max((item["id"] for item in history[:1]), default=None),
            }

    def run(self, work, trigger="scheduled"):
        with self.lock:
            started = self.service.clock()
            key = uuid4().hex
            summary, error = {}, None
            try:
                summary = work()
            except Exception as exc:
                error = type(exc).__name__
            with self.store.connect(write=True) as db:
                state = self.state(db)
                now = self.service.clock()
                source = summary.get("source_status", "Error")
                error = error or summary.get("error")
                entry = {"id": key, "started_at": timestamp(started), "finished_at": timestamp(now),
                         "trigger": trigger, "status": "Error" if error else "Completed", **summary}
                self.store.put(db, "execution", key, now, entry)
                state.update(last_monitoring_at=timestamp(now), last_error=error, source_status=source,
                             next_monitoring_at=None if state["paused"] else timestamp(now + timedelta(seconds=self.interval)))
                self.save(db, state)

    def simulate(self):
        if not self.simulator_seconds or not self.service.demo:
            return None
        now = self.service.clock()
        with self.store.connect() as db:
            scenario_exists = self.store.get(db, "lot", "DEMO-METAL-CAST-105")
        if not scenario_exists:
            with self.store.connect(write=True) as db:
                anchor = self.store.get(db, "settings", "metal_demo_anchor")
                if not anchor:
                    anchor = {"at": timestamp(now)}
                    self.store.put(db, "settings", "metal_demo_anchor", now, anchor)
            now = datetime.fromisoformat(anchor["at"])
            product = "Metal Casting"
            check = {
                "product": product, "batch": "CAST-105", "stage": "IPQC", "machine": "DIE-04",
                "shift": "B", "material_batch": "AL-242", "inspected": 300, "defect_codes": ["POROSITY", "BLOWHOLE"],
            }
            self.service.sync(Snapshot.model_validate({
                "production": [{
                    "source_id": "DEMO-METAL-MES-105", "source_timestamp": now - timedelta(minutes=8),
                    "product": product, "batch": "CAST-105", "machine": "DIE-04", "shift": "B",
                    "material_batch": "AL-242", "description": "Simulated die setup recorded before inspection.",
                }],
                "machine_readings": [{
                    "source_id": "DEMO-METAL-PLC-105", "source_timestamp": now - timedelta(minutes=3),
                    "batch": "CAST-105", "machine": "DIE-04", "parameter": "Die temperature",
                    "unit": "°C", "value": 230, "condition": "out_of_range",
                }],
            }))
            return self.service.intake_lots([
                InspectionLot.model_validate({**check, "source_id": "DEMO-METAL-CAST-BASE",
                                             "source_timestamp": now - timedelta(days=7), "rejected": 6}),
                InspectionLot.model_validate({**check, "source_id": "DEMO-METAL-CAST-105",
                                             "source_timestamp": now, "rejected": 36, "severity": "critical"}),
            ], "Simulated inspection feed")
        slot = int(now.timestamp()) // self.simulator_seconds
        lot = InspectionLot.model_validate({
            "source_id": f"DEMO-AUTO-{slot}", "source_timestamp": datetime.fromtimestamp(
                slot * self.simulator_seconds, tz=now.tzinfo),
            "product": "Aluminium pump housing", "batch": "CAST-105", "stage": "IPQC",
            "machine": "DIE-04", "shift": "B", "material_batch": "AL-242",
            "inspected": 300, "rejected": 36 if slot % 4 == 0 else 6,
            "defect_codes": ["POROSITY", "BLOWHOLE"] if slot % 4 == 0 else ["POROSITY"],
            "severity": "critical" if slot % 4 == 0 else "minor",
        })
        return self.service.intake_lots([lot], "Simulated inspection feed")


def run_jobs(service, limit=10):
    now = service.clock()
    with service.store.connect() as db:
        pending = db.execute("""
            SELECT r.kind, r.key, r.payload FROM records r LEFT JOIN records s
                 ON s.kind='job_retry' AND s.key=r.kind || ':' || r.key
            WHERE r.kind IN ('spike', 'complaint_message')
              AND COALESCE(json_extract(s.payload,'$.next_attempt'), '') <= ?
              AND NOT EXISTS (
                  SELECT 1 FROM records finished WHERE finished.key=r.key AND
                    finished.kind=CASE r.kind WHEN 'spike' THEN 'investigation' ELSE 'complaint_classification' END
              )
            ORDER BY CASE r.kind WHEN 'complaint_message' THEN 0 ELSE 1 END, r.ts, r.key LIMIT ?
        """, (timestamp(now), limit)).fetchall()
    failures = 0
    for item in pending:
        key = item["kind"] + ":" + item["key"]
        payload = json.loads(item["payload"])
        try:
            if item["kind"] == "spike":
                service.complete_investigation(item["key"], payload)
            else:
                service.classify_message(item["key"], payload)
        except (httpx.HTTPError, ValueError) as exc:
            failures += 1
            with service.store.connect(write=True) as db:
                attempt = (service.store.get(db, "job_retry", key) or {}).get("attempt", 0) + 1
                retry = service.clock() + timedelta(seconds=min(900, 30 * 2 ** min(attempt - 1, 5)))
                service.store.put(db, "job_retry", key, now, {
                    "attempt": attempt, "next_attempt": timestamp(retry), "error": type(exc).__name__,
                }, derived=True)
                audit(service, db, "analysis_retry_queued", item["key"], attempt=attempt)
    return failures
