"""Live feed for Live Machine Monitoring: simulated machines tick every few seconds around their stored reading;
machines fed by people never get invented values; nothing is written to the database."""
import os
from unittest import mock

from routes import live as live_api
from services.models import MachineStatus, SensorReading
from services.workers import execute

from test_hub import API, auth
from test_manual_entry import ManualCase


class LiveFeedTests(ManualCase):
    def live(self):
        response = self.client.get(f"{API}/maintenance/live", headers=auth("operator"))
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def test_simulated_machines_tick_close_to_the_stored_reading(self):
        self.hub.simulator.tick()
        execute(self.hub, "AG-06", "test")                                              # AG-06 sets RUN / IDLE / DOWN
        data = self.live()
        self.assertEqual(data["interval_seconds"], 3)
        running = [m for m in data["machines"] if m["live"] and m["state"] == "RUN"]
        self.assertTrue(running)
        machine = running[0]
        self.assertGreaterEqual(len(machine["points"]), 20)                            # trend backfilled on first open
        self.assertEqual(machine["label"], "Simulated live feed")
        with self.hub.db.session() as session:
            status = session.get(MachineStatus, machine["id"])
            for point in machine["points"]:
                if status.cycle_time_s:
                    self.assertLess(abs(point["cycle_time_s"] / status.cycle_time_s - 1), .15)
            tag = next(iter(machine["units"]), None)
            if tag:
                stored = session.query(SensorReading).filter_by(machine_id=machine["id"], tag=tag) \
                    .order_by(SensorReading.observed_at.desc()).first().value
                self.assertLess(abs(machine["latest"][tag] / stored - 1), .3)

    def test_no_invented_values_for_manual_machines_and_nothing_stored(self):
        self.add_machine()
        before = self.count(SensorReading)
        data = self.live()
        manual = next(m for m in data["machines"] if m["id"] == "GRD-05")
        self.assertFalse(manual["live"])
        self.assertEqual(manual["points"], [])
        self.assertEqual(manual["state"], "UNKNOWN")
        self.assertEqual(self.count(SensorReading), before)

    def test_paused_simulator_or_live_mode_stops_the_feed_and_interval_is_configurable(self):
        self.hub.simulator.control("pause")
        self.assertFalse(any(m["live"] for m in self.live()["machines"]))
        self.hub.simulator.control("start")
        with mock.patch.dict(os.environ, {"HUB_LIVE_SECONDS": "5"}):
            self.assertEqual(self.live()["interval_seconds"], 5)
        self.assertEqual(live_api.live_seconds(), 3)

    def test_stopped_machine_values_do_not_wobble(self):
        feed = live_api.LiveFeed(seed=1)
        points = feed.advance("X", {"cycle_time_s": None, "current": 10.0}, "DOWN", 1000.0, 3)
        self.assertEqual({p["current"] for p in points}, {10.0})
        self.assertEqual(len(feed.advance("X", {"current": 10.0}, "DOWN", 1000.0, 3)), len(points))   # nothing new yet
