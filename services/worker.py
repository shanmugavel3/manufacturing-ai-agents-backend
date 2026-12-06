"""Standalone background worker: ``python -m services.worker``.

Runs AG-06, AG-07 and (in demo mode) the simulator independently of the API process, so the agents keep
monitoring with no browser and no API traffic. Use it with ``HUB_WORKER_MODE=external`` on the API, or run it
alongside in-API threads: agent leases guarantee only one process executes a given agent at a time.
"""
import logging
import signal
from threading import Event

from routes.quality import configured_service
from config import load_settings
from services.runtime import Hub


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    log = logging.getLogger("hub.worker")
    settings = load_settings()
    hub = Hub(settings, configured_service())
    stopping = Event()
    for name in ("SIGINT", "SIGTERM"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: stopping.set())
    hub.start_workers()
    log.info("Hub worker running (%s mode, %s, %ss cycle). Ctrl+C to stop.", settings.mode, hub.llm.name, settings.poll_seconds)
    try:
        while not stopping.wait(1):
            pass
    finally:
        hub.stop_workers()
        hub.db.dispose()
        log.info("Hub worker stopped; agent leases released.")


if __name__ == "__main__":
    main()
