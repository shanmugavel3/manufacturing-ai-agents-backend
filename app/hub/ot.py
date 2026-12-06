"""Read-only industrial (OT) adapter boundary.

The hub reads machine state from MQTT / MES / historians. It has no code path that writes to a PLC,
starts or stops a machine, or changes a set-point. ``attempt_write`` exists only so that a request
reaching this boundary is refused and counted; security tests assert the counter stays at zero.
"""
from threading import Lock


class ReadOnlyOTAdapter:
    def __init__(self):
        self._lock = Lock()
        self.write_attempts = 0

    def attempt_write(self, machine_id, command):
        with self._lock:
            self.write_attempts += 1
        raise PermissionError(f"OT network is read-only; refused '{command}' for {machine_id}")


OT = ReadOnlyOTAdapter()
