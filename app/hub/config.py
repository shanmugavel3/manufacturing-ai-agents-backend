"""Hub settings. Every value comes from the environment (or backend/.env); secrets never live in code."""
from dataclasses import dataclass, field
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]


def _int(name, default, low, high):
    value = int(os.getenv(name, str(default)))
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


@dataclass(frozen=True)
class HubSettings:
    mode: str = "demo"
    database_url: str = ""
    poll_seconds: int = 60
    event_poll_seconds: int = 2
    simulator_seconds: int = 30
    simulator_autostart: bool = True
    worker_mode: str = "thread"          # thread (inside the API) | external (python -m app.hub.worker)
    llm_provider: str = "rules"           # rules | anthropic
    llm_model: str = "claude-opus-5-5"
    llm_effort: str = "high"
    llm_fallbacks: bool = True
    admin_token: str = ""
    stop_threshold: int = 3
    stop_window_minutes: int = 120
    heartbeat_timeout_seconds: int = 180
    cors_origins: list = field(default_factory=list)

    @property
    def demo(self):
        return self.mode == "demo"


def load_settings(**overrides):
    load_dotenv(ROOT / ".env")
    mode = os.getenv("HUB_MODE", os.getenv("AG07_MODE", "demo")).strip().lower()
    if mode not in {"demo", "live"}:
        raise ValueError("HUB_MODE must be demo or live")
    url = os.getenv("HUB_DATABASE_URL", "").strip() or f"sqlite:///{(ROOT / f'hub-{mode}.sqlite3').as_posix()}"
    provider = os.getenv("HUB_LLM_PROVIDER", "anthropic" if os.getenv("ANTHROPIC_API_KEY") else "rules").strip().lower()
    if provider not in {"rules", "anthropic"}:
        raise ValueError("HUB_LLM_PROVIDER must be rules or anthropic")
    worker_mode = os.getenv("HUB_WORKER_MODE", "thread").strip().lower()
    if worker_mode not in {"thread", "external"}:
        raise ValueError("HUB_WORKER_MODE must be thread or external")
    settings = dict(
        mode=mode,
        database_url=url,
        poll_seconds=_int("HUB_POLL_SECONDS", 60, 5, 3600),
        event_poll_seconds=_int("HUB_EVENT_POLL_SECONDS", 2, 1, 60),
        simulator_seconds=_int("HUB_SIMULATOR_SECONDS", 30, 5, 3600),
        simulator_autostart=os.getenv("HUB_SIMULATOR_AUTOSTART", "true").lower() == "true",
        worker_mode=worker_mode,
        llm_provider=provider,
        llm_model=os.getenv("HUB_LLM_MODEL", "claude-opus-5-5").strip(),
        llm_effort=os.getenv("HUB_LLM_EFFORT", "high").strip(),
        llm_fallbacks=os.getenv("HUB_LLM_SERVER_FALLBACKS", "true").lower() == "true",
        admin_token=os.getenv("HUB_ADMIN_TOKEN", "").strip(),
        stop_threshold=_int("HUB_STOP_THRESHOLD", 3, 1, 100),
        stop_window_minutes=_int("HUB_STOP_WINDOW_MINUTES", 120, 5, 1440),
        heartbeat_timeout_seconds=_int("HUB_HEARTBEAT_TIMEOUT_SECONDS", 180, 10, 86400),
    )
    settings.update(overrides)
    if settings["mode"] == "live" and not settings["admin_token"]:
        raise ValueError("Live mode requires HUB_ADMIN_TOKEN (at least 24 characters)")
    if settings["admin_token"] and len(settings["admin_token"]) < 24:
        raise ValueError("HUB_ADMIN_TOKEN must be at least 24 characters")
    return HubSettings(**settings)
