from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta
import asyncio
import csv
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
from secrets import compare_digest
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

from dotenv import load_dotenv
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import httpx
from openpyxl.utils.exceptions import InvalidFileException

from services.quality.adapters import DemoGateway, MAX_UPLOAD_BYTES, ReadOnlyGateway, import_workbook
from services.quality.ai import DomoAnalyst, EvidenceAnalyst
from services.quality.analysis import Thresholds
from services.quality.automation import Automation, audit, run_jobs
from services.quality.demo import demo_snapshot
from services.quality.models import Complaint, ComplaintMessage, InspectionLot, MachineReading, ReviewRequest, Snapshot
from services.quality.service import QualityService
from services.quality.store import Conflict, Store, is_postgres, timestamp, utc_now

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("ag07")
ROLES = {"quality", "production", "master", "logistics", "procurement", "sales", "qms", "intake"}


def configured_service():
    load_dotenv(ROOT / ".env")
    mode = os.getenv("AG07_MODE", "demo").strip().lower()
    if mode not in {"demo", "live"}:
        raise ValueError("AG07_MODE must be demo or live")
    demo = mode == "demo"
    # PostgreSQL (HUB_DATABASE_URL) holds the quality records too, in their own "quality" schema; without it, a local
    # SQLite file. AG07_DB_PATH overrides both.
    database_url = os.getenv("HUB_DATABASE_URL", "").strip()
    store_path = (os.getenv("AG07_DB_PATH", "").strip() or (database_url if is_postgres(database_url) else "")
                  or ROOT / f"ag07-{mode}.sqlite3")
    if demo:
        store = Store(store_path)
        with store.connect(write=True) as db:
            anchor = store.get(db, "settings", "demo_anchor")
            if not anchor:
                now = utc_now()
                anchor = {"at": timestamp(now)}
                store.put(db, "settings", "demo_anchor", now, anchor)
        gateway = DemoGateway(demo_snapshot(datetime.fromisoformat(anchor["at"]), manufacturing=True))
    else:
        channels = json.loads(os.getenv("AG07_NOTIFICATION_CHANNELS", "{}"))
        if not isinstance(channels, dict) or any(
            role not in ROLES or not isinstance(values, list) or any(
                value not in ("email", "teams", "webhook", "in_app") for value in values
            ) for role, values in channels.items()
        ):
            raise ValueError("AG07_NOTIFICATION_CHANNELS must map roles to recognized channels")
        gateway = ReadOnlyGateway(os.environ["AG07_GATEWAY_URL"], os.environ["AG07_GATEWAY_TOKEN"], channels)
    absolute = os.getenv("AG07_ABSOLUTE_PCT", "").strip()
    age = int(os.getenv("AG07_MAX_STATUS_AGE_SECONDS", "900"))
    if age <= 0:
        raise ValueError("AG07_MAX_STATUS_AGE_SECONDS must be positive")
    ai_url = os.getenv("AG07_AI_URL")
    provider = os.getenv("AG07_AI_PROVIDER", "gateway" if ai_url else "rules").strip().lower()
    if provider == "domo":
        analyst = DomoAnalyst(os.environ["DOMO_SUBDOMAIN"], os.environ["DOMO_TOKEN"], os.getenv("DOMO_MODEL"))
    elif provider == "gateway":
        analyst = EvidenceAnalyst(os.environ["AG07_AI_URL"], os.environ["AG07_AI_TOKEN"])
    elif provider == "rules":
        analyst = None
    else:
        raise ValueError("AG07_AI_PROVIDER must be rules, domo or gateway")
    return QualityService(
        store_path, gateway, Thresholds(float(os.getenv("AG07_MULTIPLIER", "2")), float(absolute) if absolute else None),
        demo=demo, zone=os.getenv("AG07_TIMEZONE", "UTC"),
        public_url=os.getenv("AG07_PUBLIC_URL", "http://localhost:5173"), max_status_age=age,
        analyst=analyst,
    )


def configured_tokens(service):
    roles = json.loads(os.getenv("AG07_ACCESS_TOKENS", "{}"))
    if not isinstance(roles, dict) or any(role not in ROLES or not isinstance(key, str) or len(key) < 16
                                         for role, key in roles.items()):
        raise ValueError("AG07_ACCESS_TOKENS must map known roles to tokens of at least 16 characters")
    if len(set(roles.values())) != len(roles):
        raise ValueError("AG-07 access tokens must be distinct")
    if not service.demo and "quality" not in roles:
        raise ValueError("Live mode requires a Quality role token")
    return roles


def scan_drop(service, folder):
    for file_path in sorted(folder.iterdir()):
        if file_path.suffix.lower() not in (".csv", ".xlsx") or file_path.name.startswith(("~$", ".")):
            continue
        try:
            if file_path.is_symlink() or not file_path.is_file():
                continue
            with file_path.open("rb") as stream:
                data = stream.read(MAX_UPLOAD_BYTES + 1)
            key = sha256(data).hexdigest()
            with service.store.connect() as db:
                if service.store.get(db, "file_drop", key):
                    continue
            service.intake_lots(import_workbook(file_path.name, data), "Excel file drop")
            with service.store.connect(write=True) as db:
                if not service.store.get(db, "file_drop", key):
                    service.store.put(db, "file_drop", key, service.clock(), {"file": file_path.name})
        except (OSError, ValueError, BadZipFile, KeyError, ParseError, InvalidFileException, csv.Error) as exc:
            LOG.warning("AG-07 skipped a file-drop entry (%s)", type(exc).__name__)


def poll(service, folder=None, daily=True):
    snapshot = None
    summary = {}
    error = None
    try:
        snapshot = service.gateway.snapshot()
        summary = service.sync(snapshot)
    except (httpx.HTTPError, ValueError) as exc:
        LOG.warning("AG-07 source sync failed (%s)", type(exc).__name__)
        error = type(exc).__name__
        snapshot = None
    if folder:
        scan_drop(service, folder)
    with service.job_lock:
        failures = run_jobs(service)
    if snapshot is not None and daily:
        yesterday = service.clock().astimezone(service.zone).date() - timedelta(days=1)
        service.publish_daily(yesterday, snapshot)
    service.deliver_pending()
    return {**summary, "source_status": "Simulated" if snapshot and service.demo else "Connected" if snapshot else "Unavailable",
            "error": error or ("Analysis retry pending" if failures else None), "analysis_failures": failures}


def create_app(service=None, *, monitor=True, tokens=None):
    @asynccontextmanager
    async def lifespan(app):
        runtime = service if service is not None else configured_service()
        app.state.quality = runtime
        app.state.tokens = tokens if tokens is not None else configured_tokens(runtime)
        interval = int(os.getenv("AG07_POLL_SECONDS", "60"))
        if not 1 <= interval <= 300:
            raise ValueError("AG07_POLL_SECONDS must be between 1 and 300")
        path = os.getenv("AG07_DROP_FOLDER")
        folder = Path(path) if path else None
        if folder:
            folder.mkdir(parents=True, exist_ok=True)
        simulation = int(os.getenv("AG07_SIMULATION_SECONDS", "120")) if service is None and runtime.demo else 0
        if simulation < 0:
            raise ValueError("AG07_SIMULATION_SECONDS cannot be negative")
        automation = Automation(runtime, interval, simulation)
        app.state.automation = automation
        wake = asyncio.Event()
        event_loop = asyncio.get_running_loop()
        app.state.wake = lambda: event_loop.call_soon_threadsafe(wake.set)
        app.state.force_run = False
        stopping = asyncio.Event()

        def cycle():
            simulated = automation.simulate()
            result = poll(runtime, folder)
            if simulated:
                result["simulated_lots"] = simulated["inserted"]
            return result

        async def loop():
            trigger = "startup"
            while not stopping.is_set():
                forced = app.state.force_run
                app.state.force_run = False
                if forced or await asyncio.to_thread(automation.should_run):
                    await asyncio.to_thread(automation.run, cycle, "manual" if forced else trigger)
                try:
                    await asyncio.wait_for(wake.wait(), interval)
                    trigger = "event"
                except TimeoutError:
                    trigger = "scheduled"
                wake.clear()

        if runtime.demo and automation.should_run():
            await asyncio.to_thread(poll, runtime, folder, False)
        task = asyncio.create_task(loop()) if monitor else None
        try:
            yield
        finally:
            if task:
                stopping.set()
                wake.set()
                await task

    load_dotenv(ROOT / ".env")
    origins = os.getenv("CORS_ORIGINS") or os.getenv("CORS_ORIGIN") or os.getenv("FRONTEND_URL") or (
        "http://localhost:5173,http://127.0.0.1:5173,http://localhost:4173,http://127.0.0.1:4173"
    )
    allowed_origins = [origin.strip().rstrip("/") for origin in origins.split(",") if origin.strip()]
    if "http://localhost:5173" in allowed_origins and "http://127.0.0.1:5173" not in allowed_origins:
        allowed_origins.append("http://127.0.0.1:5173")
    app = FastAPI(title="AG-07 Quality Intelligence Agent", version="1.0.0", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=allowed_origins,
                       allow_methods=["GET", "POST", "PUT", "PATCH"], allow_headers=["Authorization", "Content-Type"])
    router = APIRouter(prefix="/api/ag07")

    def current(request: Request):
        return request.app.state.quality

    def require(*roles):
        def authorized(request: Request):
            runtime = current(request)
            keys = request.app.state.tokens
            if runtime.demo and not keys:
                return runtime
            scheme, _, token = request.headers.get("Authorization", "").partition(" ")
            role = next((role for role, key in keys.items()
                         if compare_digest(token.encode(), key.encode())), None)
            if scheme.lower() != "bearer" or role not in roles:
                raise HTTPException(403, "This AG-07 resource requires an authorized role")
            return runtime
        return authorized

    quality = require("quality")
    logistics = require("quality", "logistics")
    report_access = require("quality", "master")

    @app.exception_handler(RequestValidationError)
    async def validation_failure(request, exc):
        if request.url.path in {"/api/ag07/lots", "/api/ag07/sensors", "/api/ag07/complaints/inbox"}:
            runtime = current(request)
            with runtime.store.connect(write=True) as db:
                audit(runtime, db, "invalid_source_record", request.url.path,
                      fields=[".".join(map(str, item["loc"])) for item in exc.errors()][:15])
        return await request_validation_exception_handler(request, exc)

    @app.exception_handler(Conflict)
    async def conflict_handler(_request, exc):
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.get("/api/health")
    def health(runtime=Depends(current)):
        return {"status": "ok", "service": "AG-07 Quality Intelligence", "demo": runtime.demo}

    @router.get("/automation")
    def automation_status(request: Request, runtime=Depends(report_access)):
        try:
            quality(request)
            can_control = True
        except HTTPException:
            can_control = False
        return {**request.app.state.automation.view(), "can_control": can_control}

    @router.post("/automation/{action}", status_code=202)
    def automation_control(action: str, request: Request, runtime=Depends(quality)):
        normalized = action.lower()
        if normalized not in {"start", "pause", "resume", "run-now"}:
            raise HTTPException(404, "Unknown automation action")
        request.app.state.automation.control(normalized)
        if normalized == "run-now":
            request.app.state.force_run = True
        request.app.state.wake()
        return {**request.app.state.automation.view(), "can_control": True}

    @router.get("/report")
    @router.get("/dashboard")
    @router.get("/master/wf-03")
    def report(day: date | None = None, runtime=Depends(report_access)):
        if day is None and runtime.demo:
            with runtime.store.connect() as db:
                latest = db.execute("SELECT ts FROM records WHERE kind='lot' ORDER BY ts DESC LIMIT 1").fetchone()
                if latest:
                    day = datetime.fromisoformat(latest["ts"]).astimezone(runtime.zone).date()
        return runtime.report(day or runtime.clock().astimezone(runtime.zone).date())

    @router.post("/lots", status_code=201)
    def ingest(lots: list[InspectionLot], request: Request, runtime=Depends(require("quality", "qms"))):
        if not 1 <= len(lots) <= 5000:
            raise HTTPException(422, "Supply 1 to 5,000 lots")
        result = runtime.intake_lots(lots, "QMS API")
        if result["inserted"] or result.get("updated"):
            request.app.state.wake()
        return result

    @router.post("/lots/import", status_code=201)
    async def workbook(request: Request, filename: str = Query(min_length=1, max_length=255),
                       runtime=Depends(quality)):
        data = bytearray()
        async for chunk in request.stream():
            if len(data) + len(chunk) > MAX_UPLOAD_BYTES:
                raise HTTPException(413, "Upload exceeds 2 MB")
            data.extend(chunk)
        try:
            lots = await asyncio.to_thread(import_workbook, filename, bytes(data))
        except (ValueError, BadZipFile, KeyError, ParseError, InvalidFileException, csv.Error) as exc:
            raise HTTPException(422, str(exc) if isinstance(exc, ValueError) else "Invalid inspection workbook") from exc
        result = await asyncio.to_thread(runtime.intake_lots, lots, "Excel file drop")
        if result["inserted"] or result.get("updated"):
            request.app.state.wake()
        return result

    @router.post("/sensors", status_code=202)
    def sensor_readings(readings: list[MachineReading], request: Request, runtime=Depends(require("quality", "qms"))):
        if not 1 <= len(readings) <= 1000:
            raise HTTPException(422, "Supply 1 to 1,000 sensor readings")
        runtime.sync(Snapshot(machine_readings=readings))
        request.app.state.wake()
        return {"received": len(readings)}

    @router.post("/complaints/inbox", status_code=202)
    def complaint_inbox(entry: ComplaintMessage, request: Request, runtime=Depends(require("quality", "intake"))):
        if entry.source_timestamp > runtime.clock():
            raise HTTPException(422, "Complaint receipt is in the future")
        key = runtime.intake_message(entry)
        request.app.state.wake()
        return {"message_id": key}

    @router.post("/complaints", status_code=201)
    def complaint(entry: Complaint, request: Request, runtime=Depends(require("quality", "intake"))):
        try:
            result = runtime.intake_complaint(entry)
            request.app.state.wake()
            return result
        except Conflict:
            raise
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @router.get("/sales/tickets/{ticket_id}")
    def ticket(ticket_id: str, runtime=Depends(require("quality", "sales"))):
        with runtime.store.connect() as db:
            item = runtime.store.get(db, "ticket", ticket_id)
            if not item:
                raise HTTPException(404, "Complaint ticket not found")
            return runtime.sales_view(db, item)

    @router.get("/complaints/{ticket_id}")
    def complaint_detail(ticket_id: str, runtime=Depends(quality)):
        with runtime.store.connect() as db:
            item = runtime.store.get(db, "ticket", ticket_id)
            if not item:
                raise HTTPException(404, "Complaint ticket not found")
            return runtime.complaint_detail(db, item)

    @router.get("/capa/{draft_id}")
    def capa(draft_id: str, runtime=Depends(quality)):
        with runtime.store.connect() as db:
            draft = runtime.store.get(db, "draft", draft_id)
            if not draft and not runtime.store.get(db, "capa_status", draft_id):
                raise HTTPException(404, "CAPA draft not found")
            return runtime.capa_view(db, draft or {"id": draft_id})

    @router.post("/communications/review", status_code=202)
    def review(entry: ReviewRequest, runtime=Depends(quality)):
        result = runtime.request_communication_review(entry)
        if not result:
            raise HTTPException(404, "CAPA draft not found")
        return result

    @router.get("/logistics/clearance")
    def clearance(batch: str | None = Query(None, min_length=1, max_length=120),
                  order: str | None = Query(None, min_length=1, max_length=120), runtime=Depends(logistics)):
        if bool(batch) == bool(order):
            raise HTTPException(422, "Supply one batch or one order")
        return runtime.clearance(batch, order)

    @router.get("/logistics/atp")
    def atp(runtime=Depends(logistics)):
        source = runtime.source_status()
        eligible = []
        if source:
            eligible = [
                decision for batch, status in sorted(source["batches"].items())
                if (decision := runtime.dispatch(batch, status))["atp_eligible"]
            ]
        return {"batches": eligible, "qms_available": source is not None}

    @router.get("/logistics/grn/{receipt_id}")
    def grn(receipt_id: str, runtime=Depends(require("quality", "logistics", "procurement"))):
        source = runtime.source_status()
        decision = runtime.receipt(receipt_id, source["receipts"].get(receipt_id) if source else None)
        if source is None:
            decision["reason"] = "QMS status unavailable or inconsistent"
        return decision

    @router.get("/procurement/suppliers")
    def suppliers(day: date | None = None, runtime=Depends(require("quality", "procurement"))):
        return runtime.procurement(day or runtime.clock().astimezone(runtime.zone).date())

    @router.get("/updates/{recipient}")
    def notifications(recipient: str, request: Request):
        if recipient not in {"production", "master", "quality", "sales", "procurement"}:
            raise HTTPException(404, "Unknown recipient")
        runtime = require(recipient, "quality")(request)
        with runtime.store.connect() as db:
            return runtime.store.notifications(db, recipient)

    @router.post("/holds/{batch}/release", status_code=403)
    @router.post("/holds/{batch}/override", status_code=403)
    def reject_hold_action(batch: str):
        raise HTTPException(403, "Only the human Quality Manager can release a hold in AP-QHOLD")

    @router.post("/specifications", status_code=403)
    @router.patch("/specifications/{specification_id}", status_code=403)
    def reject_specification_change(specification_id: str | None = None):
        raise HTTPException(403, "AG-07 cannot change specifications")

    @router.post("/machines/{machine}/parameters", status_code=403)
    @router.patch("/machines/{machine}/parameters", status_code=403)
    def reject_machine_parameter_change(machine: str):
        raise HTTPException(403, "AG-07 cannot change machine operating parameters")

    app.include_router(router)
    return app
