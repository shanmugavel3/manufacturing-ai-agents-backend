"""External department integration endpoints (registered on the hub router, ``/api/hub``).

These are the contracts AG-06 and AG-07 offer to the external Production, Master, Logistics, Procurement and Sales
systems. They are read-only (plus one human review action for Procurement buyers). Actions that must never be
automated exist only so attempts are refused with 403 and recorded in the audit trail.
"""
from fastapi import Depends, HTTPException, Query, Request
from sqlalchemy import select

from services import bus, integrations
from routes.hub import Note, hub_of, need, principal, refuse, router, to_dict
from services.models import AgentEvent, CustomerComplaint, Machine, SupplierQualityFlag
from services.security import audit


# ---------------------------------------------------------------------------- outbound event feed
@router.get("/integrations")
def integration_contracts(request: Request, user=Depends(need("view"))):
    return {"internal_agents": list(integrations.INTERNAL_AGENTS), "contracts": integrations.CONTRACTS,
            "event_feed": "GET /api/hub/integrations/events?after_id=<last id>&types=<comma list>",
            "note": "Production, Master, Logistics, Procurement and Sales are external systems. They read AG-06 / AG-07 "
                    "events, notifications and these read-only endpoints; the hub never acts in their systems."}


@router.get("/integrations/events")
def integration_events(request: Request, after_id: int = 0, types: str | None = None,
                       limit: int = Query(200, le=1000), user=Depends(need("view"))):
    """Persistent AG-06 / AG-07 events for external systems; poll with ``after_id`` = last id received."""
    with hub_of(request).db.session(readonly=True) as session:
        query = select(AgentEvent).where(AgentEvent.id > after_id,
                                         AgentEvent.source_agent.in_(integrations.INTERNAL_AGENTS))
        if types:
            query = query.where(AgentEvent.event_type.in_([t.strip() for t in types.split(",") if t.strip()]))
        rows = session.scalars(query.order_by(AgentEvent.id).limit(limit)).all()
        return {"events": [bus.event_dict(e) for e in rows], "last_id": rows[-1].id if rows else after_id}


# ---------------------------------------------------------------------------- Master (AG-06)
@router.get("/master/underperforming")
def master_underperforming(request: Request, user=Depends(need("view"))):
    """UAT-MN-05: the external Master's 'underperforming machines' query, answered from AG-06 data."""
    with hub_of(request).db.session(readonly=True) as session:
        return integrations.underperforming(session)


@router.get("/master/briefing")
def master_briefing(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        return integrations.briefing(session, hub)


# ---------------------------------------------------------------------------- Production (AG-06)
@router.get("/integrations/production/impact/{machine_id}")
def production_impact(machine_id: str, request: Request, user=Depends(need("view"))):
    """Which work orders and batches depend on a machine; repair estimate only from CMMS."""
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        if session.get(Machine, machine_id) is None:
            raise HTTPException(404, "Unknown machine")
        return hub.maintenance.impact_report(session, machine_id)


@router.post("/production/work-orders/{work_order_id}/reschedule")
def reschedule(work_order_id: str, request: Request, user=Depends(principal)):
    refuse(request, user, "workorder.reschedule", work_order_id)


# ---------------------------------------------------------------------------- Logistics (AG-07)
@router.get("/integrations/logistics/clearance")
def logistics_clearance(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        return {"batches": integrations.clearance_board(session, hub),
                "rule": "Only CLEARED is dispatchable. NOT CLEARED and UNKNOWN are never shipped; holds are released "
                        "only in QMS by a Quality Manager."}


@router.post("/logistics/dispatch/{batch_id}/release")
def dispatch_override(batch_id: str, request: Request, user=Depends(principal)):
    refuse(request, user, "dispatch.override", batch_id)


# ---------------------------------------------------------------------------- Procurement (AG-07)
@router.get("/integrations/procurement/suppliers")
def suppliers(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        flags = [to_dict(f) for f in session.scalars(select(SupplierQualityFlag)
                                                     .order_by(SupplierQualityFlag.created_at.desc()).limit(200)).all()]
        threshold = integrations.setting(session, "AG-07", "supplier_iqc_threshold_pct",
                                         integrations.SUPPLIER_DEFAULTS["supplier_iqc_threshold_pct"])
        minimum = integrations.setting(session, "AG-07", "supplier_min_inspected",
                                       integrations.SUPPLIER_DEFAULTS["supplier_min_inspected"])
    return {"threshold_pct": threshold, "min_inspected": minimum, "statistics": integrations.supplier_statistics(hub),
            "flags": flags,
            "note": "Inspection statistics for buyer review. Not a root-cause finding; no supplier or PO is changed."}


@router.post("/integrations/procurement/suppliers/flags/{flag_id}/review")
def review_supplier_flag(flag_id: int, body: Note, request: Request, user=Depends(need("supplier.review"))):
    with hub_of(request).db.session() as session:
        flag = session.get(SupplierQualityFlag, flag_id)
        if flag is None:
            raise HTTPException(404, "Supplier flag not found")
        flag.status, flag.reviewed_by = "Reviewed", user.username
        audit(session, user.username, "supplier.review", flag.supplier, role=user.role, flag=flag_id, note=body.note)
        bus.log(session, "AG-07", "human-review", "review", f"{user.full_name or user.username} (Procurement) reviewed "
                f"the {flag.supplier} IQC flag: {body.note}")
        return to_dict(flag)


@router.post("/procurement/suppliers/{supplier}/block")
def block_supplier(supplier: str, request: Request, user=Depends(principal)):
    refuse(request, user, "supplier.block", supplier)


# ---------------------------------------------------------------------------- Sales (AG-07)
@router.get("/integrations/sales/complaints")
def sales_complaints(request: Request, user=Depends(need("view.complaints"))):
    """Filtered complaint status: no defect details, causes, CAPA or supplier names."""
    with hub_of(request).db.session(readonly=True) as session:
        rows = session.scalars(select(CustomerComplaint).order_by(CustomerComplaint.received_at.desc()).limit(300)).all()
        return [integrations.sales_complaint(r) for r in rows]


@router.post("/sales/alerts/{alert_id}/send")
def send_to_customer(alert_id: int, request: Request, user=Depends(principal)):
    refuse(request, user, "customer.send", str(alert_id))
