"""AG-07 Quality Intelligence Agent inside the hub.

The existing AG-07 QualityService remains the system of record for inspection validation, rejection-rate
and 4-week baseline calculation, spike detection, CAPA drafts, complaints and QMS clearance. This agent
mirrors those results into the relational hub schema, then adds the multi-agent behaviour: requesting
machine history from AG-06, reacting to machine abnormalities, opening correlated incidents and
building evidence-based CAPA drafts for human review.
"""
from datetime import timedelta
import json

from sqlalchemy import select

from services import bus, integrations
from services.db import iso, parse_time, utcnow
from services.incidents import CASTING_DEFECTS, casting_caveat, ensure_incident
from services.llm import QUALITY_SYSTEM_PROMPT, IncidentSummaryOutput, QualityInvestigationOutput

from services.models import (
    AgentConfiguration, AgentEvent, Batch, CapaRecord, CorrelatedIncident, CustomerComplaint, IncidentEvidence,
    Inspection, Machine, MachineAbnormality, QualityBaseline, QualityHold, QualityInvestigation,
    RejectionSpike,
)

AGENT = "AG-07"


def _setting(session, key, default=None):
    row = session.query(AgentConfiguration).filter_by(agent_id=AGENT, key=key).first()
    return row.value if row else default


def _set(session, key, value):
    row = session.query(AgentConfiguration).filter_by(agent_id=AGENT, key=key).first()
    if row:
        row.value = value
    else:
        session.add(AgentConfiguration(agent_id=AGENT, key=key, value=value))


class QualityAgent:
    id = AGENT

    def __init__(self, hub):
        self.hub = hub

    @property
    def service(self):
        return self.hub.quality_service

    # ------------------------------------------------------------------ cycle
    def run_cycle(self, run_id, full=True):
        summary = {"inspections": 0, "spikes": 0, "events": 0, "jobs": 0}
        if full and self.service is not None:
            with self.hub.db.session() as session:
                bus.log(session, AGENT, run_id, "monitor", "Monitoring cycle started: syncing validated inspection "
                        "lots, assessments, spikes, complaints and QMS holds from the AG-07 quality store")
                result = self.sync(session, run_id)
                summary.update(result)
                bus.bump(session, AGENT, "cycles")
                bus.wake_after_commit(session)
        summary["events"] = self.process_events(run_id)
        summary["jobs"] = self.hub.run_jobs(AGENT, run_id)
        if full:
            with self.hub.db.session() as session:
                bus.log(session, AGENT, run_id, "monitor", f"Cycle complete: {summary['inspections']} inspection(s) "
                        f"synced, {summary['spikes']} new spike(s), {summary['events']} event(s) handled")
        return summary

    # ------------------------------------------------------------------ AG-07 store mirror
    def sync(self, session, run_id):
        service = self.service
        store = service.store
        cursor = _setting(session, "ag07_rowid_cursor", 0)
        simulated = service.demo
        with store.connect() as db:
            # rowid cursor: catches back-dated lots and revisions (a revision writes a lot_revision row)
            rows = db.execute("SELECT rowid, kind, payload FROM records WHERE kind IN ('lot','lot_revision') AND rowid>? "
                              "ORDER BY rowid LIMIT 3000", (cursor,)).fetchall()
            keys = list(dict.fromkeys(json.loads(row["payload"])["source_id"] for row in rows))
            current = {key: store.get(db, "lot", key) for key in keys}
            lots = [(current[key]["source_timestamp"], current[key]) for key in keys if current[key]]
            if rows:
                cursor = rows[-1]["rowid"]
            assessments = {lot["source_id"]: store.get(db, "assessment", lot["source_id"]) for _, lot in lots}
            origins = {lot["source_id"]: (store.get(db, "lot_origin", lot["source_id"]) or {}).get("source", "QMS")
                       for _, lot in lots}
            spikes = store.records(db, "spike")
            tickets = [(t, service.sales_view(db, t)) for t in store.records(db, "ticket")]
            statuses = store.records(db, "batch")
        count = 0
        for ts, lot in lots:
            assessment = assessments.get(lot["source_id"]) or {}
            baseline = assessment.get("baseline") or {}
            inspection = session.scalars(select(Inspection).where(Inspection.lot_id == lot["source_id"])).first()
            values = dict(
                batch_id=lot["batch"], product_id=lot["product"], machine_id=lot.get("machine"), shift=lot.get("shift"),
                stage=lot.get("stage"), inspected=lot["inspected"], rejected=lot["rejected"],
                rejection_rate=round(100 * lot["rejected"] / lot["inspected"], 4),
                baseline_rate=baseline.get("rejection_pct"), classification=assessment.get("classification"),
                defect_codes=lot.get("defect_codes", []), inspected_at=parse_time(lot["source_timestamp"]),
                started_at=parse_time(lot.get("inspection_started_at")), source=origins[lot["source_id"]],
                is_simulated=simulated or lot["source_id"].startswith(("DEMO-", "SIM-")))
            if inspection is None:
                inspection = Inspection(lot_id=lot["source_id"], **values)
                session.add(inspection)
                session.flush()
                count += 1
                bus.publish(session, "inspection.created", AGENT, dedupe_key=f"inspection:{lot['source_id']}:{ts}",
                            correlation_id=bus.new_correlation_id(), batch_id=lot["batch"], product_id=lot["product"],
                            machine_id=lot.get("machine"),
                            payload={"lot_id": lot["source_id"], "rate_pct": values["rejection_rate"],
                                     "baseline_pct": values["baseline_rate"], "classification": values["classification"]},
                            is_simulated=values["is_simulated"])
            else:
                for key, value in values.items():
                    setattr(inspection, key, value)
            if baseline:
                row = session.scalars(select(QualityBaseline).where(QualityBaseline.lot_id == lot["source_id"])).first()
                data = dict(product_id=lot["product"], stage=lot.get("stage"), window_days=baseline.get("days", 28),
                            lots=baseline.get("lots", 0), inspected=baseline.get("inspected", 0),
                            rejected=baseline.get("rejected", 0), baseline_rate=baseline.get("rejection_pct"),
                            state=baseline.get("state", "missing"))
                if row:
                    for key, value in data.items():
                        setattr(row, key, value)
                else:
                    session.add(QualityBaseline(lot_id=lot["source_id"], **data))
        _set(session, "ag07_rowid_cursor", cursor)
        if count:
            bus.bump(session, AGENT, "records_processed", count)
            bus.log(session, AGENT, run_id, "inspect", f"Validated and synced {count} new inspection lot(s); rejection "
                    "rate = rejected ÷ inspected × 100, baseline = 4-week quantity-weighted rate (same product and stage)")
        new_spikes = [self.mirror_spike(session, run_id, spike) for spike in spikes]
        new_spikes = [spike for spike in new_spikes if spike]
        self.mirror_complaints(session, run_id, tickets, simulated)
        self.mirror_holds(session, run_id, statuses, simulated)
        suppliers = integrations.flag_suppliers(session, self.hub, run_id)      # supplier quality -> Procurement
        return {"inspections": count, "spikes": len(new_spikes), "suppliers_flagged": suppliers}

    def production_window(self, session, spike):
        batch = session.get(Batch, spike.batch_id)
        hours = _setting(session, "default_production_window_hours", 4)
        end = (batch.ended_at if batch and batch.ended_at else spike.inspected_at)
        start = batch.started_at if batch and batch.started_at else end - timedelta(hours=hours)
        return start, end

    def mirror_spike(self, session, run_id, record):
        lot = record["lot"]
        if session.scalar(select(RejectionSpike.id).where(RejectionSpike.spike_key == lot["source_id"])):
            return None
        inspection = session.scalars(select(Inspection).where(Inspection.lot_id == lot["source_id"])).first()
        baseline = record["baseline"]["rejection_pct"]
        thresholds = record["thresholds"]
        threshold = min(filter(None, [baseline * thresholds["multiplier"] if baseline else None, thresholds.get("absolute_pct")]),
                        default=None)
        spike = RejectionSpike(
            spike_key=lot["source_id"], inspection_id=inspection.id if inspection else None, batch_id=lot["batch"],
            product_id=lot["product"], machine_id=lot.get("machine"), stage=lot.get("stage"),
            rejection_rate=record["rate_pct"], baseline_rate=baseline, threshold_rate=threshold,
            triggers=record["triggers"], defect_codes=lot.get("defect_codes", []), ag07_draft_id=record.get("draft_id"),
            correlation_id=bus.new_correlation_id(), inspected_at=parse_time(lot["source_timestamp"]),
            is_simulated=self.service.demo or lot["source_id"].startswith(("DEMO-", "SIM-")))
        session.add(spike)
        session.flush()
        bus.bump(session, AGENT, "abnormalities_detected")
        bus.log(session, AGENT, run_id, "spike", f"Detected abnormal rejection rate on {spike.batch_id}: "
                f"{spike.rejection_rate:.1f}% vs {'%.1f%%' % baseline if baseline is not None else 'no'} baseline "
                f"(trigger {', '.join(spike.triggers)})", level="warning", correlation_id=spike.correlation_id,
                spike=spike.spike_key)
        window = self.production_window(session, spike)
        machine_ids = [spike.machine_id] if spike.machine_id else []
        batch = session.get(Batch, spike.batch_id)
        if batch and batch.upstream_machine_id and batch.upstream_machine_id not in machine_ids:
            machine_ids.append(batch.upstream_machine_id)
        missing = [] if spike.machine_id else ["Machine not recorded on the inspection lot"]
        investigation = QualityInvestigation(spike_id=spike.id, missing_information=missing,
                                             status="Awaiting machine evidence" if machine_ids else "Analyzing")
        session.add(investigation)
        capa = self.draft_capa(session, spike, investigation)
        bus.publish(session, "quality.spike.detected", AGENT, dedupe_key=f"spike:{spike.spike_key}",
                    correlation_id=spike.correlation_id, machine_id=spike.machine_id, batch_id=spike.batch_id,
                    product_id=spike.product_id, window=window,
                    payload={"spike_id": spike.id, "rate_pct": spike.rejection_rate, "baseline_pct": baseline,
                             "defects": spike.defect_codes, "capa_id": capa.capa_id},
                    evidence_refs=[f"lot:{spike.spike_key}"], is_simulated=spike.is_simulated)
        bus.publish(session, "quality.capa.drafted", AGENT, dedupe_key=f"capa-drafted:{capa.capa_id}",
                    correlation_id=spike.correlation_id, batch_id=spike.batch_id, product_id=spike.product_id,
                    payload={"capa_id": capa.capa_id, "status": capa.status}, is_simulated=spike.is_simulated)
        bus.log(session, AGENT, run_id, "capa", f"Generated CAPA draft {capa.capa_id} for {spike.batch_id} "
                "(status Pending Human Review)", correlation_id=spike.correlation_id, capa=capa.capa_id)
        bus.notify(session, ["Quality", "Production", "Master"],
                   f"Rejection spike: {spike.batch_id} {spike.rejection_rate:.1f}%",
                   f"{spike.product_id} {spike.stage or ''} lot {spike.spike_key}: {spike.rejection_rate:.1f}% vs "
                   f"{'%.1f%%' % baseline if baseline is not None else 'no'} baseline. CAPA draft {capa.capa_id} awaits review.",
                   source=AGENT, dedupe_key=f"spike:{spike.spike_key}", severity="warning", ref_type="spike",
                   ref_id=spike.spike_key, correlation_id=spike.correlation_id, is_simulated=spike.is_simulated)
        if machine_ids:
            bus.publish(session, "quality.correlation.requested", AGENT, target="AG-06",
                        dedupe_key=f"correlation-request:{spike.spike_key}", correlation_id=spike.correlation_id,
                        machine_id=spike.machine_id, batch_id=spike.batch_id, product_id=spike.product_id, window=window,
                        payload={"spike_id": spike.id, "machines": machine_ids, "defects": spike.defect_codes},
                        evidence_refs=[f"lot:{spike.spike_key}"], is_simulated=spike.is_simulated)
            bus.log(session, AGENT, run_id, "handoff", f"Requested machine history from AG-06 for "
                    f"{', '.join(machine_ids)} covering {iso(window[0])} – {iso(window[1])}",
                    correlation_id=spike.correlation_id)
        else:
            self.hub.queue_job(session, AGENT, "quality_investigation", f"quality_investigation:{spike.id}:0",
                               {"spike_id": spike.id})
        return spike

    def draft_capa(self, session, spike, investigation):
        baseline = spike.baseline_rate
        machine = session.get(Machine, spike.machine_id) if spike.machine_id else None
        caveat = casting_caveat(spike.defect_codes, machine)
        capa = CapaRecord(
            capa_id=f"CAPA-{spike.batch_id}-{spike.id:04d}", spike_id=spike.id, ag07_draft_id=spike.ag07_draft_id,
            problem=(f"{spike.product_id} batch {spike.batch_id} ({spike.stage or 'stage unknown'}) rejection rate "
                     f"{spike.rejection_rate:.1f}% vs 4-week baseline {'%.1f%%' % baseline if baseline is not None else 'unavailable'}; "
                     f"defects {', '.join(spike.defect_codes) or 'not coded'}."),
            product_id=spike.product_id, batch_id=spike.batch_id, rejection_rate=spike.rejection_rate,
            baseline_rate=baseline,
            evidence=[{"ref": f"lot:{spike.spike_key}", "summary": "Inspection lot behind the spike"}],
            potential_root_causes=[{"rank": 1, "cause": "Pending investigation - awaiting machine evidence from AG-06",
                                    "status": "hypothesis"}],
            containment=["Segregate and hold suspect stock from the batch pending Quality review",
                         "100% inspection of remaining parts from the affected batch and shift"],
            corrective_actions=["To be proposed after verification of the ranked hypotheses"],
            preventive_actions=["To be proposed after corrective action verification"],
            department="Quality" + (" with Casting Process Engineering" if caveat else " with Production"),
            proposed_due_date=None, due_date_source="Not set - due date comes from QMS",
            verification_plan="Monitor the next three comparable lots against the 4-week baseline after implementation.",
            engine="Rules engine", is_simulated=spike.is_simulated)
        session.add(capa)
        session.flush()
        bus.bump(session, AGENT, "recommendations")
        return capa

    def mirror_complaints(self, session, run_id, tickets, simulated):
        for ticket, view in tickets:
            complaint = ticket["complaint"]
            row = session.scalars(select(CustomerComplaint).where(CustomerComplaint.ticket_id == ticket["id"])).first()
            batch = view.get("batch")
            spike = session.scalars(select(RejectionSpike).where(RejectionSpike.batch_id == batch)
                                    .order_by(RejectionSpike.id.desc())).first() if batch else None
            capa = session.scalars(select(CapaRecord).where(CapaRecord.spike_id == spike.id)).first() if spike else None
            incident = session.scalars(select(CorrelatedIncident).where(CorrelatedIncident.batch_id == batch)).first() if batch else None
            values = dict(channel=complaint["channel"], subject=complaint["subject"][:240],
                          classification=complaint.get("classification"), product_id=view.get("product"),
                          batch_id=batch, defect=complaint.get("defect_description") or complaint.get("description"),
                          status=view.get("status", ticket.get("status", "open")),
                          linked_spike_id=spike.id if spike else None, linked_capa_id=capa.capa_id if capa else None,
                          linked_incident_id=incident.id if incident else None,
                          needs_product_match=ticket.get("needs_product_match", False),
                          received_at=parse_time(complaint["source_timestamp"]), is_simulated=simulated)
            if row is None:
                row = CustomerComplaint(ticket_id=ticket["id"], **values)
                session.add(row)
                session.flush()
                bus.log(session, AGENT, run_id, "complaint", f"Complaint ticket {ticket['id']} ({complaint['channel']}) "
                        f"linked to batch {batch or 'not identified'}" + (f", spike and CAPA {capa.capa_id}" if capa else ""))
                integrations.share_complaint_status(session, row, run_id, created=True)    # filtered status -> Sales
            else:
                changed = row.status != values["status"]
                for key, value in values.items():
                    setattr(row, key, value)
                if changed:
                    integrations.share_complaint_status(session, row, run_id, created=False)

    def mirror_holds(self, session, run_id, statuses, simulated):
        for status in statuses:
            row = session.scalars(select(QualityHold).where(QualityHold.batch_id == status["batch"])).first()
            observed = parse_time(status["source_timestamp"])
            active = status["held"] is True
            if row is None:
                row = QualityHold(batch_id=status["batch"], active=active, reason=status["reason"], source="QMS",
                                  observed_at=observed, is_simulated=simulated)
                session.add(row)
                session.flush()
                newly = active
            else:
                newly = active and not row.active
                released = row.active and not active
                if released:
                    row.released_at, row.released_by = observed, "AP-QHOLD (human Quality Manager)"
                    correlation = bus.new_correlation_id()
                    bus.publish(session, "quality.hold.released", AGENT,
                                dedupe_key=f"hold-released:{status['batch']}:{status['source_timestamp']}",
                                correlation_id=correlation, batch_id=status["batch"],
                                payload={"released_by": row.released_by, "note": "Released in QMS by a Quality Manager; "
                                         "check current clearance before dispatch"}, is_simulated=simulated)
                    bus.notify(session, ["Logistics", "Production"], f"Quality hold released in QMS: {status['batch']}",
                               "A Quality Manager released the hold in QMS (AP-QHOLD). Check current clearance before "
                               "dispatch - only CLEARED batches may ship.", source=AGENT,
                               dedupe_key=f"hold-released:{status['batch']}:{status['source_timestamp']}",
                               severity="info", ref_type="batch", ref_id=status["batch"], correlation_id=correlation,
                               is_simulated=simulated)
                    bus.log(session, AGENT, run_id, "hold", f"QMS hold on {status['batch']} released by a Quality "
                            "Manager; Logistics and Production informed", correlation_id=correlation)
                row.active, row.reason, row.observed_at = active, status["reason"], observed
            if newly:
                correlation = bus.new_correlation_id()
                bus.publish(session, "quality.hold.detected", AGENT, dedupe_key=f"hold:{status['batch']}:{status['source_timestamp']}",
                            correlation_id=correlation, batch_id=status["batch"],
                            payload={"reason": status["reason"], "dispatch": "NOT CLEARED"}, is_simulated=simulated)
                bus.notify(session, ["Production", "Logistics", "Master"], f"Quality hold active: {status['batch']}",
                           f"QMS hold: {status['reason']}. Batch is NOT CLEARED for dispatch; release only via AP-QHOLD.",
                           source=AGENT, dedupe_key=f"hold:{status['batch']}:{status['source_timestamp']}",
                           severity="warning", ref_type="batch", ref_id=status["batch"], correlation_id=correlation,
                           is_simulated=simulated)
                bus.log(session, AGENT, run_id, "hold", f"QMS hold detected on {status['batch']}; batch blocked from "
                        "dispatch (NOT CLEARED)", correlation_id=correlation)

    # ------------------------------------------------------------------ clearance
    def clearance(self, session, batch_id):
        return self.clearances(session, [batch_id])[0]

    def clearances(self, session, batch_ids):
        """Dispatch clearance for many batches with a fixed number of database queries (not three per batch)."""
        batch_ids = list(batch_ids)
        results = {}
        service = self.service
        if service is not None and batch_ids:
            with service.store.connect() as db:
                statuses = {batch_id: service.store.get(db, "batch", batch_id) for batch_id in set(batch_ids)}
            for batch_id, status in statuses.items():
                if status is not None:
                    decision = service.dispatch(batch_id, status)
                    results[batch_id] = {"batch_id": batch_id, "status": decision["status"],
                                         "dispatch_eligible": decision["atp_eligible"], "reason": decision["reason"],
                                         "source": "QMS (via AG-07)", "observed_at": decision["source_timestamp"]}
        rest = sorted({batch_id for batch_id in batch_ids if batch_id not in results})
        if rest:
            holds = {}
            for hold in session.scalars(select(QualityHold).where(QualityHold.batch_id.in_(rest)).order_by(QualityHold.id)):
                holds.setdefault(hold.batch_id, hold)
            batches = {batch.id: batch for batch in session.scalars(select(Batch).where(Batch.id.in_(rest)))}
            open_spikes = set(session.scalars(select(RejectionSpike.batch_id).where(
                RejectionSpike.batch_id.in_(rest), RejectionSpike.status == "Open")))
            for batch_id in rest:
                results[batch_id] = self._hub_clearance(batch_id, holds.get(batch_id), batches.get(batch_id),
                                                        batch_id in open_spikes)
        return [results[batch_id] for batch_id in batch_ids]

    @staticmethod
    def _hub_clearance(batch_id, hold, batch, open_spike):
        if hold and hold.active:
            return {"batch_id": batch_id, "status": "NOT CLEARED", "dispatch_eligible": False,
                    "reason": f"Active quality hold: {hold.reason}", "source": hold.source, "observed_at": iso(hold.observed_at)}
        if batch is None:
            return {"batch_id": batch_id, "status": "UNKNOWN", "dispatch_eligible": False,
                    "reason": "Batch not known to QMS or the hub", "source": None, "observed_at": None}
        if batch.final_inspection == "fail":
            status, reason = "NOT CLEARED", "Final inspection failed"
        elif batch.final_inspection == "pass" and batch.clearance_confirmed and not open_spike:
            status, reason = "CLEARED", "Final inspection passed and QMS clearance confirmed"
        elif open_spike:
            status, reason = "UNKNOWN", "Open rejection spike; clearance not verified"
        else:
            status, reason = "UNKNOWN", "Final inspection or QMS clearance not verified"
        return {"batch_id": batch_id, "status": status, "dispatch_eligible": status == "CLEARED", "reason": reason,
                "source": "QMS (simulated)" if batch.is_simulated else "QMS", "observed_at": iso(batch.qms_observed_at)}

    def all_batches(self, session):
        ids = {row for row, in session.execute(select(Batch.id))}
        ids |= {row for row, in session.execute(select(QualityHold.batch_id))}
        # incoming material (IQC receipts) is not a dispatch batch, so it is not on the clearance list
        ids |= {row for row, in session.execute(select(Inspection.batch_id).where(
            (Inspection.stage.is_(None)) | (Inspection.stage != "IQC")).distinct())}
        return sorted(ids)

    # ------------------------------------------------------------------ inter-agent
    def process_events(self, run_id):
        handled = 0
        with self.hub.db.session() as session:
            ids = bus.claim(session, AGENT)
        for event_id in ids:
            with self.hub.db.session() as session:
                event = session.get(AgentEvent, event_id)
                try:
                    with session.begin_nested():
                        handler = {
                            "maintenance.correlation.completed": self.on_correlation_completed,
                            "machine.abnormal": self.on_machine_abnormal,
                            "machine.down": self.on_machine_abnormal,
                            "maintenance.ticket.closed": self.on_ticket_closed,
                        }.get(event.event_type)
                        if handler:
                            handler(session, run_id, event)
                    bus.finish(event)
                    handled += 1
                except Exception as exc:
                    bus.finish(event, f"{type(exc).__name__}: {exc}")
                    bus.bump(session, AGENT, "failed_tasks")
                    bus.log(session, AGENT, run_id, "event", f"Failed to process {event.event_type}: {exc}",
                            level="error", correlation_id=event.correlation_id)
                bus.wake_after_commit(session)
        return handled

    def on_correlation_completed(self, session, run_id, event):
        spike = session.get(RejectionSpike, event.payload.get("spike_id"))
        if spike is None:
            return
        investigation = session.scalars(select(QualityInvestigation).where(QualityInvestigation.spike_id == spike.id)).first()
        machines = event.payload.get("machines", {})
        investigation.machine_evidence = machines
        investigation.status = "Analyzing"
        abnormal = [a for data in machines.values() for a in data.get("abnormalities", [])]
        bus.log(session, AGENT, run_id, "evidence", f"Received AG-06 evidence for {spike.batch_id}: {len(abnormal)} "
                f"overlapping machine abnormalit{'y' if len(abnormal) == 1 else 'ies'}; analyzing production-time overlap",
                correlation_id=spike.correlation_id)
        window = (event.production_start, event.production_end)
        for item in abnormal:
            abnormality = session.get(MachineAbnormality, item["abnormality_id"])
            if abnormality:
                ensure_incident(self.hub, session, run_id, spike, abnormality, AGENT, window)
        self.hub.queue_job(session, AGENT, "quality_investigation", f"quality_investigation:{spike.id}:{event.event_id}",
                           {"spike_id": spike.id})

    def on_machine_abnormal(self, session, run_id, event):
        payload = event.payload
        batches = payload.get("affected_batches", [])
        bus.log(session, AGENT, run_id, "evidence", f"Received {event.event_type} for {event.machine_id} from AG-06 "
                f"({payload.get('type')}); checking {len(batches)} batch(es) processed in the window",
                correlation_id=event.correlation_id)
        abnormality = session.get(MachineAbnormality, payload.get("abnormality_id"))
        risks = []
        for item in batches:
            batch_id = item["batch_id"]
            inspections = session.scalars(select(Inspection).where(Inspection.batch_id == batch_id)
                                          .order_by(Inspection.inspected_at.desc())).all()
            spike = session.scalars(select(RejectionSpike).where(RejectionSpike.batch_id == batch_id)
                                    .order_by(RejectionSpike.id.desc())).first()
            if spike and abnormality:
                ensure_incident(self.hub, session, run_id, spike, abnormality, AGENT, self.production_window(session, spike))
                continue
            if inspections:
                latest = inspections[0]
                bus.log(session, AGENT, run_id, "inspect", f"{batch_id}: latest rejection {latest.rejection_rate:.1f}% vs "
                        f"baseline {'%.1f%%' % latest.baseline_rate if latest.baseline_rate is not None else 'unavailable'} - "
                        "no spike; no defect link assumed", correlation_id=event.correlation_id)
            else:
                risks.append(batch_id)
        if risks:
            bus.notify(session, ["Quality"], f"Verify batches after {event.machine_id} abnormality",
                       f"{event.machine_id} reported {payload.get('type', '').replace('_', ' ').lower()}. Batches without "
                       f"inspection results yet: {', '.join(risks)}. Recommend additional sampling; a machine abnormality "
                       "does not by itself mean product defects.", source=AGENT,
                       dedupe_key=f"verify:{payload.get('abnormality_id')}", severity="info", ref_type="machine",
                       ref_id=event.machine_id, correlation_id=event.correlation_id, is_simulated=event.is_simulated)
            bus.bump(session, AGENT, "recommendations")
            bus.log(session, AGENT, run_id, "recommend", f"Recommended additional quality verification for "
                    f"{', '.join(risks)} (awaiting inspection results)", correlation_id=event.correlation_id)

    def on_ticket_closed(self, session, run_id, event):
        bus.log(session, AGENT, run_id, "monitor", f"AG-06 reports {event.payload.get('ticket_no')} closed; monitoring "
                f"subsequent inspections on {event.machine_id} to verify quality recovery",
                correlation_id=event.correlation_id)
        incident_id = event.payload.get("incident_id")
        if incident_id:
            incident = session.get(CorrelatedIncident, incident_id)
            from services.incidents import add_evidence
            add_evidence(session, incident, "AG-06", "record", f"ticket-closed:{event.payload.get('ticket_no')}",
                         f"Maintenance ticket {event.payload.get('ticket_no')} closed ({event.payload.get('closed_by')})",
                         utcnow())

    # ------------------------------------------------------------------ investigation jobs
    def investigation_context(self, session, spike):
        investigation = session.scalars(select(QualityInvestigation).where(QualityInvestigation.spike_id == spike.id)).first()
        start = spike.inspected_at - timedelta(days=28)
        history = session.scalars(select(Inspection).where(
            Inspection.product_id == spike.product_id, Inspection.stage == spike.stage,
            Inspection.inspected_at.between(start, spike.inspected_at)).order_by(Inspection.inspected_at)).all()
        evidence = [{"id": f"EV-LOT-{spike.spike_key}", "kind": "inspection",
                     "summary": f"{spike.batch_id}: {spike.rejection_rate:.2f}% rejected, defects {', '.join(spike.defect_codes) or 'none coded'}",
                     "observed_at": iso(spike.inspected_at)},
                    {"id": "EV-BASELINE", "kind": "baseline",
                     "summary": f"4-week baseline {spike.baseline_rate:.2f}% for {spike.product_id} {spike.stage}"
                     if spike.baseline_rate is not None else "No valid 4-week baseline"}]
        machines = investigation.machine_evidence or {}
        for machine_id, data in machines.items():
            if not data.get("machine_known"):
                evidence.append({"id": f"EV-NOMACHINE-{machine_id}", "kind": "gap", "summary": data.get("note", "")})
                continue
            for item in data.get("abnormalities", []):
                evidence.append({"id": item["id"], "kind": "machine_abnormality", "summary": f"{machine_id}: {item['summary']}"})
            for item in data.get("downtime", [])[:5]:
                evidence.append({"id": item["id"], "kind": "downtime", "summary": f"{machine_id}: {item['reason']} at {item['start']}"})
            if data.get("cycle_time"):
                c = data["cycle_time"]
                evidence.append({"id": f"EV-CYC-{machine_id}", "kind": "cycle_time",
                                 "summary": f"{machine_id}: mean {c['mean_s']} s vs standard {c['standard_s']} s"})
            for tag, item in data.get("sensors", {}).items():
                if item.get("available"):
                    evidence.append({"id": f"EV-SEN-{machine_id}-{tag}", "kind": "sensor",
                                     "summary": f"{machine_id} {tag}: {item['min']}–{item['max']} {item['unit']}, "
                                                f"{item['out_of_limit_readings']} reading(s) outside {item['limits']}"})
        previous = session.scalars(select(CapaRecord).where(CapaRecord.product_id == spike.product_id,
                                                            CapaRecord.spike_id != spike.id).order_by(CapaRecord.id.desc()).limit(3)).all()
        for capa in previous:
            evidence.append({"id": f"EV-CAPA-{capa.capa_id}", "kind": "previous_capa",
                             "summary": f"{capa.capa_id} ({capa.status}): {capa.problem[:160]}"})
        hold = self.clearance(session, spike.batch_id)
        evidence.append({"id": f"EV-HOLD-{spike.batch_id}", "kind": "qms_status",
                         "summary": f"{spike.batch_id} clearance {hold['status']}: {hold['reason']}"})
        context = {
            "spike": {"batch": spike.batch_id, "product": spike.product_id, "stage": spike.stage, "machine": spike.machine_id,
                      "rejection_rate_pct": round(spike.rejection_rate, 2), "baseline_pct": spike.baseline_rate,
                      "threshold_pct": spike.threshold_rate, "defects": spike.defect_codes},
            "history_lots": len(history),
            "machine_evidence": machines,
            "notes": "Rates and thresholds above were computed deterministically. Do not recompute them.",
        }
        return investigation, context, evidence

    def rules_investigation(self, session, spike, machines, evidence):
        ids = {item["id"] for item in evidence}
        lot_ref, base_ref = f"EV-LOT-{spike.spike_key}", "EV-BASELINE"
        machine = session.get(Machine, spike.machine_id) if spike.machine_id else None
        batch = session.get(Batch, spike.batch_id)
        upstream = batch.upstream_machine_id if batch else None
        abn_refs = [item["id"] for item in evidence if item["kind"] == "machine_abnormality"]
        def pick(*refs):
            chosen = [r for r in refs if r in ids]
            return chosen or [lot_ref]
        upstream_sensors = [f"EV-SEN-{upstream}-{tag}" for tag in ("temperature", "pressure")] if upstream else []
        out_of_limit_upstream = [item["id"] for item in evidence if item["id"] in upstream_sensors and "0 reading(s)" not in item["summary"]]
        facts = [{"statement": f"Batch {spike.batch_id} rejection rate {spike.rejection_rate:.1f}% "
                               f"({'%.1f×' % (spike.rejection_rate / spike.baseline_rate) if spike.baseline_rate else 'no'} baseline)",
                  "evidence_refs": pick(lot_ref, base_ref)}]
        for ref in abn_refs:
            facts.append({"statement": next(item["summary"] for item in evidence if item["id"] == ref) +
                          " (overlaps the production window)", "evidence_refs": [ref]})
        hypotheses = []
        casting = bool(CASTING_DEFECTS & set(spike.defect_codes))
        if casting:
            hypotheses.append({"rank": 1, "cause": f"Gas or shrinkage porosity formed in the upstream casting process"
                               f"{' at ' + upstream if upstream else ''} (melt hydrogen, degassing, die temperature, vacuum/venting)",
                               "process_stage": "upstream casting", "likelihood": "high" if out_of_limit_upstream else "medium",
                               "rationale": "Porosity and blowholes are solidification defects; they originate in casting.",
                               "evidence_refs": pick(lot_ref, *out_of_limit_upstream),
                               "verification": "Review die temperature/vacuum logs and melt density-index results for the batch; "
                                               "section or X-ray rejected parts."})
            if machine and machine.process == "machining":
                hypotheses.append({"rank": 2, "cause": f"Machining on {machine.id} exposing pre-existing subsurface porosity "
                                   "(changed stock removal, tool path or reference after stoppages)",
                                   "process_stage": "machining", "likelihood": "medium" if abn_refs else "low",
                                   "rationale": "Machining reveals but does not create porosity; stoppages and cycle "
                                                "variation overlap the batch window.",
                                   "evidence_refs": pick(*abn_refs, f"EV-CYC-{machine.id}", lot_ref),
                                   "verification": f"Check {machine.id} program, offsets and stock allowance against the "
                                                   "drawing; measure machined depth on rejected parts."})
            hypotheses.append({"rank": len(hypotheses) + 1, "cause": "Alloy/material batch variation (ingot chemistry, "
                               "returns ratio)", "process_stage": "material", "likelihood": "low",
                               "rationale": "Material condition affects gas porosity; no material evidence supplied.",
                               "evidence_refs": pick(lot_ref), "verification": "Check ingot certificates and returns ratio."})
        else:
            if abn_refs:
                hypotheses.append({"rank": 1, "cause": f"Machine condition on {spike.machine_id} during the batch window",
                                   "process_stage": "machine condition", "likelihood": "medium",
                                   "rationale": "A machine abnormality overlaps the production window (correlation only).",
                                   "evidence_refs": abn_refs[:4], "verification": "Inspect the machine per the maintenance ticket "
                                   "and compare parts made before and after the abnormality."})
            hypotheses.append({"rank": len(hypotheses) + 1, "cause": "Process method or setup change", "process_stage": "method",
                               "likelihood": "medium" if not abn_refs else "low",
                               "rationale": "Setup or program changes commonly shift rejection rates.",
                               "evidence_refs": pick(lot_ref), "verification": "Review setup sheets and program revisions."})
            hypotheses.append({"rank": len(hypotheses) + 1, "cause": "Incoming material variation", "process_stage": "material",
                               "likelihood": "low", "rationale": "No material evidence supplied.",
                               "evidence_refs": pick(lot_ref), "verification": "Check material certificates and IQC results."})
        hypotheses.append({"rank": len(hypotheses) + 1, "cause": "Inspection or measurement method change",
                           "process_stage": "measurement", "likelihood": "low",
                           "rationale": "A gauge or criteria change can inflate rejections.",
                           "evidence_refs": pick(lot_ref), "verification": "Confirm gauge calibration and acceptance criteria."})
        missing = []
        if casting and upstream and not out_of_limit_upstream:
            missing.append(f"Upstream casting parameters for {upstream} linked to the batch")
        if casting:
            missing.append("Melt quality (hydrogen / density index) results for the batch")
            missing.append("X-ray / sectioning results classifying defect origin")
        for machine_id, data in machines.items():
            if data.get("machine_known") and data.get("sensors_not_installed"):
                missing.append(f"{machine_id} sensors not installed: {', '.join(data['sensors_not_installed'])}")
        if not machines:
            missing.append("Machine history (no machine recorded on the lot)")
        return QualityInvestigationOutput(
            summary=(f"{spike.batch_id} exceeded its threshold ({spike.rejection_rate:.1f}% vs "
                     f"{'%.1f%%' % spike.baseline_rate if spike.baseline_rate is not None else 'no'} baseline). "
                     f"{len(abn_refs)} machine abnormalit{'y' if len(abn_refs) == 1 else 'ies'} overlap the batch window. "
                     "Causes below are ranked hypotheses pending verification."),
            observed_facts=facts, hypotheses=hypotheses, missing_information=missing,
            verification_checks=[h["verification"] for h in hypotheses[:5]],
            containment=["Keep the batch on QMS hold; segregate suspect stock", "100% inspection of remaining parts from the batch"],
            corrective_actions=[f"After verification, correct the confirmed contributor (ranked: {hypotheses[0]['cause'][:80]}…)"],
            preventive_actions=["Add the verified parameter to the control plan with reaction limits",
                                "Review PFMEA for the affected process step"],
            verification_plan="Track the next three comparable lots; rejection must return within 1.5× of the 4-week baseline "
                              "with no recurrence of the defect codes.",
        )

    def job_quality_investigation(self, session, payload, run_id, use_rules=False, reason=None):
        spike = session.get(RejectionSpike, payload["spike_id"])
        investigation, context, evidence = self.investigation_context(session, spike)
        machines = investigation.machine_evidence or {}
        fallback = lambda: self.rules_investigation(session, spike, machines, evidence)  # noqa: E731
        provider = self.hub.rules if use_rules else self.hub.llm
        tools = {
            "read_inspection_history": {
                "description": "Read AG-07 inspection lots (rate, baseline, defects) for a product and stage over N days.",
                "input_schema": {"type": "object", "properties": {"product_id": {"type": "string"},
                                 "stage": {"type": "string"}, "days": {"type": "integer"}},
                                 "required": ["product_id"], "additionalProperties": False},
                "run": lambda product_id, stage=None, days=28: self.hub.read_inspection_history(product_id, stage, days)},
            "read_machine_history": {
                "description": "Request machine history from AG-06 (stops, downtime, cycle times, installed sensor "
                               "summaries, tickets, breakdowns) for a machine and ISO window.",
                "input_schema": {"type": "object", "properties": {"machine_id": {"type": "string"},
                                 "start": {"type": "string"}, "end": {"type": "string"}},
                                 "required": ["machine_id", "start", "end"], "additionalProperties": False},
                "run": lambda machine_id, start, end: self.hub.read_machine_history(machine_id, start, end)},
        }
        output, engine = provider.complete("quality spike investigation", QUALITY_SYSTEM_PROMPT, context, evidence,
                                           QualityInvestigationOutput, fallback, tools)
        if reason:
            engine = f"Rules fallback ({reason})"
        investigation.facts = [fact.model_dump() for fact in output.observed_facts]
        investigation.hypotheses = [h.model_dump() for h in output.hypotheses]
        investigation.verification = output.verification_checks
        investigation.missing_information = output.missing_information
        investigation.summary = output.summary
        investigation.engine = engine
        investigation.status = "Report ready - pending human review"
        capa = session.scalars(select(CapaRecord).where(CapaRecord.spike_id == spike.id)).first()
        if capa and capa.status == "Pending Human Review":
            capa.evidence = [{"ref": item["id"], "summary": item["summary"]} for item in evidence]
            capa.potential_root_causes = [{**h.model_dump(), "status": "hypothesis"} for h in output.hypotheses]
            capa.containment = output.containment
            capa.corrective_actions = output.corrective_actions
            capa.preventive_actions = output.preventive_actions
            capa.verification_plan = output.verification_plan
            capa.engine = engine
        bus.log(session, AGENT, run_id, "analysis", f"{engine} produced investigation report for {spike.batch_id}: "
                f"{len(output.hypotheses)} ranked hypotheses, {len(output.missing_information)} missing-information item(s); "
                f"CAPA {capa.capa_id if capa else ''} updated", correlation_id=spike.correlation_id)
        bus.notify(session, ["Quality"], f"Investigation report ready: {spike.batch_id}",
                   output.summary, source=AGENT, dedupe_key=f"investigation:{spike.id}:{engine}", ref_type="spike",
                   ref_id=spike.spike_key, correlation_id=spike.correlation_id, is_simulated=spike.is_simulated)
        return {"spike": spike.spike_key, "engine": engine}

    def job_incident_summary(self, session, payload, run_id, use_rules=False, reason=None):
        incident = session.get(CorrelatedIncident, payload["incident_id"])
        evidence_rows = session.scalars(select(IncidentEvidence).where(IncidentEvidence.incident_id == incident.id)).all()
        evidence = [{"id": row.reference, "kind": row.kind, "source_agent": row.source_agent, "summary": row.summary}
                    for row in evidence_rows]
        fallback = lambda: IncidentSummaryOutput(  # noqa: E731
            summary=f"{incident.incident_no}: {incident.machine_abnormality} on {incident.machine_id} overlaps batch "
                    f"{incident.batch_id} ({incident.rejection_rate:.1f}% rejection). Maintenance ticket and CAPA remain "
                    "separate workflows linked by this incident.",
            relationship_assessment=incident.possible_relationship, caveats=incident.caveats,
            recommended_verification=incident.recommended_verification)
        provider = self.hub.rules if use_rules else self.hub.llm
        output, engine = provider.complete("cross-agent incident summary", QUALITY_SYSTEM_PROMPT,
                                           {"incident": incident.incident_no, "machine": incident.machine_id,
                                            "batch": incident.batch_id}, evidence, IncidentSummaryOutput, fallback)
        incident.summary = output.summary
        caveats = list(dict.fromkeys(incident.caveats + output.caveats))
        incident.caveats = caveats
        incident.recommended_verification = list(dict.fromkeys(incident.recommended_verification + output.recommended_verification))
        bus.log(session, AGENT, run_id, "analysis", f"{reason and 'Rules fallback' or engine} summarized cross-agent "
                f"evidence for {incident.incident_no}", correlation_id=incident.correlation_id)
        return {"incident": incident.incident_no}
