"""Correlated incidents: one shared record linking (not merging) a maintenance ticket and a CAPA.

An incident is created only when evidence supports a temporal overlap between a machine abnormality
and the production window of a batch with a rejection spike. It always states that the relationship
is a correlation awaiting human verification, never a confirmed cause.
"""
from datetime import timedelta

from sqlalchemy import select

from services import bus
from services.db import iso, utcnow
from services.models import (
    CapaRecord, CorrelatedIncident, IncidentEvidence, Machine, MachineAbnormality, MaintenanceTicket, RejectionSpike,
)

CASTING_DEFECTS = {"POROSITY", "BLOWHOLE", "GAS-POROSITY", "SHRINKAGE", "SHRINKAGE-POROSITY", "COLD-SHUT", "MISRUN"}


def casting_caveat(defects, machine):
    if machine and machine.process == "machining" and CASTING_DEFECTS & set(defects):
        names = ", ".join(sorted(CASTING_DEFECTS & set(defects))).lower()
        return (f"{names.capitalize()} are casting defects formed upstream during solidification (melt hydrogen, "
                f"degassing, die temperature, venting/vacuum, shot parameters). Machining on {machine.id} can expose "
                "subsurface porosity but is not a known mechanism for creating it. Do not attribute these defects to "
                f"{machine.id} stoppages without verified evidence; verify the upstream casting process first.")
    return None


def add_evidence(session, incident, source_agent, kind, reference, summary, observed_at=None, data=None):
    exists = session.scalar(select(IncidentEvidence.id).where(IncidentEvidence.incident_id == incident.id,
                                                              IncidentEvidence.reference == reference))
    if exists:
        return False
    session.add(IncidentEvidence(incident_id=incident.id, source_agent=source_agent, kind=kind, reference=reference,
                                 summary=summary, observed_at=observed_at, data=data or {}))
    return True


def ensure_incident(hub, session, run_id, spike: RejectionSpike, abnormality: MachineAbnormality, source_agent,
                    production_window):
    start, end = production_window
    if not (abnormality.window_start <= end and abnormality.window_end >= start):
        return None  # no temporal overlap: not supported by evidence
    machine = session.get(Machine, abnormality.machine_id)
    dedupe = f"incident:{abnormality.machine_id}:{spike.batch_id}"
    incident = session.scalars(select(CorrelatedIncident).where(CorrelatedIncident.dedupe_key == dedupe)).first()
    created = incident is None
    caveat = casting_caveat(spike.defect_codes, machine)
    if created:
        count = session.scalar(select(CorrelatedIncident.id).order_by(CorrelatedIncident.id.desc()).limit(1)) or 0
        overlap_start, overlap_end = max(start, abnormality.window_start), min(end, abnormality.window_end)
        caveats = ["Correlation is not causation: the overlap in time has not been verified as a cause of the defects."]
        if caveat:
            caveats.append(caveat)
        verification = [
            f"Compare rejection rate of {spike.batch_id} parts produced before, during and after the abnormality window.",
            f"Inspect {abnormality.machine_id} per maintenance ticket and record findings in CMMS.",
            "Section or X-ray a sample of rejected parts to classify defect origin (casting vs machining).",
        ]
        if caveat:
            verification.insert(0, "Review upstream casting records (die temperature, vacuum, melt degassing / density "
                                   "index) for the same batch before linking defects to machining.")
        missing = ["Part-level timestamps linking each rejected part to the abnormality window",
                   "Verified maintenance findings (ticket not yet closed)"]
        if caveat:
            missing.append("Upstream casting process parameters and melt quality results for the batch")
        incident = CorrelatedIncident(
            incident_no=f"INC-{utcnow():%y%m}-{count + 1:04d}", dedupe_key=dedupe, correlation_id=spike.correlation_id,
            machine_id=abnormality.machine_id, product_id=spike.product_id, batch_id=spike.batch_id,
            window_start=start, window_end=end, abnormality_id=abnormality.id, spike_id=spike.id,
            machine_abnormality=abnormality.summary, rejection_rate=spike.rejection_rate, baseline_rate=spike.baseline_rate,
            possible_relationship=(
                f"Temporal overlap: {abnormality.abnormality_type.replace('_', ' ').lower()} on {abnormality.machine_id} "
                f"({iso(abnormality.window_start)} – {iso(abnormality.window_end)}) overlaps the production window of "
                f"batch {spike.batch_id} ({iso(start)} – {iso(end)}), overlap {iso(overlap_start)} – {iso(overlap_end)}. "
                f"Rejection rate {spike.rejection_rate:.1f}% vs baseline "
                f"{spike.baseline_rate:.1f}%." if spike.baseline_rate is not None else
                f"Temporal overlap between {abnormality.machine_id} abnormality and batch {spike.batch_id} production."),
            caveats=caveats, missing_information=missing, recommended_verification=verification,
            departments=["Quality", "Maintenance", "Production"], is_simulated=spike.is_simulated)
        session.add(incident)
        session.flush()
        bus.bump(session, "AG-07", "incidents_created")
    else:
        if incident.spike_id is None:
            incident.spike_id = spike.id
    add_evidence(session, incident, "AG-07", "observation", f"spike:{spike.spike_key}",
                 f"Batch {spike.batch_id}: {spike.rejection_rate:.1f}% rejection vs "
                 f"{'%.1f%%' % spike.baseline_rate if spike.baseline_rate is not None else 'no'} 4-week baseline; defects "
                 f"{', '.join(spike.defect_codes) or 'not coded'}", spike.inspected_at,
                 {"triggers": spike.triggers, "stage": spike.stage})
    add_evidence(session, incident, "AG-06", "observation", f"abnormality:{abnormality.id}",
                 f"{abnormality.machine_id}: {abnormality.summary}", abnormality.window_end, abnormality.evidence)
    for ticket in session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.machine_id == abnormality.machine_id,
                                                                  MaintenanceTicket.created_at >= abnormality.window_start - timedelta(hours=4))).all():
        if ticket.incident_id is None:
            ticket.incident_id = incident.id
        add_evidence(session, incident, "AG-06", "record", f"ticket:{ticket.ticket_no}",
                     f"Maintenance ticket {ticket.ticket_no} ({ticket.status})", ticket.created_at)
    capa = session.scalars(select(CapaRecord).where(CapaRecord.spike_id == spike.id)).first()
    if capa and capa.incident_id is None:
        capa.incident_id = incident.id
        add_evidence(session, incident, "AG-07", "record", f"capa:{capa.capa_id}", f"CAPA draft {capa.capa_id} ({capa.status})",
                     capa.created_at)
    if created:
        bus.log(session, "AG-07", run_id, "incident", f"Both agents exchanged evidence; correlated incident "
                f"{incident.incident_no} created for {abnormality.machine_id} / {spike.batch_id} (pending human review)",
                correlation_id=spike.correlation_id, incident=incident.incident_no)
        bus.publish(session, "incident.created", source_agent, dedupe_key=f"incident-created:{incident.incident_no}",
                    correlation_id=spike.correlation_id, machine_id=abnormality.machine_id, batch_id=spike.batch_id,
                    product_id=spike.product_id, window=(start, end),
                    payload={"incident_no": incident.incident_no, "abnormality_id": abnormality.id, "spike": spike.spike_key},
                    evidence_refs=[f"spike:{spike.spike_key}", f"abnormality:{abnormality.id}"], is_simulated=spike.is_simulated)
        bus.notify(session, ["Quality", "Maintenance", "Production", "Master"],
                   f"Correlated incident {incident.incident_no}: {abnormality.machine_id} / {spike.batch_id}",
                   f"Machine abnormality and rejection spike overlap in time. Proposed correlation awaits human review; "
                   "causation is not confirmed.", source="AG-07", dedupe_key=f"incident:{incident.incident_no}",
                   severity="warning", ref_type="incident", ref_id=incident.incident_no,
                   correlation_id=spike.correlation_id, is_simulated=spike.is_simulated)
        hub.queue_job(session, "AG-07", "incident_summary", f"incident_summary:{incident.id}", {"incident_id": incident.id})
    return incident
