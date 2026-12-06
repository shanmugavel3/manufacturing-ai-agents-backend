from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
from itertools import accumulate
import json
from threading import Lock
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import httpx

from services.quality.analysis import breakdown, defect_trends, hypotheses, inspection_plan, production_evidence, quantities
from services.quality.ai import LocalAnalyst
from services.quality.automation import audit
from services.quality.complaints import extract_complaint
from services.quality.models import Complaint, InspectionLot
from services.quality.store import Conflict, Store, row, timestamp, utc_now


def event_id(*parts):
    key = json.dumps(parts, separators=(",", ":")).encode()
    return sha256(key).hexdigest()[:32]


def source_payload(record, *optional):
    payload = row(record)
    for field in optional:
        if not payload[field]:
            payload.pop(field)
    return payload


class QualityService:
    def __init__(self, path, gateway, thresholds, *, demo, zone="UTC", public_url="http://localhost:5173",
                 max_status_age=900, clock=utc_now, analyst=None):
        self.store = Store(path)
        self.gateway = gateway
        self.thresholds = thresholds
        self.demo = demo
        self.zone = ZoneInfo(zone)
        self.public_url = public_url.rstrip("/")
        self.max_status_age = max_status_age
        self.clock = clock
        self.analyst = analyst or LocalAnalyst()
        self.job_lock = Lock()
        self.delivery_lock = Lock()

    def intake_lots(self, lots, source):
        with self.store.connect(write=True) as db:
            if source == "QMS API":
                self._register_products(db, {lot.product for lot in lots}, self.clock())
            return self._lots(db, lots, source)

    def _register_products(self, db, products, now):
        for product in sorted(products):
            if not self.store.get(db, "product", product):
                self.store.put(db, "product", product, now, {"product": product})

    def _lots(self, db, lots, source):
        inserted = []
        updated = 0
        changed_since = []
        for lot in lots:
            payload = source_payload(lot, "defect_category", "severity")
            # Accepted is derivable and validated, so omitted and explicit values deduplicate.
            payload.pop("accepted")
            existing = self.store.get(db, "lot", lot.source_id)
            if existing and lot.source_timestamp > datetime.fromisoformat(existing["source_timestamp"]):
                if any(existing[field] != payload[field] for field in ("product", "batch", "stage")):
                    raise Conflict("Inspection revision changes the lot identity")
                self.store.put(db, "lot_revision", event_id(lot.source_id, existing["source_timestamp"]),
                               existing["source_timestamp"], existing)
            if self.store.put(db, "lot", lot.source_id, lot.source_timestamp, payload, current=True):
                self.store.put(db, "lot_origin", lot.source_id, lot.source_timestamp, {"source": source}, current=True)
                inserted.append(lot)
                audit(self, db, "inspection_revised" if existing else "inspection_validated", lot.source_id, source=source)
                if existing:
                    changed_since.append(datetime.fromisoformat(existing["source_timestamp"]))
                    updated += 1
        if not inserted:
            return {"inserted": 0, "duplicates": len(lots), "spikes": []}

        # New history can change the assessment of a previously received lot.
        now = self.clock()
        start = min([lot.source_timestamp for lot in inserted] + changed_since)
        end = max(lot.source_timestamp for lot in inserted) + timedelta(days=28)
        source_rows = self.store.records(db, "lot", start - timedelta(days=28), end + timedelta(microseconds=1))
        affected = {(lot.product, lot.stage) for lot in inserted}
        comparable = {key: [] for key in affected}
        for record in source_rows:
            key = (record["product"], record["stage"])
            if key in comparable:
                comparable[key].append(record)
        maintenance = self.store.records(db, "maintenance")
        materials = self.store.records(db, "material")
        spikes = []
        for records in comparable.values():
            times = [datetime.fromisoformat(record["source_timestamp"]) for record in records]
            inspected = list(accumulate((record["inspected"] for record in records), initial=0))
            rejected = list(accumulate((record["rejected"] for record in records), initial=0))
            for index in range(bisect_left(times, start), len(records)):
                record = records[index]
                lot_time = times[index]
                oldest = bisect_left(times, lot_time - timedelta(days=28))
                previous = bisect_left(times, lot_time, hi=index)
                inspected_count = inspected[previous] - inspected[oldest]
                rejected_count = rejected[previous] - rejected[oldest]
                base = {
                    "lots": previous - oldest, "inspected": inspected_count, "rejected": rejected_count,
                    "rejection_pct": 100 * rejected_count / inspected_count if inspected_count else None,
                }
                assessment = self.thresholds.assess(record, base)
                source_id = record["source_id"]
                assessment["classification"] = (
                    "Abnormal rejection spike" if assessment["triggers"] else
                    "Insufficient baseline data" if base["rejection_pct"] in (None, 0) and self.thresholds.absolute_pct is None
                    else "Normal"
                )
                assessment["missing_information"] = [
                    field for field in ("machine", "shift", "stage") if not record.get(field)
                ] + (["defect_codes"] if record["rejected"] and not record["defect_codes"] else [])
                if self.store.put(db, "assessment", source_id, lot_time,
                                  {**assessment, "lot_id": source_id}, derived=True):
                    audit(self, db, "inspection_assessed", source_id, classification=assessment["classification"],
                          rate_pct=assessment["rate_pct"], baseline_pct=base["rejection_pct"])
                if assessment["triggers"] and not self.store.get(db, "spike", source_id):
                    lot = InspectionLot.model_validate(record)
                    self._record_spike(db, lot, assessment, records[oldest:previous], maintenance, materials, now)
                    spikes.append(source_id)
        return {"inserted": len(inserted) - updated, "duplicates": len(lots) - len(inserted), "spikes": sorted(spikes),
                **({"updated": updated} if updated else {})}

    def _record_spike(self, db, lot, assessment, history, maintenance, materials, now):
        draft_id = f"CAPA-{event_id('spike', lot.source_id)}"
        factors, evidence = hypotheses(lot, history, maintenance, materials)
        spike = {**assessment, "lot": row(lot), "draft_id": draft_id,
                 "hypotheses": factors, "evidence": evidence, "detected_at": timestamp(now),
                 "recommendation": "Sample additional units from the affected batch and shift, "
                 "repeat the failed checks with verified equipment, and compare the results with an unaffected batch."}
        self.store.put(db, "spike", lot.source_id, lot.source_timestamp, spike)
        audit(self, db, "spike_detected", lot.source_id, rate_pct=assessment["rate_pct"])
        self.store.put(db, "draft", draft_id, now, {
            "id": draft_id, "lot_id": lot.source_id, "batch": lot.batch,
            "created_at": timestamp(now), "recommended_action": spike["recommendation"],
            "hypotheses": factors,
        })
        audit(self, db, "capa_draft_created", draft_id, batch=lot.batch)
        observed = self.store.get(db, "batch", lot.batch)
        alert = self.alert_view(db, spike, observed if observed and observed["held"] else None)
        self._notify(db, "spike", lot.source_id, ("quality", "production", "master"), alert, now)

    def _notify(self, db, event, key, recipients, payload, now):
        for recipient in recipients:
            notification_id = event_id(event, recipient, key)
            if self.store.enqueue(db, notification_id, recipient, event, payload, now):
                audit(self, db, "notification_queued", notification_id, recipient=recipient, event=event)

    def queue_message(self, db, message):
        key = event_id(message.channel, message.source_id)
        self.store.put(db, "complaint_message", key, message.source_timestamp, row(message))
        return key

    def intake_message(self, message):
        with self.store.connect(write=True) as db:
            return self.queue_message(db, message)

    def classify_message(self, key, message):
        result = self.analyst.classify(message)
        source_text = (message["subject"] + " " + message["description"]).casefold()
        extracted = {field: value for field, value in result.model_dump(exclude={"category"}).items()
                     if value and value.casefold() in source_text}
        if "complaint_date" in extracted:
            try:
                date.fromisoformat(extracted["complaint_date"])
            except ValueError:
                extracted.pop("complaint_date")
        with self.store.connect(write=True) as db:
            if self.store.get(db, "complaint_classification", key):
                return
            now = self.clock()
            ticket_id = None
            if result.category != "Non-quality":
                entry = Complaint.model_validate({
                    **message, **extracted, "classification": result.category,
                    "classified_at": now,
                })
                existing = self.store.get(db, "ticket", f"QT-{key}")
                ticket_id = (existing or self._complaint(db, entry))["id"]
            self.store.put(db, "complaint_classification", key, now, {
                "classification": result.category, "ticket_id": ticket_id, "processed_at": timestamp(now),
            })
            audit(self, db, "complaint_classified", ticket_id or key, classification=result.category)

    def complete_investigation(self, key, spike):
        with self.store.connect() as db:
            observed = self.store.get(db, "batch", spike["lot"]["batch"])
            alert = self.alert_view(db, spike, observed)
            complaints = self.related_complaints(db, alert["lot"])
        evidence, positions = [], {}

        def cite(item):
            key = (item["source"], item["source_id"])
            if key not in positions:
                evidence.append(item)
                positions[key] = len(evidence)
            return positions[key]

        existing = [{"hypothesis": factor["hypothesis"], "citations": [cite(item) for item in factor["evidence"][:8]]}
                    for factor in alert["hypotheses"][:6]]
        for field in ("historical_rejections", "production", "machine_readings", "past_capa"):
            for item in alert["evidence"].get(field, [])[-10:]:
                cite(item)
        for item in complaints:
            cite(item)
        output = self.analyst.investigate({
            "lot": alert["lot"], "rejection_pct": alert["rate_pct"], "baseline_pct": alert["baseline"]["rejection_pct"],
            "missing_information": alert["missing_information"], "evidence": [
                {"citation": i, **item} for i, item in enumerate(evidence, start=1)
            ], "existing_hypotheses": existing, "recommended_checks": alert["recommended_inspections"],
        })
        findings = []
        for finding in output.hypotheses:
            if any(not 1 <= ref <= len(evidence) for ref in finding.citations):
                raise ValueError("Investigation references unknown evidence")
            findings.append({"hypothesis": finding.hypothesis,
                             "evidence": [evidence[ref - 1] for ref in dict.fromkeys(finding.citations)]})
        now = self.clock()
        result = {
            **output.model_dump(exclude={"hypotheses"}), "hypotheses": findings, "observations": evidence,
            "completed_at": timestamp(now), "engine": self.analyst.name,
            "proposed_completion_date": (now.astimezone(self.zone).date() + timedelta(days=output.proposed_completion_days)).isoformat(),
        }
        with self.store.connect(write=True) as db:
            if self.store.get(db, "investigation", key):
                return
            self.store.put(db, "investigation", key, now, result)
            audit(self, db, "investigation_completed", key, engine=self.analyst.name)
            for recipient in ("quality", "production", "master"):
                notification_id = event_id("spike", recipient, key)
                pending = db.execute("SELECT payload FROM outbox WHERE id=? AND delivered_at IS NULL", (notification_id,)).fetchone()
                delivery = self.store.get(db, "delivery", notification_id)
                if pending and (not delivery or delivery["status"] == "Failed"):
                    message = json.loads(pending["payload"])
                    message["data"]["investigation_completed"] = True
                    message["data"]["verification_checks"] = result["verification"]
                    if recipient == "quality":
                        message["data"]["investigation"] = result
                    db.execute("UPDATE outbox SET payload=? WHERE id=?", (json.dumps(message), notification_id))

    def related_complaints(self, db, lot):
        matches = []
        for ticket in self.store.records(db, "ticket"):
            record = ticket["complaint"]
            if record.get("batch") == lot["batch"]:
                matches.append({"source": "Complaint register", "source_id": ticket["id"],
                                "source_timestamp": record["source_timestamp"],
                                "detail": "Complaint ticket matched the investigation batch."})
        return matches[-10:]

    def _complaint(self, db, complaint):
        complaint = extract_complaint(complaint)
        now = self.clock()
        if complaint.classified_at > now:
            raise ValueError("Complaint classification is in the future")
        ticket_id = f"QT-{event_id(complaint.channel, complaint.source_id)}"
        payload = source_payload(complaint, "batch", "customer_name", "customer_contact", "complaint_date",
                                 "defect_description")
        existing = self.store.get(db, "ticket", ticket_id)
        if existing:
            if existing["complaint"] != payload:
                raise Conflict(f"Conflicting complaint record for {complaint.source_id}")
            self._notify_complaint(db, existing, now)
            return existing
        known_product = bool(complaint.product and self.store.get(db, "product", complaint.product))
        ticket = {
            "id": ticket_id, "complaint": payload, "status": "open",
            "product": complaint.product if known_product else None, "needs_product_match": not known_product,
            "created_at": timestamp(now),
            "classification_to_ticket_seconds": (now - complaint.classified_at).total_seconds(),
            "sales_link": f"{self.public_url}/?{urlencode({'ticket': ticket_id})}",
        }
        self.store.put(db, "ticket", ticket_id, complaint.classified_at, ticket)
        self._notify_complaint(db, ticket, now)
        return ticket

    def _notify_complaint(self, db, ticket, now):
        status = self.sales_view(db, ticket)
        if status["batch"]:
            qms = self.store.get(db, "batch", status["batch"])
            decision = self.dispatch(status["batch"], qms if qms and qms["held"] else None)
            status.update(dispatch_status=decision["status"], atp_eligible=decision["atp_eligible"])
        self._notify(db, "complaint_ticket", ticket["id"], ("quality", "sales"), status, now)

    def intake_complaint(self, complaint):
        with self.store.connect(write=True) as db:
            return self.sales_view(db, self._complaint(db, complaint))

    def sales_view(self, db, ticket):
        status = self.store.get(db, "complaint_status", ticket["id"])
        product = ticket["product"]
        if status and status["product"] and self.store.get(db, "product", status["product"]):
            product = status["product"]
        batch = (status or {}).get("batch") or ticket["complaint"].get("batch")
        batch_products = {
            item[0] for item in db.execute(
                "SELECT DISTINCT json_extract(payload,'$.product') FROM records "
                "WHERE kind='lot' AND json_extract(payload,'$.batch')=?", (batch,)
            )
        } if batch else set()
        batch_matched = bool(batch and (batch_products or self.store.get(db, "batch", batch))
                             and (not product or not batch_products or product in batch_products))
        return {
            "id": ticket["id"], "status": status["status"] if status else ticket["status"],
            "product": product, "needs_product_match": not product, "batch": batch if batch_matched else None,
            "needs_batch_match": not batch_matched,
            "created_at": ticket["created_at"], "updated_at": status["source_timestamp"] if status else ticket["created_at"],
            "sales_link": ticket["sales_link"],
        }

    def complaint_detail(self, db, ticket):
        record = ticket["complaint"]
        sales = self.sales_view(db, ticket)
        missing = [field for field in ("customer_name", "customer_contact", "complaint_date", "defect_description")
                   if not record.get(field)]
        missing.extend(field for field in ("batch", "product") if sales[f"needs_{field}_match"])
        related = [
            {"batch": spike["lot"]["batch"], "alert_id": f"QT-ALERT-{event_id(spike['lot']['source_id'])}",
             "lot_id": spike["lot"]["source_id"], "draft_id": spike["draft_id"]}
            for spike in self.store.records(db, "spike")
            if sales["batch"] and sales["batch"] == spike["lot"]["batch"]
        ]
        related_capa = [item["draft_id"] for item in self.store.records(db, "capa_status")
                        if sales["batch"] and sales["batch"] == item.get("batch")]
        return {**sales, "source": record, "missing_information": missing, "related_spikes": related,
                "related_capa": sorted(set(related_capa) | {item["draft_id"] for item in related}),
                "classification_to_ticket_seconds": ticket["classification_to_ticket_seconds"]}

    def sync(self, snapshot):
        now = self.clock()
        with self.store.connect(write=True) as db:
            for rejected in snapshot._rejected_lots:
                key = event_id(rejected["reference"], rejected["fields"])
                if not self.store.get(db, "rejected_source", key):
                    self.store.put(db, "rejected_source", key, now, rejected)
                    audit(self, db, "invalid_source_record", rejected["reference"], fields=rejected["fields"])
            for kind, records in (("maintenance", snapshot.maintenance), ("material", snapshot.materials),
                                  ("production", snapshot.production), ("machine_reading", snapshot.machine_readings)):
                for record in records:
                    self.store.put(db, kind, record.source_id, record.source_timestamp, row(record))
            self._register_products(db, set(snapshot.products) | {lot.product for lot in snapshot.lots}, now)
            for kind, key_field, records in (
                ("batch", "batch", snapshot.batches), ("order", "order", snapshot.orders),
                ("receipt", "receipt", snapshot.receipts), ("capa_status", "draft_id", snapshot.capa),
                ("complaint_status", "ticket_id", snapshot.complaint_status),
            ):
                for record in sorted(records, key=lambda value: value.source_timestamp):
                    key = getattr(record, key_field)
                    optional = {
                        "capa_status": ("owner", "product", "batch", "defect_codes", "actions"),
                        "complaint_status": ("batch",),
                    }
                    self._record_status(db, kind, key, source_payload(record, *optional.get(kind, ())), now)
            result = self._lots(db, snapshot.lots, "QMS")
            for complaint in snapshot.complaints:
                self._complaint(db, complaint)
            for message in snapshot.complaint_messages:
                self.queue_message(db, message)
            for receipt in sorted(snapshot.delivery_receipts, key=lambda item: item.source_timestamp):
                entry = db.execute("SELECT delivered_at FROM outbox WHERE id=?", (receipt.notification_id,)).fetchone()
                if not entry or entry["delivered_at"]:
                    continue
                prior = self.store.get(db, "delivery", receipt.notification_id) or {}
                previous_receipt = prior.get("receipt_timestamp")
                if previous_receipt and timestamp(receipt.source_timestamp) <= previous_receipt:
                    continue
                self.store.put(db, "delivery", receipt.notification_id, now, {
                    "status": receipt.status, "attempts": prior.get("attempts", 0),
                    "updated_at": timestamp(now), "receipt_source": receipt.source_id,
                    "receipt_timestamp": timestamp(receipt.source_timestamp),
                }, derived=True)
                if receipt.status == "Delivered":
                    db.execute("UPDATE outbox SET delivered_at=? WHERE id=?",
                               (timestamp(receipt.source_timestamp), receipt.notification_id))
                audit(self, db, "notification_receipt", receipt.notification_id, status=receipt.status)
            return {**result, **({"invalid_lots": len(snapshot._rejected_lots)} if snapshot._rejected_lots else {})}

    def _record_status(self, db, kind, key, payload, now):
        if kind == "capa_status" and not payload.get("finding_confirmed"):
            payload = {field: value for field, value in payload.items() if field != "finding_confirmed"}
        before = self.store.get(db, kind, key) if kind == "batch" else None
        at = payload["source_timestamp"]
        updated = self.store.put(db, kind, key, at, payload, current=True)
        if updated and kind == "batch" and (
            (payload["held"] is True and (before is None or before["held"] is not True))
            or (before and before["held"] is True and payload["held"] is not True)
        ):
            self._notify(db, "hold_update", event_id(key, timestamp(at)),
                         ("quality", "production", "master"), payload, now)
        if updated and kind == "batch" and before and any(
            before[field] != payload[field] for field in ("held", "final_inspection", "clearance_confirmed")
        ):
            for ticket in self.store.records(db, "ticket"):
                sales = self.sales_view(db, ticket)
                if sales["batch"] == key:
                    decision = self.dispatch(key, payload)
                    self._notify(db, "complaint_clearance", event_id(ticket["id"], timestamp(at)), ("sales",), {
                        "id": ticket["id"], "batch": key, "status": sales["status"], "dispatch_status": decision["status"],
                        "atp_eligible": decision["atp_eligible"], "sales_link": sales["sales_link"],
                    }, now)

    def _fresh(self, event):
        if not event:
            return False
        if self.demo:
            return True
        observed = datetime.fromisoformat(event["source_timestamp"]).astimezone(timezone.utc)
        age = (self.clock() - observed).total_seconds()
        return 0 <= age <= self.max_status_age

    def dispatch(self, batch, status):
        clear = False
        decision = "UNKNOWN"
        if status is None:
            reason = "No current QMS record for this batch"
        elif status["held"] is True:
            decision = "NOT CLEARED"
            reason = f"QMS quality hold: {status['reason']}"
        elif not self._fresh(status):
            reason = "QMS batch status is stale or future-dated"
        elif status["held"] is not False:
            reason = "QMS hold status is unconfirmed"
        elif status["final_inspection"] != "pass":
            decision = "NOT CLEARED"
            reason = f"QMS final inspection is {status['final_inspection']}"
        elif not status["clearance_confirmed"]:
            reason = "QMS clearance confirmation is missing"
        else:
            clear = True
            decision = "CLEARED"
            reason = status["reason"]
        return {"batch": batch, "clear": clear, "status": decision, "verification_required": decision == "UNKNOWN",
                "atp_eligible": clear, "reason": reason,
                "source_timestamp": status["source_timestamp"] if status else None,
                "source_id": status["source_id"] if status else None}

    def receipt(self, receipt, status):
        available = bool(
            status and self._fresh(status) and status["incoming_inspection"] == "pass" and status["grn_confirmed"]
        )
        reason = "No current QMS incoming inspection record"
        if status:
            if not self._fresh(status):
                reason = "QMS incoming inspection status is stale or future-dated"
            elif status["incoming_inspection"] != "pass":
                reason = f"IQC {status['incoming_inspection']}: {status['reason']}"
            elif not status["grn_confirmed"]:
                reason = "QMS GRN confirmation is missing"
            else:
                reason = status["reason"]
        return {"receipt": receipt, "grn_available": available, "reason": reason,
                "material_batch": status["material_batch"] if status else None,
                "source_timestamp": status["source_timestamp"] if status else None,
                "source_id": status["source_id"] if status else None}

    def source_status(self, snapshot=None):
        """Return a current authoritative view. Failed reads do not enable clearance."""
        try:
            snapshot = snapshot if snapshot is not None else self.gateway.snapshot()
        except (httpx.HTTPError, ValueError):
            return None
        groups = {}
        with self.store.connect(write=True) as db:
            for kind, field in (("batches", "batch"), ("orders", "order"), ("receipts", "receipt")):
                current = {}
                for record in sorted(getattr(snapshot, kind), key=lambda item: item.source_timestamp):
                    key = getattr(record, field)
                    payload = row(record)
                    previous = current.get(key)
                    if previous and timestamp(previous["source_timestamp"]) == timestamp(record.source_timestamp):
                        if previous != payload:
                            return None
                    current[key] = payload
                for key, status in current.items():
                    stored = self.store.get(db, field, key)
                    if stored and timestamp(stored["source_timestamp"]) >= timestamp(status["source_timestamp"]):
                        if stored != status:
                            return None
                groups[kind] = current
            now = self.clock()
            for kind, field in (("batches", "batch"), ("orders", "order"), ("receipts", "receipt")):
                for key, status in groups[kind].items():
                    self._record_status(db, field, key, status, now)
        return groups

    def clearance(self, batch=None, order=None):
        source = self.source_status()
        if batch:
            decision = self.dispatch(batch, source["batches"].get(batch) if source else None)
            if source is None:
                decision["reason"] = "QMS status unavailable or inconsistent"
            return decision
        current = source["orders"].get(order) if source else None
        results = [self.dispatch(key, source["batches"].get(key)) for key in sorted(set(current["batches"]))] if current else []
        clear = self._fresh(current) and bool(results) and all(result["clear"] for result in results)
        if source is None:
            reason = "QMS status unavailable or inconsistent"
        elif not current or not self._fresh(current):
            reason = "No current QMS batch mapping for this order"
        else:
            reason = "All order batches have confirmed clearance" if clear else "At least one batch lacks confirmed clearance"
        decision = "UNKNOWN"
        if clear:
            decision = "CLEARED"
        elif self._fresh(current) and any(item["status"] == "NOT CLEARED" for item in results):
            decision = "NOT CLEARED"
        return {"order": order, "clear": clear, "status": decision, "verification_required": decision == "UNKNOWN",
                "atp_eligible": clear, "reason": reason, "batches": results,
                "source_timestamp": current["source_timestamp"] if current else None,
                "source_id": current["source_id"] if current else None}

    def capa_view(self, db, draft):
        status = self.store.get(db, "capa_status", draft["id"])
        finding = status["finding"] if status else None
        confirmed = bool(status and status["status"] == "closed" and status.get("finding_confirmed"))
        lot = self.store.get(db, "lot", draft.get("lot_id")) or {}
        record = status or {}
        today = self.clock().astimezone(self.zone).date()
        actions = [
            {**action, "overdue": bool(action["status"] != "completed" and action["due_date"]
                                      and date.fromisoformat(action["due_date"]) < today)}
            for action in record.get("actions", [])
        ]
        product = lot.get("product") or record.get("product")
        defects = lot.get("defect_codes") or record.get("defect_codes", [])
        implemented = [timestamp(action["implemented_at"]) for action in actions if action["implemented_at"]]
        recurring = []
        if implemented and product and defects:
            last_implementation = max(implemented)
            recurring = [
                {key: candidate[key] for key in ("source_id", "source_timestamp", "batch", "defect_codes", "rejected")}
                for candidate in self.store.records(db, "lot", last_implementation, self.clock() + timedelta(microseconds=1))
                if timestamp(candidate["source_timestamp"]) > last_implementation and candidate["product"] == product
                and set(defects) & set(candidate["defect_codes"])
            ]
        actions_open = sum(action["status"] != "completed" for action in actions)
        batch = draft.get("batch") or record.get("batch")
        due = record.get("due_date")
        spike = self.store.get(db, "spike", draft.get("lot_id")) or {}
        investigation = self.store.get(db, "investigation", draft.get("lot_id"))
        factors, extra_evidence = [], {}
        if lot:
            factors, extra_evidence = production_evidence(
                InspectionLot.model_validate(lot),
                *(self.store.records(db, kind) for kind in ("production", "machine_reading", "capa_status")),
            )
        return {
            **draft, "status": status["status"] if status else "draft",
            "product": product, "batch": batch, "defect_codes": defects, "severity": lot.get("severity"),
            "due_date": due, "due_date_missing": not due,
            "owner": record.get("owner"), "actions": actions, "pending_actions": actions_open,
            "overdue": bool(status and status["status"] != "closed" and due and date.fromisoformat(due) < today),
            "recurrence_after_implementation": recurring,
            "problem_description": (
                f"{lot['rejected']} of {lot['inspected']} units rejected in {lot['stage'] or 'an unspecified stage'}."
                if lot else None
            ),
            "recommended_containment": " ".join(investigation["containment"]) if investigation else "Ask Quality to segregate suspect stock and review traceability.",
            "proposed_corrective_action": investigation["corrective_action"] if investigation else "Verify the contributing hypotheses and address the condition supported by repeat checks.",
            "proposed_preventive_action": investigation["preventive_action"] if investigation else "Review process controls and recurrence monitoring after Quality approval.",
            "responsible_department": "Quality and Production",
            "hypotheses": [*draft.get("hypotheses", []), *factors],
            "supporting_evidence": {**spike.get("evidence", {}), **extra_evidence},
            "verification_requirements": investigation["verification"] if investigation else inspection_plan(lot),
            "proposed_completion_date": investigation["proposed_completion_date"] if investigation and not status else None,
            "effectiveness_plan": investigation["effectiveness_plan"] if investigation else None,
            "review_status": "Pending Human Review" if not status else "Tracked in QMS",
            "human_approval_required": not status,
            "confirmed_finding": finding if confirmed else None,
            "qms_hypothesis": finding if not confirmed else None,
            "closed_at": status["closed_at"] if status else None,
            "qms_source_id": status["source_id"] if status else None,
            "qms_source_timestamp": status["source_timestamp"] if status else None,
        }

    def alert_view(self, db, spike, batch_status, sources=None):
        lot = InspectionLot.model_validate(spike["lot"])
        if sources is None:
            sources = tuple(self.store.records(db, kind) for kind in ("production", "machine_reading", "capa_status"))
        extra_factors, extra_evidence = production_evidence(lot, *sources)
        baseline = spike["baseline"]
        baseline_rate = baseline["rejection_pct"]
        magnitude = spike["rate_pct"] / baseline_rate if baseline_rate else None
        capa = self.store.get(db, "capa_status", spike["draft_id"])
        origin = self.store.get(db, "lot_origin", lot.source_id)
        missing = [field for field in ("machine", "shift", "stage", "material_batch", "severity") if not getattr(lot, field)]
        if baseline["state"] != "available":
            missing.append(f"relative_baseline_{baseline['state']}")
        missing.extend(key for key in ("production", "machine_readings", "past_capa") if not extra_evidence[key])
        evidence = {**spike["evidence"], **extra_evidence}
        hold = self.dispatch(lot.batch, batch_status)
        if hold["status"] == "UNKNOWN":
            missing.append("confirmed_quality_clearance")
        lot_data = {**row(lot), "accepted": lot.inspected - lot.rejected}
        return {
            **spike, "alert_id": f"QT-ALERT-{event_id(lot.source_id)}",
            "lot": lot_data, "deviation_pp": spike.get("deviation_pp", (
                spike["rate_pct"] - baseline["rejection_pct"] if baseline["rejection_pct"] is not None else None
            )),
            "spike_status": "detected", "major_defects": lot.defect_codes,
            "severity": lot.severity, "severity_assessment": lot.severity or ("critical" if magnitude and magnitude >= 4 else "major"),
            "severity_source": "Inspection lot" if lot.severity else "Configured spike rules",
            "spike_magnitude": magnitude, "relative_threshold_pct": baseline_rate * spike["thresholds"]["multiplier"] if baseline_rate else None,
            "missing_information": missing,
            "hypotheses": [*spike["hypotheses"], *extra_factors], "evidence": evidence,
            "recommended_inspections": inspection_plan(lot_data),
            "recommended_corrective_actions": [
                "Ask Quality to segregate suspect stock and verify batch traceability.",
                "Review repeat inspection results with Production before proposing a process correction.",
            ],
            "responsible_department": "Quality and Production",
            "capa_status": capa["status"] if capa else "draft",
            "ai_investigation": self.store.get(db, "investigation", lot.source_id),
            "quality_hold_status": hold, "human_approval_required": True,
            "data_sources": sorted({
                origin["source"] if origin else "Inspection lot",
                *(name for key, name in (
                    ("historical_rejections", "Inspection history"), ("overlapping_maintenance", "Maintenance"),
                    ("material_history", "Inventory / Procurement"), ("production", "Production / MES"),
                    ("machine_readings", "Machine monitoring"), ("past_capa", "Historical QMS CAPA"),
                ) if evidence.get(key)),
                *({"Current QMS clearance"} if batch_status else set()),
            }),
        }

    def day_window(self, day):
        start = datetime.combine(day, time.min, tzinfo=self.zone)
        end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=self.zone)
        return start, end

    def report(self, day: date, snapshot=None):
        start, end = self.day_window(day)
        source = self.source_status(snapshot)
        with self.store.connect() as db:
            lots = self.store.records(db, "lot", start, end)
            trend_lots = self.store.records(db, "lot", start - timedelta(days=27), end)
            by_day = defaultdict(list)
            for lot in trend_lots:
                local_day = datetime.fromisoformat(lot["source_timestamp"]).astimezone(self.zone).date()
                by_day[local_day].append(lot)
            complaints = [self.sales_view(db, item) for item in self.store.records(db, "ticket", start, end)]
            sources = tuple(self.store.records(db, kind) for kind in ("production", "machine_reading", "capa_status"))
            spikes = [
                self.alert_view(db, spike, source["batches"].get(spike["lot"]["batch"]) if source else None, sources)
                for spike in self.store.records(db, "spike", start, end)
            ]
            capas = [self.capa_view(db, draft) for draft in self.store.records(db, "draft")]
            linked = {capa["id"] for capa in capas}
            capas.extend(self.capa_view(db, {"id": status["draft_id"]})
                         for status in sources[2] if status["draft_id"] not in linked)
            latest = db.execute("SELECT ts FROM records WHERE kind='lot' ORDER BY ts DESC LIMIT 1").fetchone()
            dispatch = [
                self.dispatch(item["batch"], source["batches"].get(item["batch"]) if source else None)
                for item in self.store.records(db, "batch")
            ]
            receipts = [
                self.receipt(item["receipt"], source["receipts"].get(item["receipt"]) if source else None)
                for item in self.store.records(db, "receipt")
            ]
            return {
                "demo": self.demo, "date": day.isoformat(), "timezone": str(self.zone),
                "generated_at": timestamp(self.clock()), "latest_lot_date": (
                    datetime.fromisoformat(latest["ts"]).astimezone(self.zone).date().isoformat() if latest else None
                ),
                "totals": quantities(lots), "lots": [
                    {**lot, "rejection_pct": 100 * lot["rejected"] / lot["inspected"],
                     "accepted": lot["inspected"] - lot["rejected"],
                     "assessment": self.store.get(db, "assessment", lot["source_id"]),
                     "source": self.store.get(db, "lot_origin", lot["source_id"])["source"]}
                    for lot in reversed(lots)
                ],
                "comparisons": {field: breakdown(lots, field)
                                for field in ("stage", "product", "batch", "machine", "shift", "supplier")},
                "rejection_trend": [
                    {"date": trend_day.isoformat(), **quantities(by_day[trend_day])}
                    for trend_day in (day - timedelta(days=offset) for offset in range(27, -1, -1))
                ],
                "defects": defect_trends(trend_lots, self.zone),
                "complaints": {"total": len(complaints), "unmatched": sum(t["needs_product_match"] for t in complaints),
                               "unmatched_batches": sum(t["needs_batch_match"] for t in complaints),
                               "by_status": dict(Counter(t["status"] for t in complaints)), "tickets": complaints},
                "spikes": spikes, "capa": capas,
                "qms_available": source is not None, "dispatch": dispatch, "receipts": receipts,
            }

    def procurement(self, day):
        _, end = self.day_window(day)
        start, _ = self.day_window(day - timedelta(days=27))
        with self.store.connect() as db:
            iqc = [lot for lot in self.store.records(db, "lot", start, end) if lot["stage"] == "IQC"]
        return {"demo": self.demo, "from": start.date().isoformat(), "through": day.isoformat(),
                "supplier_iqc": breakdown(iqc, "supplier")}

    def request_communication_review(self, request):
        now = self.clock()
        data = {**row(request), "status": "approval_required"}
        identifier = event_id("communication_review", request.draft_id, request.named_supplier, request.communication)
        with self.store.connect(write=True) as db:
            if not self.store.get(db, "draft", request.draft_id):
                return None
            self._notify(db, "communication_review", identifier, ("quality",), data, now)
        return {"id": identifier, "status": "approval_required"}

    def publish_daily(self, day, snapshot=None):
        now = self.clock()
        key = day.isoformat()
        with self.store.connect() as db:
            if self.store.get(db, "daily_report", key):
                return
        report = self.report(day, snapshot)
        supplier = self.procurement(day)
        with self.store.connect(write=True) as db:
            if self.store.get(db, "daily_report", key):
                return
            self.store.put(db, "daily_report", key, now, report)
            self._notify(db, "daily_report", key, ("master",), report, now)
            self._notify(db, "supplier_iqc", key, ("procurement",), supplier, now)

    def deliver_pending(self):
        with self.delivery_lock:
            with self.store.connect() as db:
                pending = db.execute("""
                    SELECT o.id,o.payload,COALESCE(json_extract(r.payload,'$.attempts'),0) AS attempts
                    FROM outbox o LEFT JOIN records r ON r.kind='delivery' AND r.key=o.id
                    WHERE o.delivered_at IS NULL AND COALESCE(json_extract(r.payload,'$.status'),'Queued') != 'Sent'
                    ORDER BY attempts,o.created_at,o.id LIMIT 250
                """).fetchall()
            for entry in pending:
                try:
                    status = self.gateway.deliver(entry["id"], json.loads(entry["payload"]))
                except httpx.HTTPError:
                    status = "Failed"
                if status not in ("Sent", "Failed", "Delivered"):
                    status = "Delivered"
                with self.store.connect(write=True) as db:
                    now = self.clock()
                    previous = self.store.get(db, "delivery", entry["id"]) or {}
                    if previous.get("status") == "Delivered":
                        continue
                    self.store.put(db, "delivery", entry["id"], now, {
                        **previous, "status": status, "attempts": entry["attempts"] + 1, "updated_at": timestamp(now),
                    }, derived=True)
                    if status == "Delivered":
                        db.execute("UPDATE outbox SET delivered_at=? WHERE id=?", (timestamp(now), entry["id"]))
                    audit(self, db, "notification_" + status.lower(), entry["id"], attempt=entry["attempts"] + 1)
