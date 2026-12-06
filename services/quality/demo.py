from datetime import timedelta

from services.quality.models import Snapshot
from services.quality.service import event_id


def demo_snapshot(anchor, *, manufacturing=False):
    def source(key, minutes=5):
        return {"source_id": key, "source_timestamp": anchor - timedelta(minutes=minutes)}

    def lot(key, stage, batch, inspected, rejected, *, minutes=5, machine=None, shift=None,
            supplier=None, material=None, defects=()):
        return {
            **source(key, minutes), "product": "QPhone X2", "stage": stage, "batch": batch,
            "inspected": inspected, "rejected": rejected, "machine": machine, "shift": shift,
            "supplier": supplier, "material_batch": material, "defect_codes": list(defects),
            "inspection_started_at": anchor - timedelta(minutes=minutes + 15),
        }

    history = [
        lot(f"DEMO-IPQC-W{week}", "IPQC", f"X2-W{week}", 1000, rejected, minutes=days * 1440,
            machine="SMT-07", shift="B", defects=("SOLDER-BRIDGE",))
        for week, (days, rejected) in enumerate(((27, 9), (21, 12), (14, 8), (7, 11)), 1)
    ]
    fixture = {
        "products": ["QPhone X2", "QPhone Lite"],
        "lots": [
            *history,
            lot("DEMO-IQC-W1", "IQC", "X2-W4", 250, 3, minutes=7 * 1440,
                supplier="Nova Components", material="NC-2601", defects=("CONTACT-DAMAGE",)),
            lot("DEMO-IPQC-STABLE", "IPQC", "X2-061", 400, 3, minutes=4, machine="SMT-04", shift="A",
                defects=("ALIGNMENT",)),
            lot("DEMO-IPQC-SPIKE", "IPQC", "X2-060", 500, 45, minutes=2, machine="SMT-07", shift="B",
                supplier="Nova Components", material="NC-2609", defects=("SOLDER-BRIDGE", "ALIGNMENT")),
            lot("DEMO-IQC-FAIL", "IQC", "X2-060", 250, 16, minutes=3, supplier="Nova Components",
                material="NC-2609", defects=("CONTACT-DAMAGE",)),
            lot("DEMO-IQC-PASS", "IQC", "X2-061", 250, 1, minutes=3, supplier="Orion Parts",
                material="OP-2211", defects=("CONTACT-DAMAGE",)),
            lot("DEMO-FQC-HOLD", "FQC", "X2-060", 180, 6, minutes=1, machine="FQC-02", shift="B",
                defects=("SOLDER-BRIDGE",)),
            lot("DEMO-FQC-CLEAR", "FQC", "X2-061", 200, 0, minutes=1, machine="FQC-02", shift="A"),
        ],
        "maintenance": [{
            **source("CMMS-DEMO-106", 5), "machine": "SMT-07",
            "started_at": anchor - timedelta(minutes=28), "ended_at": anchor - timedelta(minutes=5),
            "description": "Feeder calibration and restart overlapped the inspection window.",
        }],
        "materials": [{
            **source("INV-DEMO-NC2609", 25), "material_batch": "NC-2609", "supplier": "Nova Components",
            "outcome": "fail", "description": "Incoming inspection recorded contact damage on this material batch.",
        }],
        "batches": [
            {**source("QMS-DEMO-060", 1), "batch": "X2-060", "held": True, "final_inspection": "fail",
             "clearance_confirmed": False, "reason": "Solder bridging remains under review"},
            {**source("QMS-DEMO-061", 1), "batch": "X2-061", "held": False, "final_inspection": "pass",
             "clearance_confirmed": True, "reason": "Final inspection passed and QMS confirmed clearance"},
            {**source("QMS-DEMO-062", 1), "batch": "X2-062", "held": False, "final_inspection": "pass",
             "clearance_confirmed": False, "reason": "Awaiting Quality Manager confirmation"},
        ],
        "orders": [
            {**source("QMS-DEMO-ORDER-7801"), "order": "SO-7801", "batches": ["X2-060", "X2-061"]},
            {**source("QMS-DEMO-ORDER-7802"), "order": "SO-7802", "batches": ["X2-061"]},
        ],
        "receipts": [
            {**source("QMS-DEMO-GRN-092"), "receipt": "GRN-092", "material_batch": "NC-2609",
             "incoming_inspection": "fail", "grn_confirmed": False, "reason": "Contact damage on inward inspection"},
            {**source("QMS-DEMO-GRN-093"), "receipt": "GRN-093", "material_batch": "OP-2211",
             "incoming_inspection": "pass", "grn_confirmed": True, "reason": "Receipt available in QMS"},
        ],
        "complaints": [
            {**source("DEMO-MAIL-418"), "channel": "email", "classified_at": anchor - timedelta(minutes=3),
             "classification": "Product quality", "subject": "Intermittent contact", "product": "QPhone X2",
             "description": "Customer reported loss of contact after assembly."},
            {**source("DEMO-PORTAL-419"), "channel": "portal", "classified_at": anchor - timedelta(minutes=2),
             "classification": "Product quality", "subject": "Unknown model", "product": "Unlisted model",
             "description": "Sales needs the model and serial number from the customer."},
        ],
        "capa": [{
            **source("QMS-DEMO-CAPA-1", 1), "draft_id": f"CAPA-{event_id('spike', 'DEMO-IQC-FAIL')}",
            "status": "in_progress", "due_date": anchor.date() + timedelta(days=4),
            "finding": "Review the inward inspection samples for the material batch.",
        }],
    }
    if manufacturing:
        casting = "Aluminium pump housing"
        shaft = "Automotive drive shaft"
        fixture["lots"].extend([
            {**lot("DEMO-CAST-BASE", "IPQC", "CAST-104", 400, 8, minutes=7 * 1440, machine="DIE-04",
                   shift="B", material="AL-241", defects=("POROSITY",)), "product": casting},
            {**lot("DEMO-CAST-SPIKE", "IPQC", "CAST-105", 300, 36, minutes=2, machine="DIE-04", shift="B",
                   material="AL-242", defects=("POROSITY", "BLOWHOLE")), "product": casting,
             "severity": "critical", "defect_category": "Casting integrity"},
            {**lot("DEMO-CAST-IQC", "IQC", "CAST-105", 100, 2, minutes=3, supplier="Delta Alloy",
                   material="AL-242", defects=("SURFACE-DEFECT",)), "product": casting},
            {**lot("DEMO-CNC-IPQC", "IPQC", "SHAFT-222", 250, 5, minutes=2, machine="CNC-12", shift="A",
                   material="STEEL-018", defects=("BURR", "DIMENSIONAL")), "product": shaft,
             "severity": "major", "defect_category": "Machining"},
            {**lot("DEMO-CNC-FQC", "FQC", "SHAFT-222", 150, 3, minutes=1, machine="CNC-12", shift="A",
                   defects=("DIMENSIONAL",)), "product": shaft},
        ])
        fixture["batches"].append({
            **source("QMS-DEMO-CAST-105", 1), "batch": "CAST-105", "held": True,
            "final_inspection": "pending", "clearance_confirmed": False, "reason": "Casting integrity review",
        })
        fixture["production"] = [{
            **source("MES-DEMO-CAST-105", 20), "product": casting, "batch": "CAST-105", "machine": "DIE-04",
            "shift": "B", "material_batch": "AL-242", "description": "Production resumed after a die change.",
        }]
        fixture["machine_readings"] = [{
            **source("MES-DEMO-VACUUM-105", 10), "machine": "DIE-04", "batch": "CAST-105",
            "parameter": "Vacuum reading", "value": 190, "unit": "mbar", "condition": "out_of_range",
        }]
        fixture["materials"].append({
            **source("INV-DEMO-AL242", 25), "material_batch": "AL-242", "supplier": "Delta Alloy",
            "outcome": "pass", "description": "Incoming material verification passed before production.",
        })
        fixture["capa"].extend([
            {
                **source("QMS-DEMO-CAST-CAPA-PRIOR", 4 * 1440), "draft_id": "QMS-CAST-PRIOR",
                "status": "closed", "product": casting, "batch": "CAST-104", "defect_codes": ["POROSITY"],
                "owner": "Casting Quality", "closed_at": anchor - timedelta(days=4),
                "finding": "QMS verification documented a tooling condition on the earlier batch.",
                "finding_confirmed": True,
                "actions": [{
                    "action_id": "QMS-CAST-PRIOR-01", "description": "Verify first-off castings after tooling service.",
                    "status": "completed", "owner": "Casting Production", "implemented_at": anchor - timedelta(days=5),
                }],
            },
            {
                **source("QMS-DEMO-SHAFT-CAPA", 1), "draft_id": "QMS-CNC-222",
                "status": "open", "product": shaft, "batch": "SHAFT-222", "defect_codes": ["BURR"],
                "owner": "Machining Quality", "due_date": anchor.date() - timedelta(days=1),
                "actions": [{
                    "action_id": "QMS-CNC-222-01", "description": "Review burrs against the outgoing inspection record.",
                    "status": "pending", "owner": "Machining Production", "due_date": anchor.date() - timedelta(days=1),
                }],
            },
        ])
        fixture["complaints"].append({
            **source("DEMO-CAST-EMAIL", 5), "channel": "email", "classified_at": anchor - timedelta(minutes=2),
            "classification": "Product quality", "subject": "Casting surface issue",
            "description": f"Customer: Demo Assembly\nProduct: {casting}\nBatch: CAST-105\n"
                           "Defect: Surface opening visible on received housing",
        })
    return Snapshot.model_validate(fixture)
