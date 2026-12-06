"""Versioned, idempotent schema migrations for the hub database (SQLite or PostgreSQL).

Each migration runs once inside a transaction and is recorded in ``schema_migrations``.
Run manually with:  python -m services.migrations
"""
from sqlalchemy import inspect, text

from services import models  # noqa: F401  (registers tables on Base.metadata)
from services.db import Base, Database


def _v1_initial(connection):
    Base.metadata.create_all(connection)


def _v2_query_indexes(connection):
    statements = [
        "CREATE INDEX IF NOT EXISTS ix_notif_created ON notifications (created_at)",
        "CREATE INDEX IF NOT EXISTS ix_audit_created ON audit_logs (created_at)",
        "CREATE INDEX IF NOT EXISTS ix_abn_status ON machine_abnormalities (status, detected_at)",
        "CREATE INDEX IF NOT EXISTS ix_ticket_status ON maintenance_tickets (status, machine_id)",
        "CREATE INDEX IF NOT EXISTS ix_downtime_start ON downtime_records (started_at)",
    ]
    for statement in statements:
        connection.execute(text(statement))


def _v3_ecosystem_agents(connection):
    # create_all only adds tables that do not exist yet (supplier_quality_flags is still used by AG-07)
    Base.metadata.create_all(connection)


def _v4_email_outbox(connection):
    # email_outbox (SMTP delivery of department notifications)
    Base.metadata.create_all(connection)


def _v5_two_agent_scope(connection):
    """Scope = AG-06 + AG-07 only. Nothing is deleted: retired agents keep their rows, events and audit history.
    * settings of the removed Master / Procurement agents move to AG-06 / AG-07 (if not already set);
    * undelivered events addressed to a removed agent are marked skipped (they would otherwise wait forever)."""
    moves = [("MASTER", "AG-06", "utilisation_floor_pct"), ("MASTER", "AG-06", "cycle_deviation_pct"),
             ("MASTER", "AG-06", "downtime_hours_7d"), ("PROCUREMENT", "AG-07", "supplier_iqc_threshold_pct"),
             ("PROCUREMENT", "AG-07", "supplier_min_inspected")]
    for old, new, key in moves:
        exists = connection.execute(text("SELECT 1 FROM agent_configurations WHERE agent_id=:a AND key=:k"),
                                    {"a": new, "k": key}).first()
        if not exists:
            connection.execute(text("INSERT INTO agent_configurations (agent_id, key, value, updated_at) SELECT :new, key, value, "
                                    "CURRENT_TIMESTAMP FROM agent_configurations WHERE agent_id=:old AND key=:k"),
                               {"new": new, "old": old, "k": key})
    connection.execute(text(
        "UPDATE agent_events SET status='skipped', error='Target agent retired (scope reduced to AG-06 and AG-07)' "
        "WHERE target_agent IN ('MASTER','PRODUCTION','LOGISTICS','PROCUREMENT','SALES') "
        "AND status IN ('pending','failed','processing')"))
    connection.execute(text(
        "UPDATE agents SET status='Retired', paused=:t, lease_owner=NULL, lease_until=NULL "
        "WHERE id IN ('MASTER','PRODUCTION','LOGISTICS','PROCUREMENT','SALES')"), {"t": True})


def _v6_manual_entry(connection):
    """Manual entry: machines can be fed by operators instead of MES/IoT; abnormalities record who reported them.
    A fresh database already has these columns (v1 creates the current schema), so only missing ones are added."""
    columns = {table: {c["name"] for c in inspect(connection).get_columns(table)}
               for table in ("machines", "machine_abnormalities")}
    additions = [("machines", "data_source", "VARCHAR(20) NOT NULL DEFAULT 'automatic'"),
                 ("machines", "notes", "TEXT"),
                 ("machine_abnormalities", "source", "VARCHAR(40) NOT NULL DEFAULT 'AG-06 rules'"),
                 ("machine_abnormalities", "reported_by", "VARCHAR(160)")]
    for table, column, ddl in additions:
        if column not in columns[table]:
            connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}"))


def _v7_ag06_records(connection):
    """AG-06 manual records (readings, imports, breakdown reports, repair updates, maintenance activities, alert reviews,
    return-to-service requests, threshold history, attachments), the full machine master and BRD ticket statuses.
    Nothing is deleted; old values are mapped to the new names."""
    Base.metadata.create_all(connection)          # new tables only; existing tables are untouched
    inspector = inspect(connection)
    columns = {table: {c["name"] for c in inspector.get_columns(table)}
               for table in ("machines", "machine_abnormalities", "preventive_maintenance")}
    additions = [
        ("machines", "plant", "VARCHAR(80)"), ("machines", "location", "VARCHAR(120)"),
        ("machines", "manufacturer", "VARCHAR(120)"), ("machines", "model_number", "VARCHAR(80)"),
        ("machines", "installed_on", "TIMESTAMP"), ("machines", "planned_hours_per_day", "FLOAT"),
        ("machines", "criticality", "VARCHAR(10) NOT NULL DEFAULT 'Medium'"),
        ("machines", "last_maintenance_at", "TIMESTAMP"), ("machines", "rules", "JSON NOT NULL DEFAULT '{}'"),
        ("machines", "active", "BOOLEAN NOT NULL DEFAULT TRUE"), ("machines", "deactivated_reason", "TEXT"),
        ("machines", "updated_at", "TIMESTAMP"),
        ("machine_abnormalities", "review_verdict", "VARCHAR(30)"), ("machine_abnormalities", "reviewed_by", "VARCHAR(80)"),
        ("machine_abnormalities", "reviewed_at", "TIMESTAMP"),
        ("preventive_maintenance", "source", "VARCHAR(40) NOT NULL DEFAULT 'AG-06 rules'"),
        ("preventive_maintenance", "activity_id", "INTEGER"), ("preventive_maintenance", "maintenance_type", "VARCHAR(40)"),
    ]
    for table, column, ddl in additions:
        if column not in columns[table]:
            connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}"))
    connection.execute(text("UPDATE machines SET data_source='MES' WHERE data_source='automatic'"))
    connection.execute(text("UPDATE machines SET data_source='Manual' WHERE data_source='manual'"))
    connection.execute(text("UPDATE machines SET criticality='High' WHERE critical=:t OR sole_constraint=:t"), {"t": True})
    for pattern, kind in (("%VMC%", "VMC"), ("%CNC%", "CNC"), ("%LATHE%", "CNC"), ("%PRESS%", "Press"),
                          ("%CAST%", "Casting"), ("%DIE%", "Casting")):
        connection.execute(text("UPDATE machines SET machine_type=:k WHERE UPPER(machine_type) LIKE :p "
                                "AND machine_type NOT IN ('VMC','CNC','Press','Casting','Other')"), {"k": kind, "p": pattern})
    connection.execute(text("UPDATE machines SET machine_type='Other' "
                            "WHERE machine_type NOT IN ('VMC','CNC','Press','Casting','Other')"))
    connection.execute(text("UPDATE maintenance_tickets SET status='Pending Review' WHERE status='Draft - Pending Supervisor Review'"))
    connection.execute(text("UPDATE maintenance_tickets SET status='Approved' WHERE status='Approved - Awaiting CMMS'"))


def _v8_email_cc(connection):
    """Email outbox: several To recipients and a Cc line on one email (HUB_EMAIL_ALL_TO / HUB_EMAIL_ALL_CC)."""
    columns = {c["name"] for c in inspect(connection).get_columns("email_outbox")}
    for column in ("to_addresses", "cc_addresses"):
        if column not in columns:
            connection.execute(text(f"ALTER TABLE email_outbox ADD COLUMN {column} TEXT"))


def _v9_widen_text_columns(connection):
    """PostgreSQL enforces VARCHAR lengths (SQLite does not): widen any column that is shorter than the model."""
    if connection.dialect.name != "postgresql":
        return
    inspector = inspect(connection)
    for table in Base.metadata.sorted_tables:
        current = {c["name"]: c["type"] for c in inspector.get_columns(table.name)}
        for column in table.columns:
            want = getattr(column.type, "length", None)
            have = getattr(current.get(column.name), "length", None)
            if want and have and have < want:
                connection.execute(text(f'ALTER TABLE {table.name} ALTER COLUMN "{column.name}" TYPE VARCHAR({want})'))


MIGRATIONS = [
    (1, "initial hub schema", _v1_initial),
    (2, "dashboard query indexes", _v2_query_indexes),
    (3, "ecosystem agent tables", _v3_ecosystem_agents),
    (4, "email outbox", _v4_email_outbox),
    (5, "two-agent scope (AG-06, AG-07)", _v5_two_agent_scope),
    (6, "manual machine and abnormality entry", _v6_manual_entry),
    (7, "AG-06 manual records, machine master and ticket statuses", _v7_ag06_records),
    (8, "email To list and Cc", _v8_email_cc),
    (9, "PostgreSQL: widen text columns to the model lengths", _v9_widen_text_columns),
]


def migrate(database: Database):
    with database.engine.begin() as connection:
        models.SchemaMigration.__table__.create(connection, checkfirst=True)
        applied = {row[0] for row in connection.execute(text("SELECT version FROM schema_migrations"))}
    for version, name, step in MIGRATIONS:
        if version in applied:
            continue
        with database.engine.begin() as connection:
            step(connection)
            connection.execute(text("INSERT INTO schema_migrations (version, name, applied_at) VALUES (:v, :n, CURRENT_TIMESTAMP)"),
                               {"v": version, "n": name})
    return sorted(inspect(database.engine).get_table_names())


if __name__ == "__main__":
    from config import load_settings
    settings = load_settings()
    tables = migrate(Database(settings.database_url))
    print(f"Hub schema up to date ({len(tables)} tables) at {settings.database_url}")
