import importlib
import json

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from conftest import migrate

from tools.import_memory import LEGACY, restore, reviewed_data


def test_empty_baseline_roundtrip():
    baseline = importlib.import_module("nonebot_plugin_memory.migrations.0001_initial")
    with sa.create_engine("sqlite://").begin() as db, Operations.context(MigrationContext.configure(db)):
        db.exec_driver_sql("CREATE TABLE host_data (id INTEGER)")
        baseline.upgrade()
        assert set(sa.inspect(db).get_table_names()) == {
            "host_data",
            "memory_spaces",
            "memory_items",
            "memory_messages",
            "memory_dialogs",
            "memory_suggestions",
        }
        baseline.downgrade()
        assert sa.inspect(db).get_table_names() == ["host_data"]


def test_reviewed_import_preserves_source_and_rejects_replay():
    columns = {
        "scopes": "scope_id, revision, generation",
        "erasures": "erasure_id, state",
        "entries": "entry_id, scope_id, status, generation, memory_key, content, revision, observed_at DATETIME, expires_at DATETIME",
        "turns": "turn_id, role, scope_id, generation, trace_id, sequence, audience, content JSON, observed_at DATETIME, expires_at DATETIME, purged_at DATETIME",
        "evidence": "entry_id, turn_id, segment_index, start, end",
    }
    with sa.create_engine("sqlite://").begin() as source, sa.create_engine("sqlite://").begin() as target:
        for name in LEGACY:
            source.exec_driver_sql(f"CREATE TABLE memory_{name} ({columns.get(name, 'id')})")
        source.exec_driver_sql("INSERT INTO memory_scopes VALUES ('s',1,0)")
        source.exec_driver_sql(
            "INSERT INTO memory_entries VALUES ('e','s','active',0,'language','Rust',1,CURRENT_TIMESTAMP,NULL)"
        )
        for sequence, role in enumerate(("user", "assistant")):
            content = json.dumps([dict(kind="text", text="Rust", allowed_domains=["memory"])])
            source.exec_driver_sql(
                "INSERT INTO memory_turns VALUES (?,?,'s',0,'t',?,NULL,?,CURRENT_TIMESTAMP,datetime('now','+1 day'),NULL)",
                (role, role, sequence, content),
            )
        source.exec_driver_sql("INSERT INTO memory_evidence VALUES ('e','user',0,0,4)")
        counts = {n: source.exec_driver_sql("SELECT count(*) FROM memory_" + n).scalar() for n in LEGACY}
        plan = dict(
            counts=counts,
            external_work_resolved=False,
            scopes={"s": "user:10"},
            active_ids=["e"],
            pairs=[dict(ids=["user", "assistant"], conversation="chat", processed=True)],
            excluded_turns=[],
        )
        with pytest.raises(ValueError, match="Reconcile"):
            reviewed_data(source, plan)
        plan["external_work_resolved"] = True
        data = reviewed_data(source, plan)
        migrate(target)
        restore(target, data)
        assert target.exec_driver_sql("SELECT scope,content FROM memory_items").one() == ("user:10", "Rust")
        assert source.exec_driver_sql("SELECT count(*) FROM memory_entries").scalar() == 1
        message = target.exec_driver_sql("SELECT id,processed FROM memory_messages").one()
        assert message.processed
        assert json.loads(target.exec_driver_sql("SELECT evidence FROM memory_items").scalar())[0]["turn"] == message.id
        with pytest.raises(ValueError, match="empty"):
            restore(target, data)


def test_upgrade_existing_dialog_and_message():
    baseline = importlib.import_module("nonebot_plugin_memory.migrations.0001_initial")
    retries = importlib.import_module("nonebot_plugin_memory.migrations.0002_turn_retries")
    with sa.create_engine("sqlite://").begin() as db, Operations.context(MigrationContext.configure(db)):
        baseline.upgrade()
        db.exec_driver_sql("INSERT INTO memory_spaces VALUES ('s', 7, 3)")
        db.exec_driver_sql("INSERT INTO memory_dialogs VALUES ('s','c',NULL,CURRENT_TIMESTAMP,5)")
        db.exec_driver_sql(
            "INSERT INTO memory_messages VALUES ('id','s','c','t','Rust','ok',NULL,CURRENT_TIMESTAMP,datetime('now','+1 day'),0)"
        )
        retries.upgrade()
        assert db.exec_driver_sql("SELECT scope, revision FROM memory_spaces").one() == ("s", 7)
        assert db.exec_driver_sql('SELECT "user", failures, retry_at, revocations FROM memory_messages').one() == (
            "Rust",
            0,
            None,
            "[]",
        )
        retries.downgrade()
        assert db.exec_driver_sql('SELECT "user", processed FROM memory_messages').one() == ("Rust", 0)
        assert db.exec_driver_sql("SELECT conversation FROM memory_dialogs").scalar() == "c"
