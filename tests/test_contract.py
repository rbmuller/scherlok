import json
from pathlib import Path

import jsonschema
import pytest

from scherlok.contract import draft_contract
from scherlok.store.sqlite import ProfileStore


def test_contract_validates_and_learns_from_store(tmp_path):
    store = ProfileStore(tmp_path / "profiles.db", scope="test")
    try:
        for i in range(6):
            store.save_profiles("orders", [
                ("schema", {"columns": [{"name": "id", "type": "BIGINT", "nullable": False}]}),
                ("volume", {"row_count": 100 + i}),
                ("distribution:id", {"null_rate": 0, "distinct_count": 100 + i}),
            ])
        doc = draft_contract(store, "orders", "test")
        fixture = Path(__file__).parent / "fixtures/odcs-json-schema-v3.2.0.json"
        schema = json.loads(fixture.read_text())
        jsonschema.validate(doc, schema)
        assert doc["status"] == "proposed"
        assert doc["schema"][0]["quality"][0]["mustBeGreaterOrEqualTo"] == 100
        prop = doc["schema"][0]["properties"][0]
        assert prop["required"] is True
        assert {q["metric"] for q in prop["quality"]} == {"nullValues", "duplicateValues"}
        assert draft_contract(store, "orders", "test")["id"] == doc["id"]
    finally:
        store.close()



def test_insufficient_history_and_missing_schema(tmp_path):
    store = ProfileStore(tmp_path / "profiles.db", scope="test")
    try:
        with pytest.raises(ValueError, match="No stored schema"):
            draft_contract(store, "missing")
        store.save_profiles("orders", [
            ("schema", {"columns": [{"name": "id", "type": "INT"}]}),
            ("volume", {"row_count": 10}),
            ("distribution:id", {"null_rate": 0, "distinct_count": 10}),
        ])
        doc = draft_contract(store, "orders")
        assert "quality" not in doc["schema"][0]
        assert "quality" not in doc["schema"][0]["properties"][0]
    finally:
        store.close()


def test_variable_bounds_and_unaligned_profiles(tmp_path):
    store = ProfileStore(tmp_path / "profiles.db", scope="test")
    try:
        for count in [100, 103, 96, 110, 99, 104, 98]:
            store.save_profiles("orders", [
                ("schema", {"columns": [{"name": "value", "type": "TEXT"}]}),
                ("volume", {"row_count": count}),
                ("distribution:value", {"null_rate": 0.1 + count / 10000,
                                        "distinct_count": count}),
            ])
        doc = draft_contract(store, "orders")
        fixture = Path(__file__).parent / "fixtures/odcs-json-schema-v3.2.0.json"
        jsonschema.validate(doc, json.loads(fixture.read_text()))
        band = doc["schema"][0]["quality"][0]["mustBeBetween"]
        assert all(type(bound) is int for bound in band)
        assert band[0] < 96 and band[1] > 110
        assert doc["schema"][0]["properties"][0]["quality"][0]["metric"] == "nullValues"
    finally:
        store.close()



def test_mcp_uses_store_without_connecting(tmp_path, monkeypatch):
    from scherlok.mcp import server

    store = ProfileStore(tmp_path / "profiles.db", scope="test")
    store.save_profile("orders", "schema", {"columns": [{"name": "id", "type": "INT"}]})
    monkeypatch.setattr(server, "_resolve_connection", lambda: "test")
    monkeypatch.setattr(server, "_open_store", lambda _: store)
    monkeypatch.setattr(server, "_connect", lambda: pytest.fail("warehouse accessed"))
    assert server.contract("orders")["name"] == "orders"


def test_cli_prints_json_and_reports_missing_schema(tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from scherlok import cli

    path = tmp_path / "profiles.db"
    store = ProfileStore(path)
    store.save_profile("orders", "schema", {"columns": [{"name": "id"}]})
    store.close()
    monkeypatch.setattr(cli.ScherlokConfig, "load", lambda: type(
        "Config", (), {"get_connection_string": lambda self: "test"}
    )())
    monkeypatch.setattr(cli, "_open_store", lambda _: ProfileStore(path))
    runner = CliRunner()
    result = runner.invoke(cli.app, ["contract", "orders"])
    assert result.exit_code == 0
    assert json.loads(result.stdout)["name"] == "orders"
    assert "0 volume readings; learned rules need 5" in result.stderr
    target = tmp_path / "draft.json"
    assert runner.invoke(cli.app, ["contract", "orders", "--file", str(target)]).exit_code == 0
    assert json.loads(target.read_text())["name"] == "orders"
    assert runner.invoke(cli.app, ["contract", "missing"]).exit_code == 1


def test_real_duckdb_file_history_drafts_without_warehouse(tmp_path, monkeypatch):
    pytest.importorskip("duckdb")

    from scherlok.connectors.duckdb import DuckDBConnector
    from scherlok.service import profile_and_detect

    database = tmp_path / "warehouse.duckdb"
    connector = DuckDBConnector("duckdb://:memory:")
    # Exercise the real file through the connector on Windows and Unix alike.
    monkeypatch.setattr(connector, "_database_path", lambda: str(database))
    assert connector.connect()
    store = ProfileStore(tmp_path / "profiles.db", scope="test")
    try:
        connector._conn.execute("CREATE TABLE orders (id INTEGER NOT NULL, label VARCHAR)")
        connector._conn.execute("INSERT INTO orders SELECT i, 'ok' FROM range(20) t(i)")
        for _ in range(6):
            profile_and_detect(connector, store, "orders")
        connector.close()
        monkeypatch.setattr(connector, "connect", lambda: pytest.fail("warehouse accessed"))
        doc = draft_contract(store, "orders", "test")
        fixture = Path(__file__).parent / "fixtures/odcs-json-schema-v3.2.0.json"
        jsonschema.validate(doc, json.loads(fixture.read_text()))
        properties = {p["name"]: p for p in doc["schema"][0]["properties"]}
        assert properties["id"]["required"] is True
        assert properties["id"]["physicalType"] == "INTEGER"
        assert {q["metric"] for q in properties["id"]["quality"]} == {
            "nullValues", "duplicateValues"
        }
        assert doc["schema"][0]["quality"][0]["mustBe"] == 20
    finally:
        connector.close()
        store.close()
