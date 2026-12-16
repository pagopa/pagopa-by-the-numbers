import json
from types import SimpleNamespace

import pytest
from gpd_top_10_enti_data_extraction.entrypoints import run_gpd_top_10_enti_data_extraction


class FakeDataFrame:
    def __init__(self, rows):
        self._rows = rows

    def toJSON(self):
        return SimpleNamespace(collect=lambda: [json.dumps(r) for r in self._rows])


class FakeCatalog:
    def __init__(self):
        self.cached = set()

    def cacheTable(self, name):
        self.cached.add(name)

    def uncacheTable(self, name):
        self.cached.discard(name)

    def tableExists(self, name):
        return name in self.cached


class FakeSpark:
    """Al posto della SparkSession: i test non avviano Spark, che vuole Java."""

    def __init__(self):
        self.executed_queries = []
        self.catalog = FakeCatalog()

    def sql(self, query):
        self.executed_queries.append(query)
        return FakeDataFrame([{"totale": 42}])


@pytest.fixture
def spark(monkeypatch):
    fake = FakeSpark()
    builder = SimpleNamespace(appName=lambda name: builder, getOrCreate=lambda: fake)
    monkeypatch.setattr(run_gpd_top_10_enti_data_extraction, "SparkSession", SimpleNamespace(builder=builder))
    return fake


@pytest.fixture
def sample_queries(monkeypatch, tmp_path):
    queries_file = tmp_path / "queries_gpd_top_10_enti.json"
    payload = '{"queries": [{"query-data-id": "q1", "sql": "SELECT 42 AS totale"}]}'
    queries_file.write_text(payload, encoding="utf-8")
    monkeypatch.setattr(run_gpd_top_10_enti_data_extraction, "QUERIES_FILE_PATH", queries_file)
    monkeypatch.setattr(run_gpd_top_10_enti_data_extraction, "QUERIES_FILE_PATH_TEST", queries_file)
    out_file = tmp_path / "test_output_gpd_top_10_enti_estrazione.json"
    monkeypatch.setattr(run_gpd_top_10_enti_data_extraction, "LOCAL_BACKUP_JSON_PATH", str(out_file))
    return out_file


def test_main_dev_salva_locale(monkeypatch, spark, sample_queries):
    monkeypatch.setenv("ENV", "dev")
    run_gpd_top_10_enti_data_extraction.main([])

    assert len(spark.executed_queries) == 4
    assert spark.executed_queries[-1] == "SELECT 42 AS totale"
    assert spark.catalog.cached == set()
    assert sample_queries.exists()
    expected = {"queries": [{"query-data-id": "q1", "valori": [{"totale": 42}]}]}
    assert json.loads(sample_queries.read_text(encoding="utf-8")) == expected


@pytest.mark.parametrize("env", ["test", "prod"])
def test_main_upload_azure(monkeypatch, spark, sample_queries, tmp_path, env):
    monkeypatch.setenv("ENV", env)

    secret_dir = tmp_path / "secrets" / "dqf-blob-sas"
    secret_dir.mkdir(parents=True)
    (secret_dir / "sas_token").write_text("sv=2024&sig=fake", encoding="utf-8")
    monkeypatch.setattr(run_gpd_top_10_enti_data_extraction, "SECRETS_DIR", tmp_path / "secrets")

    uploaded = {}

    def fake_upload_blob(account, container, blob, data, sas_token):
        uploaded.update(account=account, container=container, blob=blob, data=data, sas_token=sas_token)
        return 201

    monkeypatch.setattr(run_gpd_top_10_enti_data_extraction, "upload_blob", fake_upload_blob)

    run_gpd_top_10_enti_data_extraction.main(
        [
            "--account",
            "acc",
            "--container",
            "cont",
            "--credential",
            "dqf-blob-sas",
            "--prefix",
            "dp-gpd",
        ]
    )

    if env == "test":
        assert spark.executed_queries == ["SELECT 42 AS totale"]
    else:
        assert len(spark.executed_queries) == 4
        assert spark.executed_queries[-1] == "SELECT 42 AS totale"
    assert spark.catalog.cached == set()
    assert not sample_queries.exists()
    assert uploaded["account"] == "acc"
    assert uploaded["container"] == "cont"
    assert uploaded["blob"] == "dp-gpd/gpd_top_10_enti_results.json"
    assert uploaded["sas_token"] == "sv=2024&sig=fake"
    expected = {"queries": [{"query-data-id": "q1", "valori": [{"totale": 42}]}]}
    assert json.loads(uploaded["data"].decode("utf-8")) == expected
