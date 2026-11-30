import logging
from types import SimpleNamespace

import pytest
from gpd_data_extraction.entrypoints import run_gpd_data_extraction


class FakeSpark:
    """Al posto della SparkSession: i test non avviano Spark, che vuole Java."""

    def __init__(self):
        self.read = []

    def table(self, name):
        self.read.append(name)
        return self

    def sql(self, query):
        self.read.append(query)
        return self

    def show(self, **kwargs):
        pass


@pytest.fixture
def spark(monkeypatch):
    fake = FakeSpark()
    builder = SimpleNamespace(appName=lambda name: builder, getOrCreate=lambda: fake)
    monkeypatch.setattr(run_gpd_data_extraction, "SparkSession", SimpleNamespace(builder=builder))
    return fake


@pytest.mark.parametrize("env", ["dev", "test", "prod"])
def test_main(monkeypatch, caplog, spark, env):
    monkeypatch.setenv("ENV", env)
    with caplog.at_level(logging.INFO):
        run_gpd_data_extraction.main([])
    assert spark.read == ["SHOW DATABASES"]
    assert ("Scrittura disattivata" in caplog.text) == (env == "dev")


def test_legge_le_input_port(spark):
    run_gpd_data_extraction.main(["--input-database", "pagopa"])
    tables = [f"pagopa.{table}" for table in run_gpd_data_extraction.INPUT_TABLES]
    assert spark.read == (tables or ["SHOW DATABASES"])
