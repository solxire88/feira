"""The BigQuery backend, with a fake client. Nothing here talks to Google."""
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("google.cloud.bigquery")

from google.api_core.exceptions import BadRequest, Forbidden  # noqa: E402
from langchain_core.messages import AIMessage  # noqa: E402

from assistant_fakes import ScriptedModel, call  # noqa: E402

from assistant.agent import ask  # noqa: E402
from assistant.bigquery import BigQueryError, BigQueryWarehouse  # noqa: E402
from assistant.sql_guard import UnsafeQuery, check_bigquery  # noqa: E402
from assistant.tools import Toolbox  # noqa: E402
from assistant.warehouse import open_warehouse  # noqa: E402

MARTS = ["mart_orders", "mart_order_items"]


def ref(table, dataset="mart_olist", project="p"):
    return SimpleNamespace(project=project, dataset_id=dataset, table_id=table)


def field(name, kind, mode="NULLABLE"):
    return SimpleNamespace(name=name, field_type=kind, mode=mode)


class Rows(list):
    schema = [field("n", "INTEGER")]


class FakeJob:
    def __init__(self, client):
        self.statement_type = client.statement_type
        self.referenced_tables = client.referenced
        self.total_bytes_processed = client.bytes
        self.client = client
        self.cancelled = False

    def result(self, timeout=None, max_results=None):
        if self.client.slow:
            raise TimeoutError
        return Rows(SimpleNamespace(values=lambda row=row: row)
                    for row in self.client.rows[:max_results])

    def cancel(self, timeout=None):
        self.client.cancelled = True


class FakeClient:
    def __init__(self):
        self.statement_type = "SELECT"
        self.referenced = [ref("mart_orders")]
        self.bytes = 1000
        self.rows = [(1,), (2,), (3,)]
        self.slow = self.cancelled = False
        self.error = None
        self.queries = []  # (sql, job config)

    def list_tables(self, dataset, timeout=None):
        assert dataset == "p.mart_olist"
        return [ref("mart_orders"), ref("fact_orders")]

    def get_table(self, name, timeout=None):
        return SimpleNamespace(schema=[field("customer_state", "STRING"), field("gmv", "FLOAT")])

    def query(self, sql, job_config=None, timeout=None):
        if self.error:
            raise self.error
        self.queries.append((sql, job_config))
        return FakeJob(self)

    def close(self):
        pass


@pytest.fixture
def client():
    return FakeClient()


@pytest.fixture
def bq(client, docs):
    return BigQueryWarehouse("p", docs, max_rows=2, client=client)


SQL = "select order_id from mart_olist.mart_orders"


@pytest.mark.parametrize("sql", [
    SQL,
    "select * from `mart_olist.mart_orders`",
    "with x as (select gmv from mart_olist.mart_orders) select sum(gmv) from x",
    "select date_trunc(d, month), safe_divide(countif(a > 0), count(*)) "
    "from mart_olist.mart_orders group by 1",
    "select 1 union all select 2",
])
def test_reads_of_the_marts_pass(sql):
    assert check_bigquery(sql + " ; -- done", MARTS) == sql


@pytest.mark.parametrize("sql", [
    "",
    "delete from mart_olist.mart_orders where true",
    "insert into mart_olist.mart_orders (order_id) values ('x')",
    "update mart_olist.mart_orders set gmv = 0 where true",
    "drop table mart_olist.mart_orders",
    "create table mart_olist.x as select 1",
    "select 1; select 2",
    "select 1; drop table mart_olist.mart_orders",
    "begin select 1; end",
    "call mart_olist.proc()",
    "export data options (uri='gs://b/*.csv') as select 1",
    "select * from raw_olist.orders",
    "select * from mart_orders",
    "select * from `other.mart_olist.mart_orders`",
    "select * from mart_olist.fact_orders",
    "select * from mart_olist.mart_*",
    "select * from mart_olist.INFORMATION_SCHEMA.TABLES",
    "select * from `region-us`.INFORMATION_SCHEMA.JOBS",
    "select (select order_id from raw_olist.orders limit 1) from mart_olist.mart_orders",
    "select * from external_query('c', 'select 1')",
    "select * from ml.predict(model ds.m, (select 1))",
    "select ds.fn(1)",
    "select p.ds.fn(1)",
    "select `p.ds.fn`(1)",
    "select ai.generate('x')",
    "select ml.distance([1], [2])",
    "select session_user()",
    "select @@project_id",
])
def test_everything_else_is_refused(sql):
    with pytest.raises(UnsafeQuery):
        check_bigquery(sql, MARTS)


def test_a_query_is_dry_run_first_and_then_limited(bq, client):
    result = bq.run(SQL)
    assert result.rows == [(1,), (2,)] and result.truncated
    (_, first), (_, second) = client.queries
    assert first.dry_run is True
    assert second.dry_run is None
    assert second.maximum_bytes_billed == bq.max_bytes
    assert int(second.job_timeout_ms) == 30_000


def test_an_unsafe_query_never_reaches_bigquery(bq, client):
    with pytest.raises(UnsafeQuery):
        bq.run("drop table mart_olist.mart_orders")
    assert client.queries == []


@pytest.mark.parametrize("setting, value", [
    ("statement_type", "DELETE"),
    ("statement_type", "SCRIPT"),
    ("statement_type", None),
    ("referenced", [ref("orders", "raw_olist")]),
    ("referenced", [ref("mart_orders", project="other")]),
    ("referenced", [ref("fact_orders_hidden")]),
    ("bytes", 2_000_000_000),
    ("bytes", None),
])
def test_the_dry_run_can_still_refuse(bq, client, setting, value):
    setattr(client, setting, value)
    with pytest.raises(UnsafeQuery):
        bq.run(SQL)
    assert len(client.queries) == 1  # the dry run only


def test_a_slow_query_is_cancelled(bq, client):
    client.slow = True
    with pytest.raises(TimeoutError):
        bq.run(SQL)
    assert client.cancelled


def test_google_errors_become_one_error_type(bq, client):
    client.error = BadRequest("Unrecognized name: x")
    with pytest.raises(BigQueryError, match="Unrecognized name"):
        bq.run(SQL)


def test_no_access_is_reported(client, docs):
    def refuse(dataset, timeout=None):
        raise Forbidden("no access")

    client.list_tables = refuse
    with pytest.raises(BigQueryError, match="no access"):
        BigQueryWarehouse("p", docs, client=client)


def test_only_documented_marts_are_shown_and_values_are_asked_once(bq, client):
    client.rows = [("RJ",), ("SP",)]
    assert list(bq.tables()) == ["mart_orders"]
    text = bq.describe("mart_orders")
    assert "customer_state (STRING): Two letter state Values: RJ, SP" in text
    assert bq.describe("mart_orders") == text
    assert len(client.queries) == 1


def test_the_model_is_told_to_write_bigquery_sql(bq):
    model = ScriptedModel([call("run_sql", query=SQL), AIMessage(content="Done.")])
    answer = ask("How many?", model, Toolbox(bq))
    assert answer.status == "answered"
    assert "BigQuery Standard SQL" in model.calls[0][0].content
    assert "BigQuery" in Toolbox(bq).specs(("run_sql",))[0]["function"]["description"]


def test_the_backend_needs_a_project(monkeypatch):
    monkeypatch.delenv("GCP_PROJECT_ID", raising=False)
    with pytest.raises(BigQueryError, match="GCP_PROJECT_ID"):
        open_warehouse("bigquery", None)
    with pytest.raises(ValueError, match="Unknown backend"):
        open_warehouse("sqlite", None)


@pytest.fixture
def fake_backend(monkeypatch, bq):
    """Make both interfaces get the fake BigQuery and a scripted model."""
    monkeypatch.setattr(BigQueryWarehouse, "from_env", classmethod(lambda cls: bq))
    replies = [call("run_sql", query=SQL), AIMessage(content="Two orders.")]
    return lambda spec: ScriptedModel(list(replies))


def test_the_command_can_use_bigquery(fake_backend, monkeypatch, capsys):
    cli = pytest.importorskip("assistant.__main__")
    monkeypatch.setattr(cli, "make_model", fake_backend)
    assert cli.main(["How many?", "--backend", "bigquery"]) == 0
    assert "Two orders." in capsys.readouterr().out


def test_the_command_refuses_an_unknown_backend_from_the_environment(monkeypatch):
    cli = pytest.importorskip("assistant.__main__")
    monkeypatch.setenv("ASSISTANT_BACKEND", "sqlite")
    with pytest.raises(SystemExit):
        cli.main(["How many?"])


def test_the_page_can_use_bigquery(fake_backend, monkeypatch):
    app_test = pytest.importorskip("streamlit.testing.v1").AppTest
    from assistant import models

    monkeypatch.setattr(models, "make_model", fake_backend)
    monkeypatch.setenv("ASSISTANT_BACKEND", "bigquery")
    path = Path(__file__).resolve().parents[1] / "assistant" / "dashboard.py"
    page = app_test.from_file(str(path), default_timeout=60).run()
    page.text_input[0].set_value("How many?")
    page.button[0].click().run()
    assert not page.exception and not page.error
    assert "Two orders." in "\n".join(element.value for element in page.text)
    assert "Queries run on BigQuery." in [element.value for element in page.caption]
