"""Read-only access to the marts in BigQuery.

A query is checked twice before it runs: by check_bigquery, and by a dry run in which
BigQuery itself says what kind of statement it is, which tables it reads and how much.
"""

import os
from concurrent import futures

from google.api_core.exceptions import GoogleAPIError
from google.auth.exceptions import GoogleAuthError
from google.cloud import bigquery
from requests.exceptions import RequestException

from assistant.sql_guard import SCHEMA, UnsafeQuery, check_bigquery
from assistant.warehouse import DOCS_PATH, MAX_VALUES, Result, Warehouse, WarehouseError, _read_docs

# a query that would read more than this is refused
MAX_BYTES = 1_000_000_000
# results larger than this are not kept
RESULT_CHARS = 50_000_000
BUILD_HINT = "Build the marts first: `dbt build` with the sandbox or dev target."
ERRORS = (GoogleAPIError, GoogleAuthError, RequestException)


class BigQueryError(WarehouseError):
    """BigQuery or the sign-in failed."""


class BigQueryWarehouse(Warehouse):
    dialect = "bigquery"
    text_type = "STRING"

    def __init__(
        self,
        project: str,
        docs_path=DOCS_PATH,
        location: str | None = None,
        max_rows: int = 200,
        timeout_s: float = 30,
        max_bytes: int = MAX_BYTES,
        client=None,
    ):
        self.project = project
        self.max_rows = max_rows
        self.timeout_s = timeout_s
        self.max_bytes = max_bytes
        self._docs = _read_docs(docs_path)
        self._seen_values = {}
        try:
            self._client = client or bigquery.Client(project=project, location=location)
            names = [
                table.table_id
                for table in self._client.list_tables(f"{project}.{SCHEMA}", timeout=timeout_s)
            ]
        except ERRORS as error:
            raise BigQueryError(f"Cannot read {SCHEMA} in BigQuery: {error}") from error
        # only documented marts are shown to the model
        self._marts = sorted(name for name in names if name in self._docs)
        if not self._marts:
            raise BigQueryError(f"The marts are not built in {SCHEMA}. {BUILD_HINT}")

    @classmethod
    def from_env(cls) -> "BigQueryWarehouse":
        project = os.environ.get("GCP_PROJECT_ID")
        if not project:
            raise BigQueryError("Set GCP_PROJECT_ID to use BigQuery.")
        return cls(project, location=os.environ.get("BQ_LOCATION") or None)

    def close(self) -> None:
        self._client.close()

    def run(self, sql: str) -> Result:
        """Check and run a query. Raises UnsafeQuery, TimeoutError or BigQueryError."""
        sql = check_bigquery(sql, self._marts)
        self._dry_run(sql)
        columns, rows = self._query(sql)
        return Result(columns, rows[: self.max_rows], len(rows) > self.max_rows)

    def _dry_run(self, sql: str) -> None:
        """Ask BigQuery what the query would do. Nothing is read or billed."""
        config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
        try:
            job = self._client.query(sql, job_config=config, timeout=self.timeout_s)
        except ERRORS as error:
            raise BigQueryError(str(error)) from error
        if job.statement_type != "SELECT":
            raise UnsafeQuery("Only SELECT queries are allowed.")
        for table in job.referenced_tables:
            if (table.project, table.dataset_id) != (self.project, SCHEMA) or (
                table.table_id not in self._marts
            ):
                raise UnsafeQuery(f"Table not allowed. Read only from {SCHEMA}.<table>.")
        if job.total_bytes_processed is None or job.total_bytes_processed > self.max_bytes:
            raise UnsafeQuery(f"Query would read more than {self.max_bytes:,} bytes.")

    def _query(self, sql: str) -> tuple[list[str], list[tuple]]:
        config = bigquery.QueryJobConfig(
            maximum_bytes_billed=self.max_bytes,
            job_timeout_ms=int(self.timeout_s * 1000),  # BigQuery stops the job itself
        )
        job = None
        try:
            job = self._client.query(sql, job_config=config, timeout=self.timeout_s)
            result = job.result(timeout=self.timeout_s, max_results=self.max_rows + 1)
            columns = [field.name for field in result.schema]
            rows, size = [], 0
            for row in result:
                rows.append(tuple(row.values()))
                size += sum(len(str(value)) for value in rows[-1])
                if size > RESULT_CHARS:
                    raise ValueError("The result is too large. Select fewer or shorter values.")
        # concurrent.futures has its own TimeoutError before Python 3.11
        except (TimeoutError, futures.TimeoutError, RequestException) as error:
            if job is not None:
                self._cancel(job)
            raise TimeoutError(
                f"Query stopped: over the time limit of {self.timeout_s} seconds, or the "
                "connection was lost. Send a simpler query."
            ) from error
        except ERRORS as error:
            raise BigQueryError(str(error)) from error
        return columns, rows

    def _cancel(self, job) -> None:
        try:
            job.cancel(timeout=self.timeout_s)
        except ERRORS:
            pass  # job_timeout_ms stops it anyway

    def _columns(self, table: str) -> list[tuple]:
        try:
            schema = self._client.get_table(
                f"{self.project}.{SCHEMA}.{table}", timeout=self.timeout_s
            ).schema
        except ERRORS as error:
            raise BigQueryError(str(error)) from error
        return [
            (field.name, f"ARRAY<{field.field_type}>" if field.mode == "REPEATED"
             else field.field_type)
            for field in schema
        ]

    def _values(self, table: str, column: str) -> list[str]:
        """Distinct values of a column, or nothing if there are too many. Asked only once."""
        if (table, column) not in self._seen_values:
            _, rows = self._query(
                f"select distinct `{column}` from `{self.project}.{SCHEMA}.{table}` "
                f"where `{column}` is not null order by 1 limit {MAX_VALUES + 1}"
            )
            values = [value for (value,) in rows] if len(rows) <= MAX_VALUES else []
            self._seen_values[table, column] = values
        return self._seen_values[table, column]
