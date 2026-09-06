"""
Trino Client - Multi-Layer Query Routing

Manages PyTrino connections and Flink SQL Gateway calls for layer-based routing.

Layer routing:
  HOT   (Fluss)   → Flink SQL Gateway REST API (port 8083)
  WARM  (Paimon)  → Trino native paimon catalog (paimon-trino-440 plugin)
  COLD  (Iceberg) → Trino via PyTrino (catalog: iceberg)
"""

import logging
import os
import json
import requests
from typing import List, Dict, Optional, Any
from enum import Enum
import time
import threading
from collections import Counter
from urllib.parse import urljoin, urlsplit
from .sql_policy import require_read_only

try:
    from trino.dbapi import connect as trino_connect
    from trino.exceptions import TrinoQueryError, TrinoConnectionError
    TrinoException = TrinoQueryError
except ImportError:
    trino_connect = None
    TrinoException = Exception
    TrinoQueryError = Exception
    TrinoConnectionError = Exception

logger = logging.getLogger(__name__)


class DataLayer(str, Enum):
    FLUSS = "FLUSS"
    PAIMON = "PAIMON"
    ICEBERG = "ICEBERG"


# ── Fluss catalog DDL used per-session in Flink SQL Gateway ───────────────────
_FLUSS_CATALOG_DDL = """CREATE CATALOG fluss_hot WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coordinator:9123'
)"""


class TrinoClient:
    """Trino client with connection pooling and layer routing."""

    def __init__(
        self,
        trino_host: str = "localhost",
        trino_port: int = 8082,
        flink_gateway_host: str = "localhost",
        flink_gateway_port: int = 8083,
        pool_size: int = 10
    ):
        self.trino_host = trino_host
        self.trino_port = trino_port
        self.flink_gateway_host = flink_gateway_host
        self.flink_gateway_port = flink_gateway_port
        self.pool_size = pool_size
        self._query_slots = threading.BoundedSemaphore(pool_size)
        self._session_lock = threading.Lock()

        # Cached Flink SQL Gateway session for HOT (Fluss) queries.
        # Reusing the session avoids 3 DDL roundtrips (CREATE CATALOG + USE + USE)
        # that add ~5-10s latency on every HOT query.
        self._fluss_session_id: Optional[str] = None
        self._fluss_session_ts: float = 0.0
        self._FLUSS_SESSION_TTL = 1800  # 30 min — Flink SQL Gateway sessions expire ~1h

        logger.info(
            f"Initialized TrinoClient: "
            f"Trino {trino_host}:{trino_port}, "
            f"Flink Gateway {flink_gateway_host}:{flink_gateway_port}"
        )

    # ── Low-level: Flink SQL Gateway ──────────────────────────────────────────

    def _ensure_fluss_session(self, init_timeout: int = 60) -> str:
        with self._session_lock:
            return self._ensure_fluss_session_locked(init_timeout)

    def _ensure_fluss_session_locked(self, init_timeout: int = 60) -> str:
        """Get or create a pre-warmed Flink SQL Gateway session for Fluss.

        Caches the session across HOT queries. First call initializes the session
        with catalog DDLs (adds ~5s); subsequent calls reuse it instantly.
        Session is recreated if it's older than _FLUSS_SESSION_TTL or dead.
        """
        gateway_url = f"http://{self.flink_gateway_host}:{self.flink_gateway_port}"
        now = time.time()

        # Try to reuse existing session
        if self._fluss_session_id and (now - self._fluss_session_ts) < self._FLUSS_SESSION_TTL:
            try:
                resp = requests.get(
                    f"{gateway_url}/v1/sessions/{self._fluss_session_id}",
                    timeout=5
                )
                if resp.status_code == 200:
                    logger.debug(f"Reusing Fluss session: {self._fluss_session_id}")
                    return self._fluss_session_id
            except Exception:
                pass
            logger.info("Fluss session dead, recreating...")
            self._fluss_session_id = None

        # Create new session
        logger.info("Creating new Fluss SQL Gateway session...")
        sess_resp = requests.post(f"{gateway_url}/v1/sessions", json={}, timeout=init_timeout)
        sess_resp.raise_for_status()
        session_id = sess_resp.json()["sessionHandle"]

        # Initialize with Fluss catalog DDLs (each DDL is fast, ~1-5s)
        for stmt in [_FLUSS_CATALOG_DDL, "USE CATALOG fluss_hot", "USE `security`"]:
            self._exec_flink_statement(session_id, stmt, gateway_url, init_timeout)

        self._fluss_session_id = session_id
        self._fluss_session_ts = time.time()
        logger.info(f"Fluss session ready: {session_id}")
        return session_id

    def _cancel_operation(self, session_id, op_handle, gateway_url):
        """Release only this request's operation; never cancel other collect jobs."""
        base = f"{gateway_url}/v1/sessions/{session_id}/operations/{op_handle}"
        for method, path in ((requests.post, '/cancel'), (requests.delete, '/close')):
            try:
                method(base + path, timeout=5).raise_for_status()
            except requests.RequestException as exc:
                logger.warning("Operation cleanup failed: %s", exc)

    def _exec_flink_statement(self, session_id, sql, gateway_url, timeout):
        """Follow every result page and return only on EOS, preserving SQL bags."""
        response = requests.post(f"{gateway_url}/v1/sessions/{session_id}/statements",
                                 json={"statement": sql}, timeout=timeout)
        response.raise_for_status()
        operation = response.json()['operationHandle']
        page_url = f"{gateway_url}/v1/sessions/{session_id}/operations/{operation}/result/0"
        deadline = time.monotonic() + timeout
        columns = []
        rows = Counter()
        max_rows = int(os.getenv('SQL_MAX_RESULT_ROWS', '10000'))
        try:
            while time.monotonic() < deadline:
                response = requests.get(page_url, timeout=max(.1, min(30, deadline - time.monotonic())))
                response.raise_for_status()
                page = response.json()
                block = page.get('results', {})
                if block.get('columns'):
                    columns = [c['name'] for c in block['columns']]
                for row in block.get('data', []):
                    kind = row.get('kind', 'INSERT')
                    fields = row.get('fields', [])
                    identity = json.dumps(fields, sort_keys=True, ensure_ascii=False)
                    if kind in ('INSERT', 'UPDATE_AFTER'):
                        rows[identity] += 1
                    elif kind in ('DELETE', 'UPDATE_BEFORE'):
                        rows[identity] -= 1
                    else:
                        raise ValueError(f'Unknown row kind: {kind}')
                if sum(max(0, count) for count in rows.values()) > max_rows or len(rows) > max_rows * 2:
                    raise ValueError('Query exceeds result bound; narrow the query')
                if page.get('resultType') == 'EOS':
                    if any(count < 0 for count in rows.values()):
                        raise ValueError('Incomplete changelog: unmatched retraction')
                    return [dict(zip(columns, json.loads(row))) for row, count in rows.items() for _ in range(count)]
                next_uri = page.get('nextResultUri')
                if next_uri:
                    candidate = urljoin(gateway_url, next_uri)
                    if urlsplit(candidate).netloc != urlsplit(gateway_url).netloc:
                        raise ValueError('Unexpected result URI origin')
                    page_url = candidate
                if page.get('resultType') == 'NOT_READY' or not next_uri:
                    time.sleep(min(.2, max(0, deadline - time.monotonic())))
            raise TimeoutError('Flink result is incomplete: EOS was not received')
        finally:
            self._cancel_operation(session_id, operation, gateway_url)

    def _query_flink_gateway(
        self,
        sql: str,
        init_statements: Optional[List[str]] = None,
        timeout: int = 30
    ) -> List[Dict[str, Any]]:
        """Execute SQL via Flink SQL Gateway REST API."""
        gateway_url = f"http://{self.flink_gateway_host}:{self.flink_gateway_port}"

        sess_resp = requests.post(f"{gateway_url}/v1/sessions", json={}, timeout=timeout)
        sess_resp.raise_for_status()
        session_id = sess_resp.json()["sessionHandle"]
        logger.info(f"Flink SQL Gateway session: {session_id}")

        try:
            for stmt in (init_statements or []):
                self._exec_flink_statement(session_id, stmt, gateway_url, timeout)
            return self._exec_flink_statement(session_id, sql, gateway_url, timeout)
        finally:
            try:
                requests.delete(f"{gateway_url}/v1/sessions/{session_id}", timeout=5)
            except Exception:
                pass

    # ── Low-level: Trino (PyTrino) ────────────────────────────────────────────

    def _query_trino(
        self,
        sql: str,
        catalog: str = "iceberg",
        schema: str = "security",
        timeout: int = 30
    ) -> List[Dict[str, Any]]:
        """Execute SQL via PyTrino."""
        if trino_connect is None:
            raise ImportError("PyTrino not installed")

        # v2: KHÔNG còn rewrite sang view *_sessionized — sessionization giờ nằm
        # trong pipeline (incident_uid + fact_violence_incident), agent chọn đúng
        # bảng grain=incident khi đếm vụ ngay từ lúc sinh SQL.

        require_read_only(sql)
        conn = trino_connect(
            host=self.trino_host,
            port=self.trino_port,
            user=os.getenv("TRINO_USER", "monitoring_reader"),
            request_timeout=timeout,
            session_properties={"query_max_run_time": f"{int(timeout)}s"},
            catalog=catalog,
            schema=schema,
        )
        cursor = conn.cursor()
        try:
            t0 = time.time()
            cursor.execute(sql)
            col_names = [d[0] for d in cursor.description] if cursor.description else []
            rows = []
            maximum = int(os.getenv('SQL_MAX_RESULT_ROWS', '10000'))
            while True:
                batch = cursor.fetchmany(500)
                if not batch:
                    break
                rows.extend(dict(zip(col_names, row)) for row in batch)
                if len(rows) > maximum:
                    cursor.cancel()
                    raise ValueError('Query exceeds result bound; narrow the query')
            logger.info(
                f"Trino {catalog}.{schema}: {len(rows)} rows in {time.time()-t0:.2f}s"
            )
            return rows
        except TrinoException as e:
            logger.error(f"Trino error: {e}")
            raise
        finally:
            cursor.close()
            conn.close()

    # ── SQL adaptation helpers ─────────────────────────────────────────────────

    @staticmethod
    def _adapt_sql_for_flink_hot(sql):
        """Adapt catalog/identifier quoting only. Preserve filters, grain and order."""
        import sqlparse
        from sqlparse import tokens as T
        require_read_only(sql)
        parts = []
        tokens = list(sqlparse.parse(sql)[0].flatten())
        for i, token in enumerate(tokens):
            tail = [t.value for t in tokens[i+1:] if not t.is_whitespace][:3]
            if token.ttype in T.Name and token.value == 'fluss' and tail == ['.', 'security', '.']:
                parts.append('fluss_hot')
            elif token.ttype in T.Literal.String.Symbol and token.value.startswith('"'):
                parts.append('`' + token.value[1:-1].replace(chr(34)*2, chr(34)).replace('`', '``') + '`')
            else:
                parts.append(token.value)
        return ''.join(parts)

    @staticmethod
    def _adapt_sql_to_iceberg(sql):
        # A failed HOT query is not equivalent to an archive query. In particular,
        # event COUNT(*) must never substitute for incident-grain gold statistics.
        return require_read_only(sql)

    # ── Public layer query methods ─────────────────────────────────────────────

    def query_fluss(self, sql: str, timeout: int = 30) -> List[Dict[str, Any]]:
        """Query HOT layer (Fluss) via Flink SQL Gateway.

        Uses a cached session to avoid 3 DDL roundtrips (CREATE CATALOG + USE + USE)
        on every call. Falls back to fresh session on catalog/session errors.

        Fluss queries run as unbounded streaming aggregations (BATCH mode unsupported
        for full table scans). We cap the polling deadline at FLUSS_MAX_TIMEOUT so the
        caller gets the latest streaming aggregate rather than waiting indefinitely.
        _exec_flink_statement returns `latest_agg_rows` when the deadline expires.
        """
        # Fluss streaming aggregates stabilise in ~10s; 45s cap keeps latency reasonable
        FLUSS_MAX_TIMEOUT = 45
        fluss_timeout = min(timeout, FLUSS_MAX_TIMEOUT)

        # Cancel zombie 'collect' jobs before submitting new query to ensure task slots
        # Operations are cleaned up by their owning request.

        logger.info(f"Querying Fluss (HOT): {sql[:100]}... (timeout={fluss_timeout}s)")

        import re as _re
        flink_sql = self._adapt_sql_for_flink_hot(sql)


        gateway_url = f"http://{self.flink_gateway_host}:{self.flink_gateway_port}"
        _session_errors = (
            "catalog_not_found", "does not exist", "session", "not found",
            "no resource", "noresource", "could not acquire",
        )

        for attempt in range(2):
            try:
                session_id = self._ensure_fluss_session(init_timeout=60)
                return self._exec_flink_statement(session_id, flink_sql, gateway_url, fluss_timeout)
            except Exception as e:
                err_lower = str(e).lower()
                if attempt == 0 and any(x in err_lower for x in _session_errors):
                    logger.warning(
                        f"Fluss query failed (attempt {attempt+1}), invalidating session: {e}"
                    )
                    # Invalidate cached session so next attempt creates fresh one
                    self._fluss_session_id = None
                    time.sleep(2)
                    continue
                raise

    def query_paimon(self, sql: str, timeout: int = 30) -> List[Dict[str, Any]]:
        """Query WARM layer (Paimon) via Trino native paimon catalog.

        Uses paimon-trino-440 connector. Table refs must be fully-qualified:
        paimon.security.violence_incidents, paimon.security.daily_incident_stats, etc.
        """
        import re as _re
        # Trino uses ANSI double-quotes for identifiers; convert MySQL/Flink-style backticks
        sql = _re.sub(r'`([^`]+)`', r'"\1"', sql)
        logger.info(f"Querying Paimon (WARM) via Trino: {sql[:100]}...")
        return self._query_trino(sql, catalog="paimon", schema="security", timeout=timeout)

    def query_iceberg(self, sql: str, timeout: int = 30) -> List[Dict[str, Any]]:
        """Query COLD layer (Iceberg) via Trino."""
        import re as _re
        logger.info(f"Querying Iceberg (COLD): {sql[:100]}...")
        sql = self._adapt_sql_to_iceberg(sql)
        # Trino uses ANSI double-quotes; convert backtick identifiers
        sql = _re.sub(r'`([^`]+)`', r'"\1"', sql)
        return self._query_trino(sql, catalog="iceberg", schema="security", timeout=timeout)

    def route_query(
        self,
        sql: str,
        layer: DataLayer,
        timeout: int = 30
    ) -> List[Dict[str, Any]]:
        """Route query to the correct layer with Iceberg fallback."""
        require_read_only(sql)
        layer_str = str(layer).upper() if layer else ''
        if not self._query_slots.acquire(timeout=timeout):
            raise TimeoutError('Analytical query capacity exhausted')
        try:
            if 'FLUSS' in layer_str:
                return self.query_fluss(sql, timeout)
            if 'PAIMON' in layer_str:
                return self.query_paimon(sql, timeout)
            if 'ICEBERG' in layer_str:
                return self.query_iceberg(sql, timeout)
            raise ValueError(f'Invalid data layer: {layer}')
        finally:
            self._query_slots.release()

    def query_union_all_layers(self) -> List[Dict[str, Any]]:
        """Federated read across all 3 layers, merged and sorted by time.

        HOT  → last 1h from Fluss via Flink SQL Gateway
        WARM → 1h–7d from Paimon via Trino
        COLD → 7d+ from Iceberg via Trino (last 20 rows)

        Returns combined list sorted by timestamp descending, max 20 rows total.
        """
        HOT_SQL = """
            SELECT 'HOT' AS layer, camera_id,
                   CAST(risk_score AS VARCHAR) AS score,
                   CAST(`timestamp` AS VARCHAR) AS event_time
            FROM hot_violence_alerts
            WHERE `timestamp` > LOCALTIMESTAMP - INTERVAL '1' HOUR
            ORDER BY `timestamp` DESC
            LIMIT 10
        """
        WARM_SQL = """
            SELECT 'WARM' AS layer, camera_id,
                   CAST(risk_score AS VARCHAR) AS score,
                   CAST(timestamp AS VARCHAR) AS event_time
            FROM paimon.security.violence_incidents
            WHERE timestamp >= NOW() - INTERVAL '7' DAY
            ORDER BY timestamp DESC
            LIMIT 10
        """
        COLD_SQL = """
            SELECT 'COLD' AS layer, camera_id,
                   CAST(risk_score AS VARCHAR) AS score,
                   CAST(timestamp AS VARCHAR) AS event_time
            FROM iceberg.security.historical_violence_incidents
            ORDER BY timestamp DESC
            LIMIT 10
        """

        results: List[Dict[str, Any]] = []

        for label, query_fn, sql in [
            ("HOT",  self.query_fluss,   HOT_SQL),
            ("WARM", self.query_paimon,  WARM_SQL),
            ("COLD", self.query_iceberg, COLD_SQL),
        ]:
            try:
                rows = query_fn(sql, timeout=60)
                results.extend(rows)
                logger.info(f"Union {label}: {len(rows)} rows")
            except Exception as e:
                logger.warning(f"Union {label} layer failed (skipped): {e}")

        results.sort(key=lambda r: str(r.get("event_time", "")), reverse=True)
        return results[:20]

    def health_check(self) -> Dict[str, bool]:
        """Check health of all data layers."""
        health = {"fluss": False, "paimon": False, "iceberg": False}

        try:
            self.query_fluss("SELECT 1", timeout=10)
            health["fluss"] = True
        except Exception as e:
            logger.warning(f"Fluss health check failed: {e}")

        try:
            self._query_trino(
                "SELECT incident_id FROM paimon.security.violence_incidents LIMIT 1",
                catalog="paimon", schema="security", timeout=15,
            )
            health["paimon"] = True
        except Exception as e:
            logger.warning(f"Paimon health check failed: {e}")

        try:
            self.query_iceberg(
                "SELECT COUNT(*) FROM iceberg.security.historical_violence_incidents LIMIT 1",
                timeout=10
            )
            health["iceberg"] = True
        except Exception as e:
            logger.warning(f"Iceberg health check failed: {e}")

        return health
