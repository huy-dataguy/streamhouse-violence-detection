"""Protect query meaning and full-result semantics at the serving boundary."""
import pytest
from scripts.chatbot.components.sql_policy import require_read_only
from scripts.chatbot.components.trino_client import TrinoClient


@pytest.mark.parametrize('sql', ['DROP TABLE t; SELECT 1', 'SELECT 1; DELETE FROM t',
    'CREATE TABLE t AS SELECT 1', 'WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x',
    'SELECT * INTO target FROM source'])
def test_mutations_rejected(sql):
    with pytest.raises(ValueError): require_read_only(sql)


def test_literal_keywords_are_not_statements():
    assert require_read_only("SELECT 'DROP TABLE t' AS label")


def test_adapter_preserves_time_violence_order_distinct_limit():
    sql = '''SELECT DISTINCT camera_id, "timestamp" FROM fluss.security.hot_violence_alerts
WHERE "timestamp" > CURRENT_TIMESTAMP - INTERVAL '30' MINUTE AND is_violent = TRUE
ORDER BY "timestamp" DESC LIMIT 1'''
    adapted = TrinoClient._adapt_sql_for_flink_hot(sql)
    assert 'DISTINCT' in adapted and 'LIMIT 1' in adapted
    assert "INTERVAL '30' MINUTE AND is_violent = TRUE" in adapted
    assert 'ORDER BY `timestamp` DESC' in adapted
    assert 'fluss_hot.security.hot_violence_alerts' in adapted


def test_no_aggregate_to_raw_rewrite():
    sql = 'SELECT SUM(total_incidents) FROM paimon.security.camera_stats'
    assert TrinoClient._adapt_sql_to_iceberg(sql) == sql


class Response:
    def __init__(self, value): self.value = value
    def json(self): return self.value
    def raise_for_status(self): pass


def test_gateway_reads_all_pages_and_applies_retractions(monkeypatch):
    import scripts.chatbot.components.trino_client as module
    posts, deletes, gets = [], [], []
    base = 'http://gateway/v1/sessions/s/operations/o/result/'
    pages = [
        {'resultType': 'PAYLOAD', 'nextResultUri': base+'1', 'results': {'columns': [{'name': 'count'}], 'data': [{'fields': [1], 'kind': 'INSERT'}]}},
        {'resultType': 'PAYLOAD', 'nextResultUri': base+'2', 'results': {'data': [{'fields': [1], 'kind': 'UPDATE_BEFORE'}, {'fields': [3], 'kind': 'UPDATE_AFTER'}]}},
        {'resultType': 'PAYLOAD', 'nextResultUri': base+'3', 'results': {'data': [{'fields': [3], 'kind': 'INSERT'}]}},
        {'resultType': 'EOS', 'results': {'data': []}},
    ]
    def post(url, **kwargs): posts.append(url); return Response({'operationHandle': 'o'})
    def get(url, **kwargs): gets.append(url); return Response(pages.pop(0))
    def delete(url, **kwargs): deletes.append(url); return Response({})
    monkeypatch.setattr(module.requests, 'post', post)
    monkeypatch.setattr(module.requests, 'get', get)
    monkeypatch.setattr(module.requests, 'delete', delete)
    result = TrinoClient()._exec_flink_statement('s', 'SELECT 1', 'http://gateway', 5)
    assert result == [{'count': 3}, {'count': 3}]  # SQL bag semantics preserved
    assert gets == [base+str(i) for i in range(4)]
    assert posts[-1].endswith('/operations/o/cancel')
    assert deletes == ['http://gateway/v1/sessions/s/operations/o/close']


def test_gateway_timeout_never_returns_partial_success(monkeypatch):
    import scripts.chatbot.components.trino_client as module
    monkeypatch.setattr(module.requests, 'post', lambda *a, **k: Response({'operationHandle': 'o'}))
    monkeypatch.setattr(module.requests, 'delete', lambda *a, **k: Response({}))
    monkeypatch.setattr(module.requests, 'get', lambda *a, **k: Response({'resultType': 'NOT_READY'}))
    with pytest.raises(TimeoutError, match='incomplete'):
        TrinoClient()._exec_flink_statement('s', 'SELECT 1', 'http://gateway', .01)


def test_missing_layer_never_falls_back_to_unrelated_archive(monkeypatch):
    client = TrinoClient()
    def unavailable(*args): raise TimeoutError('unavailable')
    monkeypatch.setattr(client, 'query_paimon', unavailable)
    monkeypatch.setattr(client, 'query_iceberg', lambda *args: pytest.fail('Must not silently change data coverage'))
    with pytest.raises(TimeoutError): client.route_query('SELECT 1', 'PAIMON')
