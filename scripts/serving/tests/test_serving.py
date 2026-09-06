"""Real Redis + RSA/JWKS verification; isolated namespace, no FLUSHDB."""
import json
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from redis import Redis

from scripts.serving.app import create_app
from scripts.serving.projection import project, keys


@pytest.fixture
def runtime(monkeypatch):
    url = os.environ.get('TEST_REDIS_URL')
    if not url:
        pytest.skip('Set TEST_REDIS_URL to an isolated Redis instance')
    cache = Redis.from_url(url, decode_responses=True)
    cache.ping()
    namespace = 'test:' + uuid4().hex
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private.public_key())) | {'kid': 'test', 'use': 'sig'}

    class JWKS(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.send_header('Content-Type', 'application/json'); self.end_headers()
            self.wfile.write(json.dumps({'keys': [jwk]}).encode())
        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), JWKS)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    for key, value in {'OIDC_ISSUER': 'https://issuer.test', 'OIDC_AUDIENCE': 'monitoring',
        'OIDC_JWKS_URL': f'http://127.0.0.1:{server.server_port}/jwks',
        'REDIS_URL': url, 'PUBLIC_ORIGIN': 'http://testserver', 'SERVING_NAMESPACE': namespace, 'API_REQUESTS_PER_MINUTE': '10000'}.items():
        monkeypatch.setenv(key, value)

    def token(**overrides):
        claims = {'sub': namespace, 'iss': 'https://issuer.test', 'aud': 'monitoring',
                  'iat': int(time.time()), 'exp': int(time.time()) + 300, 'role': 'user', 'camera_ids': ['cam_01']} | overrides
        return jwt.encode(claims, private, algorithm='RS256', headers={'kid': 'test'})

    with TestClient(create_app()) as client:
        yield client, cache, namespace, token
    for key in cache.scan_iter(f'{namespace}:*'):
        cache.delete(key)
    import hashlib
    cache.delete('serving:rate:' + hashlib.sha256(namespace.encode()).hexdigest())
    cache.close(); server.shutdown(); server.server_close(); thread.join(timeout=2)


def event(identity='e1', camera='cam_01', ts=None, **extra):
    return {'event_id': identity, 'camera_id': camera, 'timestamp': datetime.fromtimestamp(ts or time.time(), timezone.utc).isoformat(),
            'is_valid': True, 'is_violent': True, 'risk_score': .9, 'confidence': .9} | extra


def test_dedup_order_enrichment_and_bounds(runtime):
    _, cache, namespace, _ = runtime
    now = time.time()
    first = event(ts=now)
    for _ in range(3): project(cache, first, namespace=namespace)
    assert cache.zcard(keys('cam_01', namespace)[1]) == 1
    project(cache, event('old', ts=now - 20), namespace=namespace)
    assert json.loads(cache.get(keys('cam_01', namespace)[0]))['event_id'] == 'e1'
    project(cache, first | {'frame_url': 'http://object/evidence-frames/cam_01/e1.jpg'}, namespace=namespace)
    project(cache, first, namespace=namespace)
    assert json.loads(cache.get(keys('cam_01', namespace)[0]))['frame_url'].endswith('e1.jpg')
    for i in range(10): project(cache, event(str(i), ts=now + i), namespace=namespace, max_events=3)
    assert cache.zcard(keys('cam_01', namespace)[1]) == 3
    assert cache.hlen(keys('cam_01', namespace)[2]) == 3


def test_camera_scope_and_admin_are_enforced_server_side(runtime):
    client, cache, ns, token = runtime
    project(cache, event(), namespace=ns)
    project(cache, event(camera='cam_02'), namespace=ns)
    assert client.get('/api/v1/cameras').status_code == 401
    client.headers['Authorization'] = 'Bearer ' + token()
    assert [c['camera_id'] for c in client.get('/api/v1/cameras').json()['items']] == ['cam_01']
    assert client.get('/api/v1/detections?camera_id=cam_02').status_code == 404
    assert client.get('/api/v1/admin/status').status_code == 403
    assert client.post('/api/admin/control/api/stop').status_code == 403
    assert client.get('/media/cam_02/index.m3u8').status_code == 404
    client.headers['Authorization'] = 'Bearer ' + token(role='admin')
    assert client.get('/api/v1/admin/status').status_code == 403
    client.headers['Authorization'] = 'Bearer ' + token(role='admin', camera_ids=['*'])
    assert client.get('/api/v1/admin/status').status_code == 200
    assert client.post('/api/admin/flink/jobs').status_code == 404
    client.headers['Authorization'] = 'Bearer ' + token(role='admin')
    # Admin role alone does not imply access to every camera.
    assert client.get('/api/v1/detections?camera_id=cam_02').status_code == 404


@pytest.mark.parametrize('claims', [{'exp': 1}, {'aud': 'another-app'}, {'iss': 'https://evil.test'},
    {'role': 'superuser'}, {'camera_ids': '*'}])
def test_bad_tokens_rejected(runtime, claims):
    client, _, _, token = runtime
    assert client.get('/api/v1/me', headers={'Authorization': 'Bearer ' + token(**claims)}).status_code == 401


def test_stale_unknown_and_response_has_no_raw_payload(runtime):
    client, cache, ns, token = runtime
    project(cache, event(ts=time.time() - 300, metadata={'thumbnail': 'secret'}, frame_url='http://private'), namespace=ns)
    client.headers['Authorization'] = 'Bearer ' + token()
    camera = client.get('/api/v1/cameras').json()['items'][0]
    assert camera['state'] == 'unknown'
    assert 'metadata' not in camera['latest'] and 'frame_url' not in camera['latest']
    response = client.get('/api/v1/detections?camera_id=cam_01').json()
    assert response['grain'] == 'detection_event'
    assert 'frame_url' not in response['items'][0]
    assert client.get('/api/v1/detections?camera_id=cam_01&limit=10000').status_code == 422


def test_session_cookie_and_csrf(runtime):
    client, _, _, token = runtime
    assert client.post('/api/v1/session', headers={'Authorization': 'Bearer ' + token()}).status_code == 200
    assert client.get('/api/v1/me').status_code == 200
    assert client.delete('/api/v1/session', headers={'Origin': 'https://other.test'}).status_code == 403
    assert client.delete('/api/v1/session', headers={'Origin': 'http://testserver'}).status_code == 200
    assert client.get('/api/v1/me').status_code == 401


def test_kafka_commit_is_partition_specific_and_follows_redis_ack(runtime):
    from types import SimpleNamespace
    from scripts.serving.consumer import project_message
    from kafka import TopicPartition
    from kafka.structs import OffsetAndMetadata
    _, cache, ns, _ = runtime
    class Consumer:
        def __init__(self): self.commits = []
        def commit(self, offsets): self.commits.append(offsets)
    consumer = Consumer()
    msg = SimpleNamespace(topic='valid', partition=2, offset=40, leader_epoch=7,
                          value=json.dumps(event(event_type='FIGHTING')).encode())
    project_message(cache, consumer, msg, namespace=ns)
    assert consumer.commits == [{TopicPartition('valid', 2): OffsetAndMetadata(41, '', 7)}]
    class Unavailable:
        def eval(self, *_): raise ConnectionError('Redis unavailable')
    with pytest.raises(ConnectionError): project_message(Unavailable(), consumer, msg)
    assert len(consumer.commits) == 1
