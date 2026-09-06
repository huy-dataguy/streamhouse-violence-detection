from fastapi import FastAPI
from fastapi.testclient import TestClient
from scripts.security.service_auth import protect_service


def test_legacy_service_cannot_bypass_gateway(monkeypatch):
    app = FastAPI()
    @app.post('/api/stop')
    def stop(): return {'called': True}
    protect_service(app)
    with TestClient(app) as client:
        monkeypatch.delenv('SERVICE_AUTH_TOKEN', raising=False)
        assert client.post('/api/stop').status_code == 503
        monkeypatch.setenv('SERVICE_AUTH_TOKEN', 'test-internal-only')
        assert client.post('/api/stop').status_code == 401
        assert client.post('/api/stop', headers={'X-Service-Token': 'wrong'}).status_code == 401
        assert client.post('/api/stop', headers={'X-Service-Token': 'test-internal-only'}).status_code == 200
        assert client.get('/health/live').json() == {'status': 'ok'}
