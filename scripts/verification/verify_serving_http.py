"""HTTP smoke against the explicitly started loopback OIDC and serving fixtures.

Never points at production; never writes credentials to the evidence artifact.
Start scripts.serving.tests.oidc_fixture:app on 5011 and serving.app:app on 5010
with fixture issuer/audience/public origin and an isolated Redis namespace.
"""
import base64
import hashlib
import json
import secrets
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx


def main():
    checks = []

    def expect(name, response, status):
        checks.append({'check': name, 'status': response.status_code, 'expected': status})
        assert response.status_code == status, name
        return response

    with httpx.Client(base_url='http://localhost:5010', timeout=10) as client:
        expect('unauthenticated cameras', client.get('/api/v1/cameras'), 401)
        for role in ('user', 'admin'):
            verifier = secrets.token_urlsafe(48)
            challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
            state = secrets.token_urlsafe(16)
            authorization = httpx.get('http://localhost:5011/authorize', params={
                'client_id': 'browser-fixture', 'redirect_uri': 'http://localhost:5173/auth/callback',
                'response_type': 'code', 'state': state, 'code_challenge_method': 'S256',
                'code_challenge': challenge, 'fixture_role': role}, timeout=10)
            expect(role + ' authorization redirect', authorization, 307)
            callback = parse_qs(urlsplit(authorization.headers['location']).query)
            assert callback['state'] == [state]
            token = expect(role + ' PKCE exchange', httpx.post('http://localhost:5011/token', data={
                'grant_type': 'authorization_code', 'code': callback['code'][0],
                'code_verifier': verifier, 'client_id': 'browser-fixture',
                'redirect_uri': 'http://localhost:5173/auth/callback'}, timeout=10), 200).json()['access_token']
            session = expect(role + ' verified session', client.post('/api/v1/session',
                headers={'Authorization': 'Bearer ' + token}), 200)
            assert 'httponly' in session.headers['set-cookie'].lower()
            me = expect(role + ' cookie identity', client.get('/api/v1/me'), 200).json()
            assert me['can_admin'] == (role == 'admin')
            cameras = expect(role + ' scoped cameras', client.get('/api/v1/cameras'), 200).json()
            if role == 'user':
                assert {c['camera_id'] for c in cameras['items']} == {'cam_01', 'cam_02'}
                expect('camera ACL detections', client.get('/api/v1/detections', params={'camera_id': 'cam_03'}), 404)
                expect('camera ACL media', client.get('/media/cam_03/index.m3u8'), 404)
            expect(role + ' administration', client.get('/api/v1/admin/status'), 200 if role == 'admin' else 403)
            expect(role + ' CSRF rejection', client.delete('/api/v1/session'), 403)
            expect(role + ' logout', client.delete('/api/v1/session', headers={'Origin': 'http://localhost:5173'}), 200)
            expect(role + ' session cleared', client.get('/api/v1/me'), 401)
    output = Path(__file__).resolve().parents[2] / 'docs/verification/refactor-v4-http-results.json'
    output.write_text(json.dumps({'at': datetime.now(timezone.utc).isoformat(),
        'scope': 'Synthetic loopback HTTP/OIDC/Redis; no real RTSP, Kafka, GPU or browser',
        'checks': checks}, indent=2) + '\n')
    print(f'{len(checks)} HTTP assertions passed')


if __name__ == '__main__':
    main()
