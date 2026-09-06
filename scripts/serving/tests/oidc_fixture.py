"""Loopback-only OIDC fixture for browser QA, never part of deployment images.

Run manually with uvicorn scripts.serving.tests.oidc_fixture:app --host 127.0.0.1 --port 5011.
No users or production credentials. Codes are one-use, PKCE is checked.
"""
import base64
import hashlib
import json
import secrets
import time
from urllib.parse import urlencode, parse_qs

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=['http://localhost:5173'], allow_methods=['GET', 'POST'], allow_headers=['*'])
ISSUER = 'http://localhost:5011'
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
CODES = {}


def issue(role='user', audience='monitoring', nonce=None):
    claims = {'sub': 'browser-fixture-' + role, 'iss': ISSUER, 'aud': audience,
              'iat': int(time.time()), 'exp': int(time.time()) + 600,
              'role': role, 'camera_ids': ['*'] if role == 'admin' else ['cam_01', 'cam_02']}
    if nonce: claims['nonce'] = nonce
    return jwt.encode(claims, KEY, algorithm='RS256', headers={'kid': 'browser-fixture'})


@app.get('/.well-known/openid-configuration')
def metadata():
    return {'issuer': ISSUER, 'authorization_endpoint': ISSUER+'/authorize',
            'token_endpoint': ISSUER+'/token', 'jwks_uri': ISSUER+'/jwks',
            'userinfo_endpoint': ISSUER+'/userinfo', 'response_types_supported': ['code'],
            'subject_types_supported': ['public'], 'id_token_signing_alg_values_supported': ['RS256'],
            'code_challenge_methods_supported': ['S256']}


@app.get('/jwks')
def jwks():
    return {'keys': [json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(KEY.public_key())) | {'kid': 'browser-fixture', 'use': 'sig'}]}


@app.get('/authorize')
def authorize(request: Request):
    params = dict(request.query_params)
    if params.get('redirect_uri') != 'http://localhost:5173/auth/callback' or params.get('client_id') != 'browser-fixture':
        raise HTTPException(400, 'Invalid fixture client')
    role = params.get('fixture_role')
    if role not in ('user', 'admin'):
        import html
        choices = ''.join(f'<p><a href="/authorize?{html.escape(urlencode(params | {"fixture_role": r}))}">Đăng nhập fixture {r}</a></p>' for r in ('user', 'admin'))
        return HTMLResponse('<h1>Browser QA identity fixture</h1><p>Chỉ dữ liệu kiểm thử cục bộ</p>' + choices)
    code = secrets.token_urlsafe(32)
    CODES[code] = params | {'expires': time.time() + 60}
    return RedirectResponse(params['redirect_uri'] + '?' + urlencode({'code': code, 'state': params['state']}))


@app.post('/token')
async def token(request: Request):
    body = {k: v[0] for k, v in parse_qs((await request.body()).decode()).items()}
    params = CODES.pop(body.get('code'), None)
    if not params or params['expires'] < time.time(): raise HTTPException(400, 'Invalid code')
    challenge = base64.urlsafe_b64encode(hashlib.sha256(body.get('code_verifier', '').encode()).digest()).decode().rstrip('=')
    if params.get('code_challenge_method') != 'S256' or challenge != params.get('code_challenge'):
        raise HTTPException(400, 'Invalid PKCE')
    role = params['fixture_role']
    return {'access_token': issue(role), 'id_token': issue(role, 'browser-fixture', params.get('nonce')),
            'token_type': 'Bearer', 'expires_in': 600, 'scope': 'openid profile'}


@app.get('/userinfo')
def userinfo(request: Request):
    claims = jwt.decode(request.headers['authorization'][7:], KEY.public_key(), algorithms=['RS256'], audience='monitoring')
    return {'sub': claims['sub']}
