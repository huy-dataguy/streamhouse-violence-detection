"""OIDC verification and camera grants. No development auth bypass."""
from dataclasses import dataclass
import os
import hashlib

import jwt
from fastapi import HTTPException, Request
from starlette.concurrency import run_in_threadpool


@dataclass(frozen=True)
class Principal:
    subject: str
    role: str
    camera_ids: frozenset[str]

    def allows(self, camera_id):
        return camera_id in self.camera_ids or '*' in self.camera_ids


def principal_from_claims(claims):
    role = claims.get('role', 'user')
    cameras = claims.get('camera_ids', [])
    if role not in ('user', 'admin') or not isinstance(cameras, list) or len(cameras) > 10000:
        raise ValueError('Invalid authorization claims')
    if any(not isinstance(c, str) for c in cameras):
        raise ValueError('Invalid camera grants')
    if not isinstance(claims.get('sub'), str) or not claims['sub']:
        raise ValueError('Invalid subject')
    return Principal(claims['sub'], role, frozenset(cameras))


class Verifier:
    def __init__(self):
        self.issuer = os.environ['OIDC_ISSUER']
        self.audience = os.environ['OIDC_AUDIENCE']
        self.jwks = jwt.PyJWKClient(os.environ['OIDC_JWKS_URL'], timeout=5)

    def verify(self, token):
        key = self.jwks.get_signing_key_from_jwt(token)
        claims = jwt.decode(token, key.key, algorithms=['RS256'],
                            issuer=self.issuer, audience=self.audience,
                            options={'require': ['exp', 'iat', 'iss', 'aud', 'sub']})
        return principal_from_claims(claims), claims


async def current_user(request: Request):
    auth = request.headers.get('authorization', '')
    token = auth[7:] if auth.startswith('Bearer ') else request.cookies.get('access_token')
    if not token:
        raise HTTPException(401, 'Authentication required')
    try:
        principal, _ = await run_in_threadpool(request.app.state.verifier.verify, token)
    except (jwt.PyJWTError, ValueError):
        raise HTTPException(401, 'Invalid or expired access token')
    if request.method not in ('GET', 'HEAD', 'OPTIONS') and not auth.startswith('Bearer '):
        if request.headers.get('origin') != request.app.state.public_origin:
            raise HTTPException(403, 'Same-origin request required')
    if request.url.path.startswith('/api/'):
        key = 'serving:rate:' + hashlib.sha256(principal.subject.encode()).hexdigest()
        count = await request.app.state.cache.eval(
            "local n=redis.call('INCR', KEYS[1]); if n==1 then redis.call('EXPIRE', KEYS[1], 60) end; return n",
            1, key)
        if count > int(os.getenv('API_REQUESTS_PER_MINUTE', '120')):
            raise HTTPException(429, 'Request limit exceeded', headers={'Retry-After': '60'})
    return principal
