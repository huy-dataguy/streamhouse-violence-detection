"""Authenticated application API: bounded Redis reads, no per-viewer SQL/AI calls."""
import csv
import httpx
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from redis.asyncio import Redis
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from .auth import Verifier, current_user
from .projection import keys


def load_registry(path):
    with Path(path).open() as source:
        rows = list(csv.DictReader(source))
    return {row['camera_id']: {k: row.get(k) for k in
            ('camera_id', 'city', 'district', 'ward', 'street', 'latitude', 'longitude')}
            for row in rows}


def create_app():
    @asynccontextmanager
    async def lifespan(app):
        app.state.verifier = Verifier()
        app.state.public_origin = os.environ['PUBLIC_ORIGIN'].rstrip('/')
        app.state.registry = load_registry(os.getenv('CAMERA_REGISTRY_FILE', 'data/metadata/camera_registry.csv'))
        app.state.namespace = os.getenv('SERVING_NAMESPACE', 'serving:v1')
        app.state.cache = Redis.from_url(os.environ['REDIS_URL'], decode_responses=True,
                                        socket_timeout=2, socket_connect_timeout=2,
                                        max_connections=100)
        app.state.http = httpx.AsyncClient(timeout=15, follow_redirects=False,
                                          limits=httpx.Limits(max_connections=100, max_keepalive_connections=30))
        yield
        await app.state.http.aclose()
        await app.state.cache.aclose()

    app = FastAPI(title='Violence monitoring serving', version='1.0', lifespan=lifespan)

    @app.exception_handler(RedisError)
    async def unavailable(request, exc):
        from fastapi.responses import JSONResponse
        return JSONResponse({'detail': 'Serving temporarily unavailable'}, status_code=503)

    @app.get('/health/live')
    async def live():
        return {'status': 'ok'}

    @app.get('/health/ready')
    async def ready(request: Request):
        await request.app.state.cache.ping()
        return {'status': 'ready'}

    @app.post('/api/v1/session')
    async def session(request: Request, response: Response, user=Depends(current_user)):
        auth = request.headers.get('authorization', '')
        if not auth.startswith('Bearer '):
            raise HTTPException(401, 'Bearer token required')
        token = auth[7:]
        _, claims = await run_in_threadpool(request.app.state.verifier.verify, token)
        response.set_cookie('access_token', token, httponly=True, samesite='strict',
                            secure=request.app.state.public_origin.startswith('https://'),
                            max_age=max(0, int(claims['exp'] - time.time())), path='/')
        return {'role': user.role}

    @app.delete('/api/v1/session')
    async def logout(response: Response, user=Depends(current_user)):
        response.delete_cookie('access_token', path='/')
        return {'status': 'signed_out'}

    @app.get('/api/v1/me')
    async def me(user=Depends(current_user)):
        return {'subject': user.subject, 'role': user.role, 'can_admin': user.role == 'admin' and '*' in user.camera_ids}

    @app.get('/api/v1/cameras')
    async def cameras(request: Request, offset: int = Query(0, ge=0),
                      limit: int = Query(50, ge=1, le=100), user=Depends(current_user)):
        registry = request.app.state.registry
        allowed = [c for c in sorted(registry) if user.allows(c)]
        selected = allowed[offset:offset + limit]
        pipe = request.app.state.cache.pipeline(transaction=False)
        for camera in selected:
            pipe.get(keys(camera, request.app.state.namespace)[0])
        values = await pipe.execute() if selected else []
        now = time.time() * 1000
        items = []
        for camera, value in zip(selected, values):
            latest = json.loads(value) if value else None
            age = (now - latest['event_time_ms']) / 1000 if latest else None
            fresh = age is not None and -1 <= age <= float(os.getenv('CAMERA_STALE_SECONDS', '15'))
            if latest:
                latest.pop('frame_url', None)
            items.append({**registry[camera], 'state': ('violent' if latest['is_violent'] else 'normal') if fresh else 'unknown',
                          'age_seconds': age, 'latest': latest})
        return {'items': items, 'total': len(allowed), 'next_offset': offset + limit if offset + limit < len(allowed) else None}

    @app.get('/api/v1/detections')
    async def detections(request: Request, camera_id: str, limit: int = Query(50, ge=1, le=100),
                         offset: int = Query(0, ge=0, le=500), user=Depends(current_user)):
        if camera_id not in request.app.state.registry or not user.allows(camera_id):
            raise HTTPException(404, 'Camera not found')
        _, index, events = keys(camera_id, request.app.state.namespace)
        ids = await request.app.state.cache.zrevrange(index, offset, offset + limit - 1)
        values = await request.app.state.cache.hmget(events, ids) if ids else []
        items = [json.loads(v) for v in values if v]
        for item in items:
            # Evidence retrieval must be authenticated; never expose public object URLs.
            item['has_evidence'] = bool(item.pop('frame_url', None))
        return {'items': items, 'grain': 'detection_event', 'retention': 'bounded_recent',
                'next_offset': offset + limit if len(ids) == limit and offset + limit <= 500 else None}

    @app.get('/api/v1/admin/status')
    async def status(request: Request, user=Depends(current_user)):
        if user.role != 'admin' or '*' not in user.camera_ids:
            raise HTTPException(403, 'Administrator role required')
        await request.app.state.cache.ping()
        return {'serving': 'ready', 'registered_cameras': len(request.app.state.registry),
                'namespace': request.app.state.namespace}

    from .gateway import mount_gateway
    mount_gateway(app)
    return app


app = create_app()
