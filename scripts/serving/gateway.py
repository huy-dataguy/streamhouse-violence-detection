"""Allowlisted access to private operations and media services."""
import os
import re
from urllib.parse import urlsplit, unquote

import boto3
import httpx
from fastapi import Depends, HTTPException, Request
from fastapi.responses import RedirectResponse, Response, StreamingResponse
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

from .auth import current_user
from .projection import keys

READS = {
    'chatbot': re.compile(r'^(health|api/(recent-incidents|stats|camera-status|layer-counts|latency|union-read|evidence|grafana[^/]*))$'),
    'control': re.compile(r'^api/(pipeline-status|cameras)$'),
    'flink': re.compile(r'^(overview|jobs|jobs/[a-f0-9]{32})$'),
}
WRITES = {'chatbot': re.compile(r'^chat$'),
          'control': re.compile(r'^api/(start|stop|cameras/cam_[A-Za-z0-9_-]+/toggle)$')}


def mount_gateway(app):
    @app.api_route('/api/admin/{service}/{path:path}', methods=['GET', 'POST'])
    async def admin_proxy(service: str, path: str, request: Request, user=Depends(current_user)):
        if user.role != 'admin' or '*' not in user.camera_ids:
            raise HTTPException(403, 'Administrator role required')
        rule = (READS if request.method == 'GET' else WRITES).get(service)
        if not rule or not rule.fullmatch(path):
            raise HTTPException(404, 'Unknown operation')
        target = os.getenv(f'{service.upper()}_INTERNAL_URL')
        if not target:
            raise HTTPException(503, 'Operations service is not configured')
        chunks = []
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > 16384:
                raise HTTPException(413, 'Request too large')
            chunks.append(chunk)
        body = b''.join(chunks)
        try:
            upstream = await request.app.state.http.request(request.method,
                f'{target.rstrip("/")}/{path}', params=request.query_params, content=body,
                headers={'content-type': 'application/json', 'x-service-token': os.getenv('SERVICE_AUTH_TOKEN', '')}, timeout=30)
        except httpx.HTTPError:
            raise HTTPException(502, 'Operations service unavailable')
        return Response(upstream.content, status_code=upstream.status_code,
                        media_type=upstream.headers.get('content-type', 'application/json'))

    @app.get('/media/{camera_id}/{asset:path}')
    async def media(camera_id: str, asset: str, request: Request, user=Depends(current_user)):
        if camera_id not in request.app.state.registry or not user.allows(camera_id):
            raise HTTPException(404, 'Camera not found')
        if not re.fullmatch(r'[A-Za-z0-9_.-]+', asset) or '..' in asset:
            raise HTTPException(404, 'Media not found')
        target = os.getenv('MEDIA_INTERNAL_URL')
        if not target:
            raise HTTPException(503, 'Media service is not configured')
        suffix = os.getenv('MEDIA_STREAM_SUFFIX', '_bbox')
        if not re.fullmatch(r'[A-Za-z0-9_-]*', suffix):
            raise HTTPException(503, 'Invalid media configuration')
        query = {k: v for k, v in request.query_params.items() if k in ('_HLS_msn', '_HLS_part', '_HLS_skip')}
        try:
            upstream = await request.app.state.http.send(request.app.state.http.build_request(
                'GET', f'{target.rstrip("/")}/{camera_id}{suffix}/{asset}', params=query), stream=True)
        except httpx.HTTPError:
            raise HTTPException(502, 'Media unavailable')
        if upstream.status_code != 200:
            await upstream.aclose()
            raise HTTPException(502, 'Media unavailable')
        return StreamingResponse(upstream.aiter_bytes(), media_type=upstream.headers.get('content-type'),
                                 headers={'Cache-Control': 'private, no-store'},
                                 background=BackgroundTask(upstream.aclose))

    @app.get('/api/v1/cameras/{camera_id}/evidence/{event_id}')
    async def evidence(camera_id: str, event_id: str, request: Request, user=Depends(current_user)):
        if camera_id not in request.app.state.registry or not user.allows(camera_id):
            raise HTTPException(404, 'Camera not found')
        import json
        record = await request.app.state.cache.hget(keys(camera_id, request.app.state.namespace)[2], event_id)
        url = json.loads(record).get('frame_url') if record else None
        if not url:
            raise HTTPException(404, 'Evidence not available')
        # Only sign objects within this camera's evidence prefix, never arbitrary URLs.
        object_path = unquote(urlsplit(url).path).lstrip('/')
        prefix = f'evidence-frames/{camera_id}/'
        if not object_path.startswith(prefix) or '..' in object_path.split('/'):
            raise HTTPException(404, 'Evidence reference invalid')
        endpoint = os.getenv('S3_PUBLIC_ENDPOINT_URL')
        if not endpoint:
            raise HTTPException(503, 'Evidence service is not configured')

        def sign():
            client = boto3.client('s3', endpoint_url=endpoint,
                aws_access_key_id=os.environ['S3_ACCESS_KEY'], aws_secret_access_key=os.environ['S3_SECRET_KEY'],
                region_name=os.getenv('S3_REGION', 'us-east-1'))
            return client.generate_presigned_url('get_object', Params={'Bucket': 'evidence-frames',
                'Key': object_path[len('evidence-frames/'):]}, ExpiresIn=60)

        signed = await run_in_threadpool(sign)
        return RedirectResponse(signed, headers={'Cache-Control': 'private, no-store'})
