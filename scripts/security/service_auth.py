"""Legacy APIs are private upstreams, never alternative public serving endpoints."""
import hmac
import os
from starlette.responses import JSONResponse


def protect_service(app):
    @app.middleware('http')
    async def require_gateway(request, call_next):
        # Minimal liveness only; do not expose infrastructure details unauthenticated.
        if request.url.path == '/health/live' and request.method == 'GET':
            return JSONResponse({'status': 'ok'})
        expected = os.getenv('SERVICE_AUTH_TOKEN', '')
        supplied = request.headers.get('x-service-token', '')
        if not expected:
            return JSONResponse({'detail': 'Private service access is not configured'}, status_code=503)
        if not hmac.compare_digest(expected, supplied):
            return JSONResponse({'detail': 'Gateway authentication required'}, status_code=401)
        return await call_next(request)
