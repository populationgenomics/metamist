import datetime
import os
import time
import traceback
from contextlib import asynccontextmanager

import sentry_sdk
from fastapi import APIRouter, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import ValidationError
from starlette.responses import FileResponse, RedirectResponse, Response

from api import routes
from api.graphql.schema import MetamistGraphQLRouter
from api.settings import (
    PROFILE_REQUESTS,
    PROFILE_REQUESTS_OUTPUT,
    SENTRY_DSN,
    SKIP_DATABASE_CONNECTION,
    SM_ENVIRONMENT,
)
from api.utils.exceptions import determine_code_from_error
from api.utils.mirror import MirrorContext, mirror
from api.utils.openapi import get_openapi_schema_func
from db.python.connect import SMConnections
from db.python.utils import get_logger


# This tag is automatically updated by bump-my-version
_VERSION = '8.1.0'


logger = get_logger()

STATIC_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'public')  # noqa: PTH118, PTH120

static_dir_exists = os.path.exists(STATIC_DIR)  # noqa: PTH110


@asynccontextmanager
async def app_lifespan(_: FastAPI):
    """
    Context manager for the app lifecycle. This is useful for running
    code before and after the app is started. This is used by the
    `run` command.
    """
    postgres_pool = SMConnections.get_postgres_pool()

    try:
        if not SKIP_DATABASE_CONNECTION:
            await postgres_pool.open()
        yield
    finally:
        await mirror.close()
        if not SKIP_DATABASE_CONNECTION:
            await postgres_pool.close()


if SENTRY_DSN:
    sentry_sdk.init(
        dsn=SENTRY_DSN,
        environment=SM_ENVIRONMENT,
        release=_VERSION,
        traces_sample_rate=1.0,
        profile_session_sample_rate=1.0,
        profile_lifecycle='trace',
    )

app = FastAPI(lifespan=app_lifespan)


if PROFILE_REQUESTS:
    from pyinstrument import Profiler
    from pyinstrument.renderers.speedscope import SpeedscopeRenderer

    @app.middleware('http')
    async def profile_request(request: Request, call_next):
        """optional profiling for http requests"""
        profiler = Profiler(async_mode='enabled')
        profiler.start()
        resp = await call_next(request)
        profiler.stop()

        if 'text' in PROFILE_REQUESTS_OUTPUT:
            text_output = profiler.output_text()
            print(text_output)

        timestamp = (
            datetime.datetime.now().replace(microsecond=0).isoformat().replace(':', '-')
        )

        if 'json' in PROFILE_REQUESTS_OUTPUT:
            os.makedirs('profiles', exist_ok=True)  # noqa: PTH103
            json = profiler.output(renderer=SpeedscopeRenderer())

            with open(f'profiles/{timestamp}.json', 'w') as file:  # noqa: PTH123
                file.write(json)
                file.close()

        if 'html' in PROFILE_REQUESTS_OUTPUT:
            os.makedirs('profiles', exist_ok=True)  # noqa: PTH103
            html = profiler.output_html()
            with open(f'profiles/{timestamp}.html', 'w') as file:  # noqa: PTH123
                file.write(html)
                file.close()

        return resp


if SM_ENVIRONMENT == 'local':
    app.add_middleware(
        CORSMiddleware,
        allow_origins=['*'],
        allow_credentials=True,
        allow_methods=['*'],
        allow_headers=['*'],
    )


class SPAStaticFiles(StaticFiles):
    """
    https://stackoverflow.com/a/68363904
    """

    async def get_response(self, path: str, scope):
        """
        Overide get response to server index.html if file isn't found
        (to make single-page-app work correctly)
        """
        response = await super().get_response(path, scope)
        if response.status_code == 404 and not path.startswith('api'):  # noqa: PLR2004
            # server index.html if can't find existing resource
            response = await super().get_response('index.html', scope)
        return response


@app.middleware('http')
async def add_process_time_header(request: Request, call_next):
    """Add X-Process-Time to all requests for logging"""
    start_time = time.time()
    response = await call_next(request)
    process_time = time.time() - start_time
    response.headers['X-Process-Time'] = f'{round(process_time * 1000, 1)}ms'
    return response


async def _buffer_response_body(response) -> bytes:
    """
    Get response body as bytes to allow for comparison
    """
    # Responses will generally have a body_iterator, it is only in the case of handled
    # exceptions which produce a JSONResponse that they will just have `body`
    if hasattr(response, 'body_iterator'):
        chunks = [chunk async for chunk in response.body_iterator]
        return b''.join(
            c if isinstance(c, bytes) else c.encode(response.charset) for c in chunks
        )
    return getattr(response, 'body', b'') or b''


def _rebuild_response(response, body: bytes) -> Response:
    """Rebuild a Response placing the buffered body as response content."""
    rebuilt = Response(
        content=body,
        status_code=response.status_code,
        headers=dict(response.headers),
        media_type=response.media_type,
    )
    rebuilt.background = response.background
    return rebuilt


# Middleware to handle mirroring or proxying of requests to new server
# This is registered last so this middleware will see the response just before
# it would be sent back to the client after all other middleware has been applied.
@app.middleware('http')
async def mirror_and_capture(request: Request, call_next):
    """
    Handle the two mirror serve-from modes.

    In serve_from_new mode the new server is primary and the this server is a transparent
    reverse-proxy. Every API request is forwarded to the new server and its response is
    returned without any additional processing.
    In serve_from_old mode the old server is primary and mirrors requests to the new
    server in the background so responses can be compared without impacting response time.
    """
    path = request.scope['path']
    method = request.method

    # When in serve from new mode the new server is primary. Requests are either
    # proxied to the new server and returned from there, or a redirect is returned.
    # Urls are redirected if it doesn't make sense to proxy them, eg. for urls that would
    # always be loaded in a web browser.
    if mirror.enabled and mirror.serve_from_new:
        if not mirror.is_api_request(method, path):
            logger.info(f'mirror: redirect to new for {method} {path}')
            return RedirectResponse(
                url=mirror.target_url(path, request.url.query), status_code=302
            )
        ctx = MirrorContext(
            method=method,
            path=path,
            query=request.url.query,
            req_headers=dict(request.headers),
            req_body=await request.body(),
        )
        return await mirror.proxy_to_new(ctx)

    # If in serve from old mode, and the mirror is disabled or the path isn't api or
    # is in the deny list - then just continue processing the request on the old server
    if not (mirror.enabled and mirror.should_mirror(method, path)):
        return await call_next(request)

    # Finally, if in serve from old mode, the old server (this server) handles the
    # request primarily, and a response is returned as soon as available. Then
    # in the background the request is proxied to the new server and both responses are
    # recorded to the proxy diff bucket.

    # Build the mirror context, capturing the request body before `call_next` consumes it.
    ctx = MirrorContext(
        method=method,
        path=path,
        query=request.url.query,
        req_headers=dict(request.headers),
        req_body=await request.body(),
    )
    old_response = await call_next(request)
    old_body = await _buffer_response_body(old_response)
    ctx.old_status = old_response.status_code
    ctx.old_body = old_body
    mirror.schedule_capture(ctx)
    return _rebuild_response(old_response, old_body)


@app.exception_handler(404)
async def not_found(request, exc):
    """
    New version of FastAPI not fires this method for 404 errors
    """
    if static_dir_exists:
        return FileResponse(STATIC_DIR + '/index.html')

    return request, exc


@app.exception_handler(Exception)
async def exception_handler(request: Request, e: Exception):
    """Generic exception handler"""
    add_stacktrace = True
    description: str

    if isinstance(e, HTTPException):
        code = e.status_code
        name = e.detail
        description = str(e)
    elif isinstance(e, ValidationError):
        # for whatever reason, calling str(e) here fails
        code = 500
        name = 'ValidationError'
        description = str(e.args)
    else:
        code = determine_code_from_error(e)
        name = str(type(e).__name__)
        description = str(e)

    base_params = {'name': name, 'description': description}

    if add_stacktrace:
        st = traceback.format_exc()
        base_params['stacktrace'] = st

    response = JSONResponse(
        status_code=code,
        content=base_params,
    )

    # https://github.com/tiangolo/fastapi/issues/457#issuecomment-851547205
    # FastAPI doesn't run middleware on exception, but if we make a non-GET/INFO
    # request, then we lose CORS and hence lose the exception in the body of the
    # response. Grab it manually, and explicitly allow origin if so.
    middlewares = [
        m
        for m in app.user_middleware
        if isinstance(m, CORSMiddleware) or m.cls == CORSMiddleware
    ]
    if middlewares:
        cors_middleware = middlewares[0]

        request_origin = request.headers.get('origin', '')
        if cors_middleware and '*' in cors_middleware.kwargs['allow_origins']:  # type: ignore
            response.headers['Access-Control-Allow-Origin'] = '*'
        elif (
            cors_middleware
            and request_origin in cors_middleware.kwargs['allow_origins']  # type: ignore
        ):
            response.headers['Access-Control-Allow-Origin'] = request_origin

    return response


# graphql
app.include_router(MetamistGraphQLRouter, prefix='/graphql', include_in_schema=False)

for route in routes.__dict__.values():
    if not isinstance(route, APIRouter):
        continue
    app.include_router(route, prefix='/api/v1')


if static_dir_exists:
    # only allow static files if the static files are available
    app.mount('/', SPAStaticFiles(directory=STATIC_DIR, html=True), name='static')

app.openapi = get_openapi_schema_func(app, _VERSION)


if __name__ == '__main__':
    import logging

    import uvicorn

    logging.getLogger('watchfiles').setLevel(logging.WARNING)
    logging.getLogger('watchfiles.main').setLevel(logging.WARNING)

    uvicorn.run(
        'api.server:app',
        host='0.0.0.0',
        port=int(os.getenv('PORT', '8000')),
        reload=True,
    )
