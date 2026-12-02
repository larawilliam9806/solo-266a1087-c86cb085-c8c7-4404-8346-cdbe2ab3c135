"""FastAPI time gateway with a browser demo for the sample sources.

Endpoints
---------
GET  /                      demo page
GET  /api/state             gateway + both sample sources + recent rounds/stamps
GET  /api/time              issue one timestamp now (503 before first calibration)
POST /api/probe             force one probe round now
POST /api/source/{name}     set skew/delay/stopped for ``primary`` or ``secondary``
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .gateway import Endpoint, GatewayClock, NotCalibrated
from .sources import SampleSource, build_default_sources


STATIC_DIR = Path(__file__).parent / "static"
PRIMARY_HOST = os.environ.get("PRIMARY_HOST", "127.0.0.1")
PRIMARY_PORT = int(os.environ.get("PRIMARY_PORT", "12345"))
SECONDARY_HOST = os.environ.get("SECONDARY_HOST", "127.0.0.1")
SECONDARY_PORT = int(os.environ.get("SECONDARY_PORT", "12346"))
SECONDARY_SKEW = float(os.environ.get("SECONDARY_SKEW", "-2.0"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "1.0"))
PROBE_INTERVAL = float(os.environ.get("PROBE_INTERVAL", "1.0"))


class SourceConfig(BaseModel):
    skew_seconds: float | None = Field(default=None, ge=-60.0, le=60.0)
    delay_seconds: float | None = Field(default=None, ge=0.0, le=30.0)
    stopped: bool | None = None


def create_app(
    *,
    primary_source: SampleSource | None = None,
    secondary_source: SampleSource | None = None,
    start_probing: bool = True,
) -> FastAPI:
    """Build the app, optionally with injected sources (used by tests)."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        primary_source.start()
        secondary_source.start()
        if start_probing:
            gateway.start()
        try:
            yield
        finally:
            gateway.stop()
            primary_source.stop()
            secondary_source.stop()

    app = FastAPI(title="Time Gateway", version="1.0", lifespan=lifespan)

    if primary_source is None or secondary_source is None:
        primary_source, secondary_source = build_default_sources(
            PRIMARY_HOST,
            PRIMARY_PORT,
            SECONDARY_HOST,
            SECONDARY_PORT,
            secondary_skew=SECONDARY_SKEW,
        )

    # Sources are started by the lifespan handler.  Callers that need the port
    # of a source bound to port 0 (tests) start it before handing it in; start()
    # is idempotent, so the lifespan will not rebind it.
    if primary_source.port == 0 or secondary_source.port == 0:
        raise ValueError(
            "sources bound to port 0 must be started before create_app()"
        )

    gateway = GatewayClock(
        Endpoint("primary", primary_source.host, primary_source.port),
        Endpoint("secondary", secondary_source.host, secondary_source.port),
        probe_timeout=PROBE_TIMEOUT,
        probe_interval=PROBE_INTERVAL,
    )
    app.state.primary_source = primary_source
    app.state.secondary_source = secondary_source
    app.state.gateway = gateway

    @app.get("/")
    def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    def _source(name: str) -> SampleSource:
        if name == "primary":
            return primary_source
        if name == "secondary":
            return secondary_source
        raise HTTPException(status_code=404, detail="unknown source")

    @app.get("/api/time")
    def api_time() -> dict:
        try:
            stamp = gateway.issue()
        except NotCalibrated:
            raise HTTPException(
                status_code=503,
                detail="time gateway is not calibrated yet; try again shortly",
            )
        return stamp.as_dict()

    @app.get("/api/state")
    def api_state() -> dict:
        return {
            "gateway": gateway.status(),
            "sources": {
                "primary": primary_source.state_snapshot(),
                "secondary": secondary_source.state_snapshot(),
            },
            "rounds": gateway.rounds(limit=60),
            "issued": gateway.issued(limit=60),
        }

    @app.post("/api/probe")
    def api_probe() -> dict:
        record = gateway.run_round()
        return {
            "chosen": record.chosen,
            "reason": record.reason,
            "calibration": record.calibration,
            "primary": {
                "ok": record.primary.ok,
                "offset": record.primary.offset,
                "rtt": record.primary.rtt,
            },
            "secondary": {
                "ok": record.secondary.ok,
                "offset": record.secondary.offset,
                "rtt": record.secondary.rtt,
            },
        }

    @app.post("/api/source/{name}")
    def api_configure_source(name: str, config: SourceConfig) -> dict:
        source = _source(name)
        source.configure(
            skew_seconds=config.skew_seconds,
            delay_seconds=config.delay_seconds,
            stopped=config.stopped,
        )
        return source.state_snapshot()

    return app


app = create_app()
