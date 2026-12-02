"""FastAPI time gateway with a browser demo for the sample sources.

Endpoints
---------
GET  /                      demo page
GET  /api/state             gateway + both sample sources + recent rounds/stamps
GET  /api/time              issue one timestamp now (503 before first calibration)
GET  /api/forensics         download a JSON evidence package for an inclusive
                            continuous issuance-number range
POST /api/probe             force one probe round now
POST /api/source/{name}     set skew/delay/stopped for ``primary`` or ``secondary``
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .forensics import ForensicRangeUnavailable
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
# Rolling-table capacities.  The shipped Compose file leaves these at the
# original defaults (500/500); they are overridable mainly for fast self-tests.
HISTORY_LIMIT = int(os.environ.get("HISTORY_LIMIT", "500"))
ISSUED_LOG_LIMIT = int(os.environ.get("ISSUED_LOG_LIMIT", "500"))


class SourceConfig(BaseModel):
    skew_seconds: float | None = Field(default=None, ge=-60.0, le=60.0)
    delay_seconds: float | None = Field(default=None, ge=0.0, le=30.0)
    stopped: bool | None = None


def create_app(
    *,
    primary_source: SampleSource | None = None,
    secondary_source: SampleSource | None = None,
    start_probing: bool = True,
    history_limit: int | None = None,
    issued_log_limit: int | None = None,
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
        history_limit=history_limit if history_limit is not None else HISTORY_LIMIT,
        issued_log_limit=(
            issued_log_limit if issued_log_limit is not None else ISSUED_LOG_LIMIT
        ),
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
            "issued_range": gateway.issued_range(),
            "rounds_range": gateway.rounds_range(),
        }

    @app.get("/api/forensics")
    def api_forensics(
        from_seq: int | None = Query(default=None),
        to_seq: int | None = Query(default=None),
        from_: int | None = Query(default=None, alias="from"),
        to_: int | None = Query(default=None, alias="to"),
        start: int | None = Query(default=None),
        end: int | None = Query(default=None),
    ) -> JSONResponse:
        """Download a JSON forensic package for an inclusive seq range.

        Canonical query keys are ``from_seq``/``to_seq``; ``from``/``to`` and
        ``start``/``end`` are accepted as aliases.  A range missing even one
        retained issuance is rejected (HTTP 409) with the current available
        continuous-number horizon.
        """

        requested_from = (
            from_seq if from_seq is not None else (from_ if from_ is not None else start)
        )
        requested_to = (
            to_seq if to_seq is not None else (to_ if to_ is not None else end)
        )
        if requested_from is None or requested_to is None:
            return JSONResponse(
                status_code=400,
                content={
                    "error": "missing_range",
                    "message": "请同时提供起止编号，例如 /api/forensics?from_seq=1&to_seq=10。",
                    "detail": "both from_seq and to_seq are required",
                    "available_range": gateway.issued_range(),
                },
            )
        try:
            package = gateway.forensics_package(requested_from, requested_to)
        except ForensicRangeUnavailable as exc:
            status_code = 400 if exc.kind in {"invalid_seq", "invalid_order"} else 409
            return JSONResponse(status_code=status_code, content=exc.error_body())
        filename = (
            f"time-gateway-forensics-{package['range']['from_seq']}"
            f"-{package['range']['to_seq']}.json"
        )
        return JSONResponse(
            content=package,
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    @app.post("/api/probe")
    def api_probe() -> dict:
        record = gateway.run_round()
        return {
            "seq": record.seq,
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
