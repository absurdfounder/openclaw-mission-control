"""Phase 4: Monitoring status and SLA summary endpoints."""

from __future__ import annotations

import asyncio
import json
import urllib.request
from typing import TYPE_CHECKING
from urllib.parse import urlparse, urlunparse

from fastapi import APIRouter, Depends
from sqlalchemy import func
from sqlmodel import col, select

from app.api.deps import require_org_member
from app.core.logging import get_logger
from app.core.time import utcnow
from app.db.session import get_session
from app.models.boards import Board
from app.models.gateways import Gateway
from app.models.tasks import Task
from app.schemas.monitoring import (
    BoardSLASummary,
    BridgeHealthStatus,
    MonitoringStatusResponse,
    SLASummaryResponse,
)
from app.services.organizations import OrganizationContext, list_accessible_board_ids

if TYPE_CHECKING:
    from uuid import UUID

    from sqlmodel.ext.asyncio.session import AsyncSession

router = APIRouter(prefix="/monitoring", tags=["monitoring"])
logger = get_logger(__name__)

SESSION_DEP = Depends(get_session)
ORG_MEMBER_DEP = Depends(require_org_member)

_BRIDGE_HEALTH_TIMEOUT_SECONDS = 5


def _gateway_http_base_url(gateway_url: str) -> str:
    """Convert a gateway websocket URL to an HTTP base URL for bridge endpoints."""
    parsed = urlparse(gateway_url.strip())
    scheme = parsed.scheme
    if scheme in ("ws", "wss"):
        scheme = "https" if scheme == "wss" else "http"
    elif scheme not in ("http", "https"):
        scheme = "http"
    return urlunparse((scheme, parsed.netloc, "", "", "", ""))


def _fetch_bridge_health_sync(
    base_url: str,
    token: str | None,
) -> dict[str, object]:
    """Synchronous HTTP GET to a bridge /monitoring/health endpoint."""
    url = f"{base_url}/monitoring/health"
    req = urllib.request.Request(url, method="GET")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=_BRIDGE_HEALTH_TIMEOUT_SECONDS) as resp:
        return json.loads(resp.read().decode("utf-8"))


async def _fetch_bridge_health(
    *,
    board: Board,
    gateway: Gateway,
) -> BridgeHealthStatus:
    """Fetch bridge health for a single board's gateway, returning a safe status on failure."""
    base_url = _gateway_http_base_url(gateway.url)
    try:
        data = await asyncio.to_thread(
            _fetch_bridge_health_sync,
            base_url,
            gateway.token,
        )
        return BridgeHealthStatus(
            board_id=board.id,
            board_name=board.name,
            gateway_id=gateway.id,
            status=str(data.get("status", "unknown")),
            openclaw_connected=bool(data.get("openclawConnected", False)),
            active_sessions=int(data.get("activeSessions", 0)),
            pending_requests=int(data.get("pendingRequests", 0)),
            oldest_pending_seconds=int(data.get("oldestPendingSeconds", 0)),
            uptime_seconds=int(data.get("uptimeSeconds", 0)),
        )
    except Exception as exc:
        logger.warning(
            "monitoring.bridge_health.fetch_failed board_id=%s gateway_id=%s error=%s",
            board.id,
            gateway.id,
            str(exc),
        )
        return BridgeHealthStatus(
            board_id=board.id,
            board_name=board.name,
            gateway_id=gateway.id,
            status="unreachable",
            error=str(exc),
        )


@router.get("/status", response_model=MonitoringStatusResponse)
async def monitoring_status(
    session: AsyncSession = SESSION_DEP,
    ctx: OrganizationContext = ORG_MEMBER_DEP,
) -> MonitoringStatusResponse:
    """Aggregate bridge health checks across all accessible boards.

    Queries each board's connected bridge /monitoring/health endpoint and returns
    a combined status summary.
    """
    board_ids = await list_accessible_board_ids(session, member=ctx.member, write=False)
    if not board_ids:
        return MonitoringStatusResponse(
            generated_at=utcnow(),
            boards_total=0,
            boards_healthy=0,
            boards_degraded=0,
            boards_unreachable=0,
            boards=[],
        )

    # Load boards with their gateways in one pass.
    rows = list(
        await session.exec(
            select(Board, Gateway)
            .join(Gateway, col(Board.gateway_id) == col(Gateway.id))
            .where(col(Board.id).in_(board_ids))
            .where(col(Board.gateway_id).is_not(None))
        )
    )

    # Deduplicate gateways: fetch health once per unique gateway, not per board.
    gateway_by_id: dict[UUID, Gateway] = {}
    boards_by_gateway: dict[UUID, list[Board]] = {}
    for board, gateway in rows:
        gateway_by_id[gateway.id] = gateway
        boards_by_gateway.setdefault(gateway.id, []).append(board)

    # Fetch bridge health concurrently, one call per unique gateway.
    async def _fetch_for_gateway(gw_id: UUID) -> list[BridgeHealthStatus]:
        gateway = gateway_by_id[gw_id]
        boards = boards_by_gateway[gw_id]
        # Fetch once for the gateway.
        representative = boards[0]
        result = await _fetch_bridge_health(board=representative, gateway=gateway)
        # Apply the same gateway health to all boards sharing this gateway.
        statuses: list[BridgeHealthStatus] = []
        for board in boards:
            statuses.append(
                BridgeHealthStatus(
                    board_id=board.id,
                    board_name=board.name,
                    gateway_id=gateway.id,
                    status=result.status,
                    openclaw_connected=result.openclaw_connected,
                    active_sessions=result.active_sessions,
                    pending_requests=result.pending_requests,
                    oldest_pending_seconds=result.oldest_pending_seconds,
                    uptime_seconds=result.uptime_seconds,
                    error=result.error,
                )
            )
        return statuses

    gateway_results = await asyncio.gather(
        *[_fetch_for_gateway(gw_id) for gw_id in gateway_by_id],
    )
    all_statuses: list[BridgeHealthStatus] = []
    for group in gateway_results:
        all_statuses.extend(group)

    healthy = sum(1 for s in all_statuses if s.status == "healthy")
    degraded = sum(1 for s in all_statuses if s.status == "degraded")
    unreachable = sum(
        1 for s in all_statuses if s.status not in ("healthy", "degraded")
    )

    return MonitoringStatusResponse(
        generated_at=utcnow(),
        boards_total=len(all_statuses),
        boards_healthy=healthy,
        boards_degraded=degraded,
        boards_unreachable=unreachable,
        boards=all_statuses,
    )


@router.get("/sla-summary", response_model=SLASummaryResponse)
async def sla_summary(
    session: AsyncSession = SESSION_DEP,
    ctx: OrganizationContext = ORG_MEMBER_DEP,
) -> SLASummaryResponse:
    """Return SLA breach counts per board.

    A task is considered in breach when it has a due_at in the past and its status
    is not 'done'.  This gives mission control operators a quick view of overdue
    work across all boards.
    """
    now = utcnow()
    board_ids = await list_accessible_board_ids(session, member=ctx.member, write=False)
    if not board_ids:
        return SLASummaryResponse(
            generated_at=now,
            total_breaches=0,
            boards=[],
        )

    # Query overdue task counts and oldest breach per board.
    statement = (
        select(
            col(Task.board_id),
            func.count().label("overdue_count"),
            func.min(col(Task.due_at)).label("oldest_due"),
        )
        .where(col(Task.board_id).in_(board_ids))
        .where(col(Task.due_at).is_not(None))
        .where(col(Task.due_at) < now)
        .where(col(Task.status) != "done")
        .group_by(col(Task.board_id))
    )
    overdue_rows = list(await session.exec(statement))

    # Build a board name lookup for boards with breaches.
    breached_board_ids = [row[0] for row in overdue_rows]
    board_name_map: dict[UUID, str] = {}
    if breached_board_ids:
        board_rows = list(
            await session.exec(
                select(Board.id, Board.name).where(col(Board.id).in_(breached_board_ids))
            )
        )
        board_name_map = {bid: name for bid, name in board_rows}

    summaries: list[BoardSLASummary] = []
    total_breaches = 0
    for board_id, overdue_count, oldest_due in overdue_rows:
        total_breaches += int(overdue_count)
        summaries.append(
            BoardSLASummary(
                board_id=board_id,
                board_name=board_name_map.get(board_id, "Unknown"),
                overdue_task_count=int(overdue_count),
                oldest_breach_at=oldest_due,
            )
        )

    # Sort by overdue count descending for operator convenience.
    summaries.sort(key=lambda s: s.overdue_task_count, reverse=True)

    return SLASummaryResponse(
        generated_at=now,
        total_breaches=total_breaches,
        boards=summaries,
    )
