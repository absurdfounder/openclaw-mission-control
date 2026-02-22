"""Schemas for Phase 4 monitoring status and SLA summary endpoints."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import Field
from sqlmodel import SQLModel

RUNTIME_ANNOTATION_TYPES = (datetime, UUID)


class BridgeHealthStatus(SQLModel):
    """Health status reported by a single board's bridge."""

    board_id: UUID
    board_name: str
    gateway_id: UUID
    status: str = Field(
        description="Bridge health status: healthy, degraded, disconnected, or unreachable.",
        examples=["healthy"],
    )
    openclaw_connected: bool = Field(default=False)
    active_sessions: int = Field(default=0)
    pending_requests: int = Field(default=0)
    oldest_pending_seconds: int = Field(default=0)
    uptime_seconds: int = Field(default=0)
    error: str | None = Field(
        default=None,
        description="Error message when the bridge could not be reached.",
    )


class MonitoringStatusResponse(SQLModel):
    """Aggregated monitoring health across all accessible boards."""

    generated_at: datetime
    boards_total: int
    boards_healthy: int
    boards_degraded: int
    boards_unreachable: int
    boards: list[BridgeHealthStatus]


class BoardSLASummary(SQLModel):
    """SLA breach summary for a single board."""

    board_id: UUID
    board_name: str
    overdue_task_count: int = Field(
        description="Number of non-done tasks past their due date.",
    )
    oldest_breach_at: datetime | None = Field(
        default=None,
        description="Due date of the oldest overdue task, if any.",
    )


class SLASummaryResponse(SQLModel):
    """SLA breach summary across all accessible boards."""

    generated_at: datetime
    total_breaches: int
    boards: list[BoardSLASummary]
