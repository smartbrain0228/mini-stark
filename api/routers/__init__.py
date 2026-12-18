"""
api/routers/__init__.py
"""

from .analytics import router as analytics_router
from .auth import router as auth_router
from .dashboard import router as dashboard_router
from .health import router as health_router
from .journal import router as journal_router
from .monitoring import router as monitoring_router

__all__ = [
    "analytics_router",
    "auth_router",
    "dashboard_router",
    "health_router",
    "journal_router",
    "monitoring_router",
]
