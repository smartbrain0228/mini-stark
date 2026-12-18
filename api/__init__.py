"""
api/__init__.py — Stark FastAPI Read-Only Layer (Lots E6.1, E6.2 & E6.3).
"""

from .app import create_api_app
from .container import ApiRuntimeContainer
from .server import FastApiServerRunner

__all__ = [
    "ApiRuntimeContainer",
    "FastApiServerRunner",
    "create_api_app",
]
