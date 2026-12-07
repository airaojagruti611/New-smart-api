"""Shared test setup (pytest only; unittest modules use tests/breaker_caps.py)."""
from dataclasses import replace

import pytest

from app.circuit_breaker import CircuitConfig
from app.order_executor import engine


@pytest.fixture(autouse=True)
def _no_breaker_order_caps(monkeypatch):
    """Executor tests size orders well above the breaker's per-order caps; turn the pre-trade clip off
    unless a test sets engine._CB_CFG itself (see test_circuit_breaker_v2.EngineOrderCapTest)."""
    monkeypatch.setattr(engine, "_CB_CFG", replace(CircuitConfig(), max_order_qty=0.0, max_order_lots=0,
                                                   max_order_value=0.0))
