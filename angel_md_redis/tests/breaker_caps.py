"""Turn the circuit breaker's per-order caps off for executor tests, under unittest AND pytest.

Executor tests size orders well above the breaker's per-order caps (the brief's examples are
750 x Rs 100 = Rs 75,000 per lot vs CB_MAX_ORDER_VALUE Rs 1,00,000), so the pre-trade clip in
engine.step() would turn every slice into 1 lot. tests/conftest.py only runs under pytest, which
this project does not use (`venv/bin/python -m unittest`), so each executor test module calls
these from setUpModule / tearDownModule. The cap itself is tested in
test_circuit_breaker_v2.EngineOrderCapTest, which sets engine._CB_CFG on its own.
"""
from dataclasses import replace

from app.circuit_breaker import CircuitConfig
from app.order_executor import engine

NO_ORDER_CAPS = replace(CircuitConfig(), max_order_qty=0.0, max_order_lots=0, max_order_value=0.0)
_saved = []


def disable():
    _saved.append(engine._CB_CFG)
    engine._CB_CFG = NO_ORDER_CAPS


def restore():
    if _saved:
        engine._CB_CFG = _saved.pop()
