"""Optional pytest plugin providing session MidBox clients and forked namespace slots."""

from __future__ import annotations

import os
from typing import Callable, Iterator

import pytest

from .client import MidBoxClient
from .sandbox import ForkedSlot, MidBoxSandbox


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]) -> Iterator[None]:
    outcome = yield
    rep = outcome.get_result()
    setattr(item, f"rep_{rep.when}", rep)


@pytest.fixture(scope="session")
def midbox_client() -> Iterator[MidBoxClient]:
    """Connect to MIDBOX_ADDR if set, otherwise launch an ephemeral MidBox instance."""
    addr = os.environ.get("MIDBOX_ADDR")
    if addr:
        yield MidBoxClient(addr=addr)
        return
    services = tuple(s.strip() for s in os.environ.get("MIDBOX_ENABLE", "postgres").split(",") if s.strip())
    sandbox = MidBoxSandbox.ephemeral(enable=services)
    try:
        yield sandbox.client
    finally:
        sandbox.close()


@pytest.fixture
def midbox_slot(request: pytest.FixtureRequest, midbox_client: MidBoxClient) -> Iterator[Callable[..., ForkedSlot]]:
    """Factory fixture creating isolated forked namespaces cleaned up after each test."""
    opened: list[ForkedSlot] = []

    def _make(
        source: str = "default",
        *,
        snapshot: str | None = None,
        name: str | None = None,
        keep_on_fail: bool = False,
        on_before_reset: Callable[[], object] | None = None,
    ) -> ForkedSlot:
        slot = midbox_client.fork_sandbox(
            source,
            snapshot=snapshot,
            name=name,
            keep_on_fail=keep_on_fail,
            on_before_reset=on_before_reset,
        )
        slot.__enter__()
        opened.append(slot)
        return slot

    yield _make

    rep_call = getattr(request.node, "rep_call", None)
    failed = bool(rep_call and rep_call.failed)
    for slot in reversed(opened):
        slot.close(failed=failed)
