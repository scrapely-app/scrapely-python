"""The few Actor calls scrapely.unblock makes, run on the Actor's own event loop, best effort where noted.

Absolute imports only (``scrapely.…``): the package can also be copied into an Actor for a test build
against an SDK release that does not ship it yet.
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime
from typing import Any, Awaitable, Callable, Optional

logger = logging.getLogger('scrapely.unblock')


def actor() -> Any:
    """The initialized Actor class, or None (local scripts, tests)."""
    try:
        from scrapely.actor import Actor
    except Exception:  # noqa: BLE001
        return None
    return Actor if getattr(Actor, '_initialized', False) else None


def _main_loop() -> Optional[asyncio.AbstractEventLoop]:
    a = actor()
    loop = getattr(a, '_main_loop', None) if a is not None else None
    return loop if loop is not None and not loop.is_closed() else None


async def on_main_loop(make: Callable[[], Awaitable[Any]]) -> Any:
    """Await ``make()`` on the Actor's loop: directly when we are on it, else hand it over (the sync client's
    private loop must not use the Actor's API clients, which belong to the Actor's loop)."""
    loop = _main_loop()
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:  # pragma: no cover - always called from a coroutine
        running = None
    if loop is None or loop is running:
        return await make()
    return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(make(), loop))


def _config(name: str) -> Any:
    a = actor()
    if a is None:
        return None
    try:
        return a.get_config().get(name)
    except Exception:  # noqa: BLE001
        return None


def _as_dt(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return datetime.fromisoformat(value.strip().replace('Z', '+00:00'))
        except ValueError:
            return None
    return None


def run_timeout_secs() -> Optional[float]:
    """The run's timeout in seconds (timeout_at - started_at), or None when the platform did not say."""
    started = _as_dt(_config('started_at') or os.environ.get('ACTOR_STARTED_AT') or os.environ.get('APIFY_STARTED_AT'))
    ends = _as_dt(_config('timeout_at') or os.environ.get('ACTOR_TIMEOUT_AT') or os.environ.get('APIFY_TIMEOUT_AT'))
    if started is None or ends is None:
        return None
    try:
        secs = (ends - started).total_seconds()
    except TypeError:  # one naive, one aware
        return None
    return secs if secs > 0 else None


def run_remaining_secs() -> Optional[float]:
    """Seconds until the run's timeout, or None when the platform did not say."""
    ends = _as_dt(_config('timeout_at') or os.environ.get('ACTOR_TIMEOUT_AT') or os.environ.get('APIFY_TIMEOUT_AT'))
    if ends is None:
        return None
    try:
        now = datetime.now(ends.tzinfo) if ends.tzinfo else datetime.now()
        return (ends - now).total_seconds()
    except Exception:  # noqa: BLE001
        return None


async def put_outcome(outcome: dict) -> bool:
    """PUT the run's outcome (scrapely-server runOutcome.ts). Run token only. Never raises."""
    a = actor()
    if a is None:
        return False
    api_url, token, run_id = _config('api_base_url'), _config('token'), _config('actor_run_id')
    if not api_url or not token or not run_id:
        return False

    async def send() -> bool:
        client = a.new_client(token=token, base_url=api_url)
        await client.put(f'/v2/actor-runs/{run_id}', json_data={'outcome': outcome}, idempotent=True)
        return True

    try:
        return bool(await asyncio.wait_for(on_main_loop(send), 30))
    except Exception as exc:  # noqa: BLE001 - an older platform refuses or ignores the field; the run goes on
        logger.debug('scrapely.unblock: the run outcome was not stored (%s)', type(exc).__name__)
        return False


async def charge(event: str) -> bool:
    """Charge one event before a paid step. False when the run cannot pay for it (no step then)."""
    a = actor()
    if a is None:
        return True  # local run: nothing to charge
    try:
        result = await on_main_loop(lambda: a.charge(event, count=1))
    except Exception as exc:  # noqa: BLE001
        logger.warning('scrapely.unblock: could not charge %s (%s); the step is skipped.', event, type(exc).__name__)
        return False
    if result is None:
        return True  # not a pay-per-event run
    if getattr(result, 'event_charge_limit_reached', False) and not getattr(result, 'charged_count', 0):
        return False
    charged = getattr(result, 'charged_count', None)
    return True if charged is None else int(charged) >= 1


async def create_proxy(groups: list, country: Optional[str]) -> Any:
    a = actor()
    if a is None:
        return None
    return await on_main_loop(lambda: a.create_proxy_configuration(groups=groups, country_code=country))


async def set_status(message: str, terminal: bool) -> None:
    a = actor()
    if a is None:
        return
    try:
        await on_main_loop(lambda: a.set_status_message(message, is_terminal=terminal))
    except Exception as exc:  # noqa: BLE001
        logger.warning('scrapely.unblock: could not set the status message (%s).', type(exc).__name__)


async def fail(message: str) -> None:
    a = actor()
    if a is None:
        return
    await on_main_loop(lambda: a.fail(status_message=message))
