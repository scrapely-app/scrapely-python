"""scrapely.unblock: one shared way past site blocks, and an honest end when a site still wins.

Every request climbs a ladder until a rung delivers it, mid-run as well as on the first page:

1. ``identity``: scrapely.http rotates to a fresh identity (browser profile + proxy session + cookie jar)
   at once, without waiting, on the Actor's own proxy setting.
2. ``solver``: the platform solver on a kept session (Akamai built in; DataDome through ``solve=``).
   Skipped for Cloudflare and unknown protections, and while the solver for that vendor is down.
3. ``residential``: fresh exits in the site's country (and the solver again on a fresh exit).
4. ``browser``: a hosted browser in the site's country; it then serves that site for the rest of the run.
5. ``retry``: pages parked with ``client.park(exc)`` get one more try at the end (``retry_parked()``).
6. An honest end: ``Blocked`` is raised and the loss is recorded right away (a swallowed exception still
   counts). ``await unblock.end(saved=…)`` writes the run's status and outcome: rows saved -> SUCCEEDED with
   the platform's "partial: blocked" mark; nothing saved -> FAILED.

Quick start::

    from scrapely import Actor, unblock

    proxy = await Actor.create_proxy_configuration(actor_input.get("proxyConfiguration"))
    async with unblock.Client(country="IT", proxy_configuration=proxy) as site:
        try:
            page = await site.get("https://www.example.it/category/1")
        except unblock.Blocked as exc:
            site.park(exc, "category 1")
        async for item, page in site.retry_parked():
            ...
    await unblock.end(saved=saved_rows, noun="products")

Rotation never waits by default; ``backoff=BackoffPolicy(...)`` with ``backoff_reason=`` makes a site
polite on purpose. See docs/sdk-python.md "scrapely.unblock".
"""

from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlsplit

from . import _actor
from ._client import LADDER, Blocked, Client, LadderSession, close_all
from ._record import LEDGER, RUNGS, Loss, flush_at_shutdown, request_key

__all__ = [
    'Blocked',
    'Client',
    'Ending',
    'LADDER',
    'LadderSession',
    'Passthrough',
    'RUNGS',
    'SyncClient',
    'close_all',
    'end',
    'end_sync',
    'honest_message',
    'lost',
    'passthrough',
    'stats',
]


def lost(input: str, reason: str = 'blocked', host: Optional[str] = None) -> bool:  # noqa: A002 - the Actor's word
    """Record that one input (a search, a URL) gave nothing because the site blocked it, when the Actor
    found that out itself. The same input counts once. Returns True when it was new."""
    text = str(input)
    h = host or ((urlsplit(text).hostname or '') if '://' in text else '')
    new = LEDGER.add_loss(Loss(key=f'input:{text}', host=h.lower(), url=text if '://' in text else '', rungs=[], reason=reason, kind='input'))
    if new:
        with LEDGER.lock:
            LEDGER.used = True
        LEDGER.report_soon()
    return new


def stats() -> Dict[str, Any]:
    """The run's ladder record so far (per host and rung, losses, outcome)."""
    return LEDGER.as_dict()


def _plural(n: int, word: str) -> str:
    return f'{n} {word}' if n == 1 else f'{n} {word}s'


def honest_message(saved: int, noun: str, *, lost_pages: int, host: Optional[str], stopped: bool, expected: Optional[int] = None,
                   head: bool = True) -> str:
    """The status text for a run that lost work to a site's bot protection after every rung.

    The wording is the one the platform's run-outcome classifier reads as a block (scrapely-server
    runOutcome.ts), so even a run whose outcome report did not arrive is counted right. ``head=False`` leaves
    out the leading "Saved N …" (the Actor's own summary already says it)."""
    where = f'{host}: ' if host else ''
    if saved <= 0:
        lead = f'Saved 0 {noun}. ' if head else ''
        return (f'{lead}Stopped early: the site\'s bot protection blocked every page after every network option '
                f'({where}{_plural(lost_pages, "page")}). Run it again later.')
    lead = ''
    if head:
        lead = (f'Saved {saved} of {expected} {noun}. ' if expected and expected > saved else f'Saved {saved} {noun}. ')
    if stopped:
        return (f'{lead}Stopped early: the site\'s bot protection blocked the rest after every network option '
                f'({where}{_plural(lost_pages, "page")} lost). Run it again to get the rest.')
    return (f'{lead}{_plural(lost_pages, "page")} stayed blocked by the site\'s bot protection after every network option'
            f'{f" ({host})" if host else ""}; everything else was saved.')


@dataclass
class Ending:
    kind: str  # complete | partial_blocked
    message: Optional[str]
    failed: bool
    outcome: Dict[str, Any]


async def end(saved: int, noun: str = 'results', *, expected: Optional[int] = None, stopped: Optional[bool] = None,
              message: Optional[str] = None, fail_on_zero: bool = True) -> Ending:
    """Rung 6, the honest end. Call it once, when the run is done.

    - No page was lost: the outcome ``complete`` is reported; the status message is left to the Actor.
    - Pages were lost and rows were saved: the status becomes ``message`` (the Actor's own summary, optional)
      followed by the honest block sentence, as the final message; the outcome ``partial_blocked`` is
      reported; the run ends SUCCEEDED and the platform marks it "partial: blocked".
    - Pages were lost and nothing was saved: the outcome is reported and the run fails with that message
      (``Actor.fail``, which ends the process), unless ``fail_on_zero=False`` or every loss came from a solver
      outage (the SDK's solver rule: such runs do not fail).

    ``stopped``: True when the run gave up the rest of its work (not just some pages); default: only when
    nothing was saved. Returns the ``Ending`` (use ``ending.message`` if you call ``Actor.exit`` yourself).
    """
    with LEDGER.lock:
        LEDGER.saved = max(0, int(saved))
        LEDGER.stopped = stopped
        LEDGER.ended = True
        LEDGER.used = True
    body = LEDGER.outcome()
    if body['kind'] == 'complete':
        await LEDGER.flush_final()
        return Ending('complete', message, False, body)
    with LEDGER.lock:
        losses = list(LEDGER.losses.values())
    outage_only = bool(losses) and all(l.reason.startswith('solver') for l in losses)
    text = honest_message(LEDGER.saved, noun, lost_pages=len(losses), host=body.get('host'),
                          stopped=body.get('class') == 'stopped', expected=expected, head=not message)
    full = f'{message.rstrip()} {text}' if message else text
    await LEDGER.flush_final()
    if LEDGER.saved == 0 and fail_on_zero and not outage_only:
        await _actor.fail(full)
        return Ending('partial_blocked', full, True, body)
    await _actor.set_status(full, terminal=True)
    return Ending('partial_blocked', full, False, body)


# ── sync ──────────────────────────────────────────────────────────────────────

class SyncClient:
    """The ladder for thread-based Actors: the same calls, blocking.

    It runs its own event loop on a private thread; the Actor calls it from worker threads (never from the
    Actor's own event loop thread, which it would block: that raises RuntimeError). Charges, the outcome and
    stats still go through the Actor's loop.
    """

    def __init__(self, **options: Any) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name='scrapely-unblock', daemon=True)
        self._thread.start()
        self._client = Client(**options)
        self.timeout = float(options.get('max_page_secs', 120.0)) * 4 + 600

    def _call(self, coro: Any) -> Any:
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is not None:
            coro.close()
            raise RuntimeError('scrapely.unblock.SyncClient blocks: call it from a worker thread, or use unblock.Client in async code')
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(self.timeout)

    def request(self, method: str, url: str, **kw: Any) -> Any:
        return self._call(self._client.request(method, url, **kw))

    def get(self, url: str, **kw: Any) -> Any:
        return self.request('GET', url, **kw)

    def post(self, url: str, **kw: Any) -> Any:
        return self.request('POST', url, **kw)

    def put(self, url: str, **kw: Any) -> Any:
        return self.request('PUT', url, **kw)

    def delete(self, url: str, **kw: Any) -> Any:
        return self.request('DELETE', url, **kw)

    def graphql(self, url: str, query: str, variables: Optional[Dict[str, Any]] = None, **kw: Any) -> Any:
        return self._call(self._client.graphql(url, query, variables, **kw))

    def download(self, url: str, path: str, **kw: Any) -> int:
        return self._call(self._client.download(url, path, **kw))

    def park(self, exc: Blocked, item: Any = None) -> None:
        async def go() -> None:
            self._client.park(exc, item)

        self._call(go())

    def retry_parked(self) -> list:
        """All parked requests that came through on their last try, as a list of (item, response)."""

        async def go() -> list:
            return [pair async for pair in self._client.retry_parked()]

        return self._call(go())

    def close(self) -> None:
        try:
            self._call(close_all())
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)

    def __enter__(self) -> 'SyncClient':
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


def end_sync(saved: int, noun: str = 'results', **kw: Any) -> Ending:
    """``end()`` from a worker thread of a thread-based Actor (runs it on the Actor's loop)."""
    loop = _actor._main_loop()
    if loop is None:
        return asyncio.run(end(saved, noun, **kw))
    return asyncio.run_coroutine_threadsafe(end(saved, noun, **kw), loop).result(120)


# ── passthrough ───────────────────────────────────────────────────────────────

class Passthrough:
    """A plain HTTP client for calls that are not the site (an API the Actor uses, a CDN), limited to one
    host named as a literal. No ladder, no loss records; counted in the run's stats."""

    def __init__(self, host: str, **httpx_options: Any) -> None:
        import httpx

        self.host = host.lower().strip()
        if not self.host or '/' in self.host:
            raise ValueError('passthrough needs a bare host name, e.g. "api.example.com"')
        self._client = httpx.AsyncClient(**{'timeout': 30.0, 'follow_redirects': True, **httpx_options})

    async def request(self, method: str, url: str, **kw: Any) -> Any:
        host = (urlsplit(url).hostname or '').lower()
        if host != self.host:
            raise ValueError(f'passthrough({self.host!r}) cannot call {host!r}: site requests go through unblock.Client')
        with LEDGER.lock:
            LEDGER.passthrough[self.host] = LEDGER.passthrough.get(self.host, 0) + 1
        return await self._client.request(method, url, **kw)

    async def get(self, url: str, **kw: Any) -> Any:
        return await self.request('GET', url, **kw)

    async def post(self, url: str, **kw: Any) -> Any:
        return await self.request('POST', url, **kw)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> 'Passthrough':
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()


def passthrough(host: str, **httpx_options: Any) -> Passthrough:
    return Passthrough(host, **httpx_options)
