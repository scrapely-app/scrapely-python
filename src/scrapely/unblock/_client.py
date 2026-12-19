"""The unblock ladder: one request climbs identity -> solver -> residential -> browser until a rung delivers.

State that must be shared to stay cheap under concurrency (per-host sticky rung, the solved session, the
browser session, the HTTP clients, parked pages) belongs to the run: every ``Client`` created on the same
event loop shares it, so an Actor that opens a client per item does not climb the ladder again per item.
Solves and browser warm-ups are single-flight per host: requests that arrive meanwhile wait and reuse them.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

from scrapely.http import AsyncClient, BackoffPolicy, Response, TransportError

from . import _actor
from ._browser import BrowserBlocked, BrowserSession, BrowserUnavailable
from ._record import LEDGER, Loss, request_key
from ._solve import ASKABLE, BUILT_IN, SOLVER_FINGERPRINT, SolveHook, solve, solver_vendor, status

logger = logging.getLogger('scrapely.unblock')

LADDER = ('identity', 'solver', 'residential', 'browser')
_UNSET: Any = object()


class Blocked(Exception):
    """Every rung was tried and the site still blocked the request. The loss is already recorded.

    Attributes: ``host``, ``url``, ``method``, ``rungs`` (tried, in order), ``reason`` (last block reason),
    ``response`` (the last blocked response or None), ``key`` (the loss key), ``optional``.
    """

    def __init__(self, message: str, *, host: str, url: str, method: str, rungs: List[str], reason: str,
                 response: Optional[Response], key: str, request: Dict[str, Any], optional: bool = False) -> None:
        super().__init__(message)
        self.host = host
        self.url = url
        self.method = method
        self.rungs = rungs
        self.reason = reason
        self.response = response
        self.key = key
        self.request = request
        self.optional = optional


@dataclass
class _HostState:
    sticky: int = 0
    count: int = 0
    solver_session: Any = None
    solver_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    solver_slots: Optional[asyncio.Semaphore] = None
    vendor_down: Optional[str] = None
    browser: Optional[BrowserSession] = None
    browser_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    browser_opens: int = 0
    browser_extra: int = 0  # sessions granted for retry_parked()
    browser_dead: Optional[str] = None
    retired: List[Any] = field(default_factory=list)


class _Run:
    """Run-wide ladder state for one event loop."""

    def __init__(self) -> None:
        self.hosts: Dict[str, _HostState] = {}
        self.http: Dict[Any, AsyncClient] = {}
        self.proxies: Dict[Any, Any] = {}
        self.parked: List[Tuple[Blocked, Any]] = []
        self.lock = asyncio.Lock()
        self.browser_sessions = 0

    def state(self, host: str) -> _HostState:
        st = self.hosts.get(host)
        if st is None:
            st = self.hosts[host] = _HostState()
        return st

    async def close(self) -> None:
        for st in self.hosts.values():
            if st.browser is not None:
                await st.browser.close()
                st.browser = None
        for client in list(self.http.values()):
            try:
                await client.aclose()
            except Exception:  # noqa: BLE001
                pass
        self.http.clear()


_RUNS: Dict[int, _Run] = {}


def _run_for_loop() -> _Run:
    loop = asyncio.get_running_loop()
    run = _RUNS.get(id(loop))
    if run is None:
        run = _RUNS[id(loop)] = _Run()
    return run


@dataclass
class _Ctx:
    method: str
    url: str
    host: str
    kw: Dict[str, Any]
    key: str
    state: _HostState
    session: Optional['LadderSession'] = None
    top: int = 3


def _proxy_signature(proxy: Any) -> Tuple[Any, ...]:
    if proxy is None:
        return ('none',)
    if isinstance(proxy, str):
        return ('url', proxy)
    groups = tuple(sorted(str(g).upper() for g in (getattr(proxy, '_groups', None) or [])))
    country = str(getattr(proxy, '_country_code', None) or getattr(proxy, 'country_code', None) or '').upper()
    custom = bool(getattr(proxy, '_proxy_urls', None) or getattr(proxy, '_new_url_function', None) or getattr(proxy, '_tiered_proxy_urls', None))
    return ('cfg', groups, country, custom, id(proxy) if custom else 0)


class Client:
    """The unblock ladder for one Actor (see the module docs and ``docs/sdk-python.md``)."""

    def __init__(
        self,
        *,
        country: Optional[str] = None,
        proxy_configuration: Any = _UNSET,
        soft_block: Optional[Callable[[Response], Any]] = None,
        solver: bool = True,
        solve: Optional[SolveHook] = None,
        browser: bool = True,
        browser_charge_event: Optional[str] = None,
        backoff: Optional[BackoffPolicy] = None,
        backoff_reason: Optional[str] = None,
        max_page_secs: float = 120.0,
        run_budget_share: float = 0.4,
        reserve_secs: float = 60.0,
        identity_rotations: int = 6,
        residential_rotations: int = 6,
        max_concurrency: int = 32,
        max_browser_sessions: int = 3,
        browser_slots: int = 4,
        solver_slots: int = 4,
        probe_every: int = 25,
        timeout: float = 30.0,
        http_options: Optional[Dict[str, Any]] = None,
        log: Optional[Callable[[str], None]] = None,
        _http_factory: Optional[Callable[..., Any]] = None,
        _browser_factory: Optional[Callable[..., Any]] = None,
        _clock: Optional[Callable[[], float]] = None,
    ) -> None:
        if backoff is not None and not backoff_reason:
            raise ValueError('scrapely.unblock: backoff is opt-in per site; pass backoff_reason="why this site needs it"')
        self.country = country.upper() if country else None
        self.proxy_configuration = proxy_configuration
        self.soft_block = soft_block
        self.solver_on = solver
        self.solve_hook = solve
        self.browser_on = browser
        self.browser_charge_event = browser_charge_event
        self.backoff = backoff
        self.backoff_reason = backoff_reason
        self.max_page_secs = max_page_secs
        self.run_budget_share = run_budget_share
        self.reserve_secs = reserve_secs
        self.identity_rotations = max(0, int(identity_rotations))
        self.residential_rotations = max(0, int(residential_rotations))
        self.max_concurrency = max(1, int(max_concurrency))
        self.max_browser_sessions = max(0, int(max_browser_sessions))
        self.browser_slots = browser_slots
        self.solver_slots = solver_slots
        self.probe_every = probe_every
        self.timeout = timeout
        self.http_options = dict(http_options or {})
        self.log = log or (lambda m: logger.info(m))
        self._http_factory = _http_factory or AsyncClient
        self._browser_factory = _browser_factory or BrowserSession
        self._clock = _clock or time.monotonic
        self._run: Optional[_Run] = None
        self._p1: Any = _UNSET
        self._p3: Any = _UNSET
        self._same13 = False
        self._budget: Optional[float] = None
        self._ready = False

    # ── setup ──
    async def _ensure(self) -> _Run:
        if self._ready and self._run is not None:
            return self._run
        self._run = _run_for_loop()
        async with self._run.lock:
            if self.proxy_configuration is _UNSET:
                self._p1 = await self._proxy(('RESIDENTIAL',), self.country)
            else:
                self._p1 = self.proxy_configuration
            if self.country is None:
                sig = _proxy_signature(self._p1)
                self.country = (sig[2] or None) if sig[0] == 'cfg' else None
            self._p3 = await self._proxy(('RESIDENTIAL',), self.country)
            self._same13 = self._p1 is not None and _proxy_signature(self._p1)[:3] == _proxy_signature(self._p3)[:3]
            total = _actor.run_timeout_secs()
            self._budget = total * self.run_budget_share if total else None
        self._ready = True
        return self._run

    async def _proxy(self, groups: Tuple[str, ...], country: Optional[str]) -> Any:
        run = self._run
        key = (groups, country)
        if key not in run.proxies:
            try:
                run.proxies[key] = await _actor.create_proxy(list(groups), country)
            except Exception as exc:  # noqa: BLE001 - no proxy for that group: the rung goes without one
                logger.warning('scrapely.unblock: no %s proxy%s (%s).', '/'.join(groups), f' in {country}' if country else '', type(exc).__name__)
                run.proxies[key] = None
        return run.proxies[key]

    def _http(self, proxy: Any, rotations: int, fingerprint: Any = None) -> AsyncClient:
        run = self._run
        key = (_proxy_signature(proxy), id(proxy), rotations, repr(fingerprint), self.max_concurrency, id(self.backoff), self.timeout)
        client = run.http.get(key)
        if client is None:
            opts: Dict[str, Any] = dict(self.http_options)
            if fingerprint is not None:
                opts['fingerprint_options'] = fingerprint
            if isinstance(proxy, str):
                opts['proxy'] = proxy
            elif proxy is not None:
                opts['proxy_configuration'] = proxy
            client = self._http_factory(max_rotations=rotations, max_concurrency=self.max_concurrency, backoff=self.backoff, timeout=self.timeout, **opts)
            run.http[key] = client
        return client

    def _soft(self, resp: Response) -> Any:
        if self.soft_block is None:
            return None
        try:
            return self.soft_block(resp)
        except Exception as exc:  # noqa: BLE001 - a broken hook must not break the request
            logger.debug('scrapely.unblock: soft_block raised %s', exc)
            return None

    def _blocked(self, resp: Optional[Response]) -> Optional[str]:
        if resp is None:
            return 'no answer'
        if resp.blocked:
            return resp.blocked
        verdict = self._soft(resp)
        if verdict:
            return verdict if isinstance(verdict, str) else 'custom'
        return None

    def _solvable(self, vendor: Optional[str]) -> bool:
        if not vendor:
            return False
        return vendor in BUILT_IN or (self.solve_hook is not None and vendor in ASKABLE)

    def _climb_refused(self) -> Optional[str]:
        if self._budget is not None and LEDGER.climb_time() >= self._budget:
            return 'ladder budget'
        left = _actor.run_remaining_secs()
        if left is not None and left < self.reserve_secs:
            return 'run ending'
        return None

    # ── public API ──
    async def request(self, method: str, url: str, *, optional: bool = False, key: Optional[str] = None,
                      up_to: Optional[str] = None, **kw: Any) -> Response:
        """Send one request through the ladder. Returns the response of the rung that delivered it
        (``response.rung`` names it). Raises ``Blocked`` when every rung was tried.

        ``up_to``: the highest rung this request may use (``"identity"`` for a page the Actor has a cheaper
        way around, so no solve or browser session is spent on it)."""
        return await self._request(method.upper(), url, optional=optional, key=key, session=None, kw=kw, up_to=up_to)

    async def get(self, url: str, **kw: Any) -> Response:
        return await self.request('GET', url, **kw)

    async def post(self, url: str, **kw: Any) -> Response:
        return await self.request('POST', url, **kw)

    async def put(self, url: str, **kw: Any) -> Response:
        return await self.request('PUT', url, **kw)

    async def patch(self, url: str, **kw: Any) -> Response:
        return await self.request('PATCH', url, **kw)

    async def delete(self, url: str, **kw: Any) -> Response:
        return await self.request('DELETE', url, **kw)

    async def head(self, url: str, **kw: Any) -> Response:
        return await self.request('HEAD', url, **kw)

    async def graphql(self, url: str, query: str, variables: Optional[Dict[str, Any]] = None, **kw: Any) -> Response:
        payload: Dict[str, Any] = {'query': query}
        if variables is not None:
            payload['variables'] = variables
        kw.setdefault('kind', 'json')
        return await self.request('POST', url, json=payload, **kw)

    async def download(self, url: str, path: str, **kw: Any) -> int:
        """GET ``url`` through the ladder and write the body to ``path`` (bytes). Returns the size."""
        resp = await self.request('GET', url, **kw)
        data = resp.content or b''
        await asyncio.to_thread(_write_bytes, path, data)
        return len(data)

    def session(self) -> 'LadderSession':
        """Requests that share one identity and cookie jar on rung 1 and climb together (see LadderSession)."""
        return LadderSession(self)

    def park(self, exc: Blocked, item: Any = None) -> None:
        """Keep a blocked request for one more try at the end of the run (``retry_parked``)."""
        if self._run is None:
            self._run = _run_for_loop()
        self._run.parked.append((exc, item))
        with LEDGER.lock:
            LEDGER.parked += 1

    async def retry_parked(self) -> AsyncIterator[Tuple[Any, Response]]:
        """Rung 5: each parked request gets one more try, on a fresh browser session per host (or a fresh
        residential exit when no browser is available). Yields ``(item, response)`` for the ones that came
        through; their losses are taken back. The others stay recorded."""
        run = await self._ensure()
        items, run.parked = run.parked, []
        fresh_for: set = set()
        for exc, item in items:
            st = run.state(exc.host)
            fresh = exc.host not in fresh_for
            if fresh:
                fresh_for.add(exc.host)
                st.browser_extra += 1
                if st.browser_dead == 'sessions-used':
                    st.browser_dead = None
            ctx = _Ctx(method=exc.method, url=exc.url, host=exc.host, kw=dict(exc.request), key=exc.key, state=st)
            t0 = self._clock()
            out: Optional[Tuple[Optional[Response], Optional[str]]] = None
            try:
                if self.browser_on and not st.browser_dead:
                    out = await self._rung_browser(ctx, fresh=fresh)
                if out is None:
                    out = await self._rung_residential(ctx, exc.response, force_rotation=True)
            except Exception as err:  # noqa: BLE001
                logger.debug('scrapely.unblock: parked retry failed (%s)', type(err).__name__)
                out = None
            secs = self._clock() - t0
            if out is not None and out[0] is not None and out[1] is None:
                LEDGER.rung(exc.host, 'retry', 'passed', secs)
                if LEDGER.take_back(exc.key):
                    LEDGER.report_soon()
                out[0].rung = 'retry'  # type: ignore[attr-defined]
                yield item, out[0]
            else:
                LEDGER.rung(exc.host, 'retry', 'blocked', secs)

    async def aclose(self) -> None:
        """Nothing to do per client: the run's shared clients close at Actor shutdown (or ``close_all()``)."""

    close = aclose

    async def __aenter__(self) -> 'Client':
        await self._ensure()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    # ── the ladder ──
    async def _request(self, method: str, url: str, *, optional: bool, key: Optional[str], session: Optional['LadderSession'],
                       kw: Dict[str, Any], up_to: Optional[str] = None) -> Response:
        if up_to is not None and up_to not in LADDER:
            raise ValueError(f'up_to must be one of {", ".join(LADDER)}')
        run = await self._ensure()
        host = (urlsplit(url).hostname or '').lower()
        st = run.state(host)
        body = kw.get('json') if kw.get('json') is not None else (kw.get('data') if kw.get('data') is not None else kw.get('content'))
        loss_key = key or request_key(method, url if not kw.get('params') else f'{url}?{kw.get("params")!r}', body)
        ctx = _Ctx(method=method, url=url, host=host, kw=kw, key=loss_key, state=st, session=session,
                   top=LADDER.index(up_to) if up_to else len(LADDER) - 1)
        if self.backoff_reason:
            LEDGER.host(host).backoff_reason = self.backoff_reason
        rec = LEDGER.start_request(host)
        t0 = self._clock()
        delivered = False
        try:
            resp = await self._ladder(ctx)
            delivered = True
            if LEDGER.take_back(loss_key):  # the same page was given up earlier and came through now
                LEDGER.report_soon()
            return resp
        except Blocked as exc:
            if not optional and LEDGER.add_loss(Loss(key=loss_key, host=host, url=url, rungs=exc.rungs, reason=exc.reason)):
                LEDGER.report_soon()
            exc.optional = optional
            raise
        finally:
            LEDGER.end_request(rec, self._clock() - t0, delivered)

    def _start(self, ctx: _Ctx) -> int:
        st = ctx.state
        if ctx.session is not None and ctx.session.start is not None:
            return ctx.session.start
        st.count += 1
        if st.sticky and self.probe_every and st.count % self.probe_every == 0:
            return 0  # every Nth request on a sticky host tries the cheap rung again
        return st.sticky

    async def _ladder(self, ctx: _Ctx) -> Response:
        start = self._start(ctx)
        deadline = self._clock() + self.max_page_secs
        tried: List[str] = []
        last: Optional[Response] = None
        last_reason = ''
        last_error: Optional[BaseException] = None
        climbing = False
        # From the sticky rung up, then the cheaper rungs this request skipped: a page the sticky rung cannot
        # deliver (a browser that meets a check on one path) still gets rung 1 and the others before it is lost.
        start = min(start, ctx.top)
        order = list(range(start, ctx.top + 1)) + list(range(0, start))
        try:
            for idx in order:
                rung = LADDER[idx]
                if idx > 0:
                    if not climbing:
                        LEDGER.climb_enter()
                        climbing = True
                    refused = self._climb_refused()
                    if refused:
                        with LEDGER.lock:
                            LEDGER.budget_hits += 1
                        last_reason = refused
                        break
                    if rung in ('solver', 'residential') and self._clock() > deadline:
                        LEDGER.rung(ctx.host, rung, 'skipped')
                        LEDGER.skip(ctx.host, f'{rung}:page-deadline')
                        continue
                t = self._clock()
                try:
                    out = await self._rung(rung, ctx, last)
                except (TransportError, asyncio.TimeoutError, OSError) as exc:
                    LEDGER.rung(ctx.host, rung, 'error', self._clock() - t)
                    tried.append(rung)
                    last_error = exc
                    continue
                if out is None:
                    continue  # skipped (recorded by the rung)
                resp, reason = out
                tried.append(rung)
                secs = self._clock() - t
                if reason is None and resp is not None:
                    LEDGER.rung(ctx.host, rung, 'passed', secs)
                    if ctx.session is not None:
                        ctx.session.start = idx if idx > 0 else None
                    elif idx != ctx.state.sticky:
                        ctx.state.sticky = idx
                    resp.rung = rung  # type: ignore[attr-defined]
                    return resp
                LEDGER.rung(ctx.host, rung, 'blocked', secs)
                LEDGER.vendor(ctx.host, reason)
                last, last_reason = resp, reason or 'blocked'
        finally:
            if climbing:
                LEDGER.climb_exit()
        if last is None and last_error is not None and not last_reason:
            raise last_error  # nothing blocked: a network failure, not a block
        reason = last_reason or 'blocked'
        if ctx.state.vendor_down and solver_vendor(last):
            reason = f'solver-down ({ctx.state.vendor_down})'
        message = (f'{ctx.host}: blocked after every network option ({", ".join(tried) or "none tried"}; '
                   f'last: {reason})')
        raise Blocked(message, host=ctx.host, url=ctx.url, method=ctx.method, rungs=tried, reason=reason,
                      response=last, key=ctx.key, request=ctx.kw)

    async def _rung(self, rung: str, ctx: _Ctx, last: Optional[Response]) -> Optional[Tuple[Optional[Response], Optional[str]]]:
        if rung == 'identity':
            return await self._rung_identity(ctx)
        if rung == 'solver':
            return await self._rung_solver(ctx, last)
        if rung == 'residential':
            return await self._rung_residential(ctx, last)
        return await self._rung_browser(ctx)

    def _skip(self, ctx: _Ctx, rung: str, why: str) -> None:
        LEDGER.rung(ctx.host, rung, 'skipped')
        LEDGER.skip(ctx.host, f'{rung}:{why}')
        return None

    # rung 1
    async def _rung_identity(self, ctx: _Ctx) -> Tuple[Optional[Response], Optional[str]]:
        http = self._http(self._p1, self.identity_rotations)
        target: Any = ctx.session.http_session(http) if ctx.session is not None else http
        rot = self.identity_rotations
        early = self.solver_on and rot > 1
        first = 1 if early else rot
        resp = await target.request(ctx.method, ctx.url, max_rotations=first, is_blocked=self._soft, **ctx.kw)
        reason = self._blocked(resp)
        if reason and early:
            vendor = solver_vendor(resp)
            go_solve = self._solvable(vendor) and not ctx.state.vendor_down and (await status(vendor))[0]
            if not go_solve:
                resp = await target.request(ctx.method, ctx.url, max_rotations=max(0, rot - first - 1), is_blocked=self._soft, **ctx.kw)
                reason = self._blocked(resp)
        return resp, reason

    # rung 2
    async def _rung_solver(self, ctx: _Ctx, last: Optional[Response]) -> Optional[Tuple[Optional[Response], Optional[str]]]:
        st = ctx.state
        if not self.solver_on:
            return self._skip(ctx, 'solver', 'off')
        if st.solver_session is not None:
            return await self._on_solved(ctx, st.solver_session)
        vendor = solver_vendor(last)
        if vendor is None:
            return self._skip(ctx, 'solver', f'not-solvable-{(last.blocked if last is not None else None) or "none"}')
        if not self._solvable(vendor):
            return self._skip(ctx, 'solver', f'{vendor}-needs-hook' if vendor == 'datadome' else f'{vendor}-unsupported')
        if st.vendor_down:
            return self._skip(ctx, 'solver', st.vendor_down)
        usable, code = await status(vendor)
        if not usable:
            st.vendor_down = code
            return self._skip(ctx, 'solver', code)
        async with st.solver_lock:  # single-flight: one solve per host at a time
            if st.solver_session is not None:
                return await self._on_solved(ctx, st.solver_session)
            return await self._solve_fresh(ctx, self._p1, vendor)

    async def _on_solved(self, ctx: _Ctx, session: Any) -> Tuple[Optional[Response], Optional[str]]:
        st = ctx.state
        if st.solver_slots is None:
            st.solver_slots = asyncio.Semaphore(max(1, self.solver_slots))
        async with st.solver_slots:
            resp = await session.request(ctx.method, ctx.url, is_blocked=self._soft, **ctx.kw)
        reason = self._blocked(resp)
        if reason and st.solver_session is session:
            st.solver_session = None  # solved once per session: a session blocked again is retired
            st.retired.append(session)
        return resp, reason

    async def _solve_fresh(self, ctx: _Ctx, proxy: Any, vendor: str) -> Tuple[Optional[Response], Optional[str]]:
        st = ctx.state
        client = self._http(proxy, 0, SOLVER_FINGERPRINT)
        session = client.session(keep_identity=True)
        page_url = ctx.url if ctx.method == 'GET' else f'{urlsplit(ctx.url).scheme}://{urlsplit(ctx.url).netloc}/'
        page_kw = ctx.kw if ctx.method == 'GET' else {}
        resp = await session.request('GET', page_url, is_blocked=self._soft, **page_kw)
        if not self._blocked(resp) and ctx.method == 'GET':
            st.solver_session = session
            return resp, None
        found = solver_vendor(resp) or vendor
        try:
            attempted, report = await solve(session, page_url, resp, found, self.solve_hook)
        except Exception as exc:  # noqa: BLE001 - VendorUnavailable, SolveAttemptError, IpBanned, rate limits
            if type(exc).__name__ in ('VendorUnavailable', 'SolverUnavailable'):
                st.vendor_down = getattr(exc, 'code', None) or 'vendor-down'
            LEDGER.skip(ctx.host, f'solver:{type(exc).__name__}')
            await _close_quiet(session)
            return resp, self._blocked(resp) or 'solver-failed'
        if not attempted:
            await _close_quiet(session)
            return resp, self._blocked(resp) or 'solver-declined'
        after = await session.request(ctx.method, ctx.url, is_blocked=self._soft, **ctx.kw)
        reason = self._blocked(after)
        if report is not None:
            try:
                await report(reason is None)
            except Exception:  # noqa: BLE001
                pass
        if reason:
            await _close_quiet(session)
            return after, reason
        st.solver_session = session
        return after, None

    # rung 3
    async def _rung_residential(self, ctx: _Ctx, last: Optional[Response], force_rotation: bool = False) -> Optional[Tuple[Optional[Response], Optional[str]]]:
        st = ctx.state
        vendor = solver_vendor(last)
        if vendor and st.vendor_down:
            # The solver for this vendor is down: no more exits for pages only it can answer (SDK solver rules).
            return self._skip(ctx, 'residential', 'solver-down')
        can_solve = self.solver_on and self._solvable(vendor) and not st.vendor_down
        if self._p3 is None and not can_solve:
            return self._skip(ctx, 'residential', 'no-residential-proxy')
        if self._same13 and not can_solve and not force_rotation:
            return self._skip(ctx, 'residential', 'same-as-identity')
        resp, reason = last, self._blocked(last) if last is not None else 'blocked'
        if (not self._same13 or force_rotation) and self._p3 is not None:
            http3 = self._http(self._p3, self.residential_rotations)
            resp = await http3.request(ctx.method, ctx.url, is_blocked=self._soft, **ctx.kw)
            reason = self._blocked(resp)
            if reason is None:
                return resp, None
            vendor = solver_vendor(resp) or vendor
            can_solve = self.solver_on and self._solvable(vendor) and not st.vendor_down
        if can_solve and (await status(vendor))[0]:
            async with st.solver_lock:
                if st.solver_session is not None:
                    return await self._on_solved(ctx, st.solver_session)
                return await self._solve_fresh(ctx, self._p3 if self._p3 is not None else self._p1, vendor)
        return resp, reason

    # rung 4
    async def _rung_browser(self, ctx: _Ctx, fresh: bool = False) -> Optional[Tuple[Optional[Response], Optional[str]]]:
        if not self.browser_on:
            return self._skip(ctx, 'browser', 'off')
        from scrapely.http._client import _with_params
        from scrapely.http._headers import encode_body

        kw = ctx.kw
        url = _with_params(ctx.url, kw.get('params'))
        body, ctype = encode_body(kw.get('data'), kw.get('json'), kw.get('content'))
        headers = dict(kw.get('headers') or {})
        if ctype and not any(k.lower() == 'content-type' for k in headers):
            headers['content-type'] = ctype
        follow = kw.get('allow_redirects', True)
        for attempt in range(2):
            session = await self._browser_for(ctx, fresh=fresh or attempt > 0)
            if session is None:
                return None
            try:
                resp, reason = await session.fetch(ctx.method, url, headers, body, follow)
            except Exception as exc:  # noqa: BLE001 - the session broke (or another request replaced it)
                await self._drop_browser(ctx.state, session)
                if attempt == 0:
                    continue
                raise TransportError('browser', f'the browser session failed ({type(exc).__name__})', exc) from exc
            if reason is None:
                return resp, None
            await self._drop_browser(ctx.state, session)  # the site keeps its check on this session
            if attempt == 0 and not ctx.state.browser_dead:
                continue
            return resp, reason
        return None

    async def _drop_browser(self, st: _HostState, session: BrowserSession) -> None:
        async with st.browser_lock:
            if st.browser is session:
                st.browser = None
                await session.close()

    async def _browser_for(self, ctx: _Ctx, fresh: bool = False) -> Optional[BrowserSession]:
        st = ctx.state
        async with st.browser_lock:  # single-flight warm-up per host
            if st.browser is not None and st.browser.opened and not fresh:
                return st.browser
            if st.browser is not None and fresh:
                old, st.browser = st.browser, None
                await old.close()
            while True:
                if st.browser_dead:
                    self._skip(ctx, 'browser', st.browser_dead)
                    return None
                if st.browser_opens >= self.max_browser_sessions + st.browser_extra:
                    st.browser_dead = 'sessions-used'
                    continue
                st.browser_opens += 1
                self._run.browser_sessions += 1
                pay = (lambda: _actor.charge(self.browser_charge_event)) if self.browser_charge_event else None
                origin = f'{urlsplit(ctx.url).scheme}://{urlsplit(ctx.url).netloc}'
                session = self._browser_factory(origin, self.country, pay=pay, slots=self.browser_slots,
                                                is_block=self._soft_reason, log=self.log)
                try:
                    await session.open()
                except BrowserUnavailable as exc:
                    st.browser_dead = 'unavailable'
                    self.log(f'scrapely.unblock: no browser session for {ctx.host}: {exc}.')
                    continue
                except BrowserBlocked:
                    LEDGER.skip(ctx.host, 'browser:session-kept-check')
                    continue
                except Exception as exc:  # noqa: BLE001
                    LEDGER.skip(ctx.host, 'browser:session-error')
                    logger.debug('scrapely.unblock: browser open failed (%s)', type(exc).__name__)
                    continue
                st.browser = session
                return session

    def _soft_reason(self, resp: Response) -> Optional[str]:
        verdict = self._soft(resp)
        if verdict:
            return verdict if isinstance(verdict, str) else 'custom'
        return None


class LadderSession:
    """Requests that share one identity and cookie jar on rung 1 (a login-free multi-step flow: home page,
    then its API). When a request of the session climbs, the session's later requests start on the rung
    that delivered it. Cookies belong to each transport: a rung-1 cookie is not carried into the browser."""

    def __init__(self, client: Client) -> None:
        self.client = client
        self.start: Optional[int] = None
        self._http_session: Any = None

    def http_session(self, http: AsyncClient) -> Any:
        if self._http_session is None:
            self._http_session = http.session()
        return self._http_session

    @property
    def cookies(self) -> Any:
        return self._http_session.cookies if self._http_session is not None else {}

    async def request(self, method: str, url: str, *, optional: bool = False, key: Optional[str] = None, **kw: Any) -> Response:
        return await self.client._request(method.upper(), url, optional=optional, key=key, session=self, kw=kw)

    async def get(self, url: str, **kw: Any) -> Response:
        return await self.request('GET', url, **kw)

    async def post(self, url: str, **kw: Any) -> Response:
        return await self.request('POST', url, **kw)

    async def put(self, url: str, **kw: Any) -> Response:
        return await self.request('PUT', url, **kw)

    async def delete(self, url: str, **kw: Any) -> Response:
        return await self.request('DELETE', url, **kw)

    async def aclose(self) -> None:
        if self._http_session is not None:
            await _close_quiet(self._http_session)
            self._http_session = None

    close = aclose

    async def __aenter__(self) -> 'LadderSession':
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()


async def _close_quiet(session: Any) -> None:
    try:
        await asyncio.wait_for(session.aclose(), 10)
    except BaseException:  # noqa: BLE001 - closing is best effort
        pass


def _write_bytes(path: str, data: bytes) -> None:
    with open(path, 'wb') as fh:
        fh.write(data)


async def close_all() -> None:
    """Close the run's shared clients and browser sessions (also done at Actor shutdown)."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    run = _RUNS.pop(id(loop), None)
    if run is not None:
        await run.close()
