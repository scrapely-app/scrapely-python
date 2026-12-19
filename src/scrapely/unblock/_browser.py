"""Rung 4: a hosted-browser session for one site origin.

The session opens ``https://host/`` in the platform's remote browser (its own exit, in the site's country),
waits until the site's check is gone, then reads requests with ``fetch()`` inside that page: same cookies,
same exit, binary-safe (bytes travel base64). Extracted from idealista-scraper ``src/browser_exit.py``.

Transport: Playwright when it is installed, else a minimal CDP client over ``websockets`` (an SDK
dependency), so HTTP-only Actors get the rung without Playwright in their image.

Limits (stated in the docs): one origin per session (a cross-origin GET is opened as a page instead);
the browser sets forbidden headers itself (cookie, user-agent, sec-*); Set-Cookie is not readable; the
remote browser never takes a proxy.
"""

from __future__ import annotations

import asyncio
import base64
import os
import re
from typing import Any, Awaitable, Callable, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from scrapely.http import Response, detect_block

CONNECT_TIMEOUT = 90.0
WARM_WAIT_SECS = 30.0  # sessions that clear do so in 2-17 s (idealista); the ones that do not stay stuck
PAGE_WAIT_SECS = 15.0
SETTLE_WAITS = (2.0, 4.0)
FETCH_TIMEOUT = 90.0
MAX_BODY = 20 * 1024 * 1024
# Headers fetch() may not set (the browser owns them); dropped instead of failing the fetch.
FORBIDDEN_HEADERS = frozenset({
    'accept-charset', 'accept-encoding', 'access-control-request-headers', 'access-control-request-method',
    'connection', 'content-length', 'cookie', 'cookie2', 'date', 'dnt', 'expect', 'host', 'keep-alive',
    'origin', 'referer', 'te', 'trailer', 'transfer-encoding', 'upgrade', 'user-agent', 'via',
})

_CHECKING_TITLE = re.compile(r'just a moment|um momento|un momento|un instant|attention required|access denied|'
                             r'robot or human|security check|verify you are human|pardon our interruption', re.I)
_CHECKING_HTML = re.compile(r'challenge-platform|cf_chl_opt|captcha-delivery\.com|px-captcha|_pxCaptcha|'
                            r'/_Incapsula_Resource|errors\.edgesuite\.net', re.I)

FETCH_JS = """async ([url, method, headers, body64, follow, maxBody]) => {
    try {
        const init = {method, credentials: "include", redirect: follow ? "follow" : "manual", headers};
        if (body64 !== null) {
            const bin = atob(body64);
            const arr = new Uint8Array(bin.length);
            for (let i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
            init.body = arr;
        }
        const r = await fetch(url, init);
        const hs = [];
        r.headers.forEach((v, k) => hs.push([k, v]));
        if (r.type === "opaqueredirect") return {status: 302, type: r.type, url, headers: hs, body: ""};
        let buf = new Uint8Array(await r.arrayBuffer());
        if (buf.length > maxBody) buf = buf.subarray(0, maxBody);
        let s = "";
        for (let i = 0; i < buf.length; i += 0x8000) s += String.fromCharCode.apply(null, buf.subarray(i, i + 0x8000));
        return {status: r.status, type: r.type, url: r.url, headers: hs, body: btoa(s)};
    } catch (e) {
        return {status: -1, type: "error", url, headers: [], body: "", error: String(e)};
    }
}"""


class BrowserUnavailable(Exception):
    """No browser session can be opened (no CDP_URL, not paid, connection refused)."""


class BrowserBlocked(Exception):
    """The session opened but the site kept its check on it."""


def endpoint(country: Optional[str]) -> Optional[str]:
    raw = ''
    try:
        from scrapely.patch_browser_pool import get_cdp_url  # explicit set_cdp_url() wins, else CDP_URL

        raw = (get_cdp_url() or '').strip()
    except Exception:  # noqa: BLE001
        raw = (os.environ.get('CDP_URL') or '').strip()
    if not raw:
        return None
    if not country:
        return raw
    parts = urlsplit(raw)
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != 'proxy_country']
    query.append(('proxy_country', country.upper()))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def page_is_checking(title: str, html: str) -> bool:
    return bool(_CHECKING_TITLE.search(title or '')) or bool(_CHECKING_HTML.search((html or '')[:8000]))


def to_response(result: dict, url: str, method: str) -> Response:
    body = b''
    raw = result.get('body') or ''
    if raw:
        try:
            body = base64.b64decode(raw)
        except Exception:  # noqa: BLE001
            body = b''
    headers: List[Tuple[str, str]] = [(str(k), str(v)) for k, v in (result.get('headers') or [])]
    return Response(int(result.get('status') or 0), headers, body, str(result.get('url') or url), profile='hosted-browser', request_method=method)


class _PlaywrightPage:
    """Playwright's page behind the same small interface as CdpPage."""

    def __init__(self, pw: Any, browser: Any, page: Any) -> None:
        self._pw, self._browser, self._page = pw, browser, page

    @classmethod
    async def connect(cls, target: str) -> '_PlaywrightPage':
        from playwright.async_api import async_playwright

        pw = await async_playwright().start()
        try:
            browser = await asyncio.wait_for(pw.chromium.connect_over_cdp(target, timeout=75_000), CONNECT_TIMEOUT)
        except BaseException:
            await pw.stop()
            raise
        context = browser.contexts[0] if browser.contexts else await browser.new_context()
        page = context.pages[0] if context.pages else await context.new_page()
        return cls(pw, browser, page)

    async def goto(self, url: str, timeout: float = 45.0) -> Optional[int]:
        r = await asyncio.wait_for(self._page.goto(url, wait_until='domcontentloaded', timeout=int(timeout * 1000)), timeout + 15)
        return r.status if r is not None else None

    async def title(self) -> str:
        return await asyncio.wait_for(self._page.title(), 15)

    async def content(self) -> str:
        return await asyncio.wait_for(self._page.content(), 30)

    async def call_function(self, source: str, args: list, timeout: float = FETCH_TIMEOUT) -> Any:
        return await asyncio.wait_for(self._page.evaluate(source, args), timeout)

    async def close(self) -> None:
        for closer in (getattr(self._browser, 'close', None), getattr(self._pw, 'stop', None)):
            if closer is None:
                continue
            try:
                await asyncio.wait_for(closer(), 15)
            except Exception:  # noqa: BLE001
                pass


async def connect_page(target: str) -> Any:
    """Playwright when installed, else the SDK's CDP client."""
    try:
        import playwright.async_api  # noqa: F401
    except Exception:  # noqa: BLE001
        from ._cdp import CdpPage

        return await CdpPage.connect(target)
    return await _PlaywrightPage.connect(target)


class BrowserSession:
    """One remote-browser page warmed up on ``origin``; ``fetch()`` reads requests from inside it."""

    def __init__(
        self,
        origin: str,
        country: Optional[str],
        *,
        pay: Optional[Callable[[], Awaitable[bool]]] = None,
        slots: int = 4,
        is_block: Optional[Callable[[Response], Optional[str]]] = None,
        log: Optional[Callable[[str], None]] = None,
        connect: Optional[Callable[[str], Awaitable[Any]]] = None,
    ) -> None:
        self.origin = origin.rstrip('/')
        self.country = country
        self.pay = pay
        self.slots = asyncio.Semaphore(max(1, slots))
        self.is_block = is_block
        self.log = log or (lambda _m: None)
        self.recovering = asyncio.Lock()
        self._connect = connect or connect_page
        self._page: Any = None
        self.opened = False

    async def open(self) -> None:
        target = endpoint(self.country)
        if not target:
            raise BrowserUnavailable('no hosted browser is configured for this run')
        if self.pay is not None and not await self.pay():
            raise BrowserUnavailable('the run could not pay for a browser session')
        try:
            self._page = await self._connect(target)
        except Exception as exc:  # noqa: BLE001
            text = re.sub(r'wss?://\S+', '<browser>', (str(exc).splitlines() or [''])[0])[:120]
            raise BrowserUnavailable(f'the browser session could not start ({type(exc).__name__} {text})'.strip()) from exc
        self.opened = True
        try:
            passed = await self._navigate(self.origin + '/', WARM_WAIT_SECS)
        except Exception as exc:  # noqa: BLE001
            await self.close()
            raise BrowserBlocked(f'the browser could not open the site ({type(exc).__name__})') from exc
        if not passed:
            await self.close()
            raise BrowserBlocked('the site kept its check in the browser')
        self.log(f'scrapely.unblock: the browser passed the check of {urlsplit(self.origin).hostname}.')

    async def close(self) -> None:
        self.opened = False
        page, self._page = self._page, None
        if page is not None:
            try:
                await page.close()
            except Exception:  # noqa: BLE001
                pass

    async def _navigate(self, url: str, wait: float) -> bool:
        """Open a page and wait until no check stands in front of it."""
        status = await self._page.goto(url)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait
        while loop.time() < deadline:
            try:
                title = await self._page.title()
                html = await self._page.content()
            except Exception:  # noqa: BLE001
                await asyncio.sleep(1.5)
                continue
            refused = status in (403, 429) and len(html) < 20_000
            if not page_is_checking(title, html) and not refused:
                return True
            await asyncio.sleep(1.5)
            status = None  # a check that cleared reloads the page; only the first answer's status counts
        return False

    async def _fetch_once(self, method: str, url: str, headers: dict, body: Optional[bytes], follow: bool) -> Response:
        safe = {k: v for k, v in (headers or {}).items() if k.lower() not in FORBIDDEN_HEADERS and not k.lower().startswith(('sec-', 'proxy-'))}
        async with self.slots:
            result = await self._page.call_function(
                FETCH_JS, [url, method, safe, base64.b64encode(body).decode() if body is not None else None, follow, MAX_BODY], FETCH_TIMEOUT
            )
        if not isinstance(result, dict):
            raise RuntimeError('the in-page fetch returned nothing')
        if int(result.get('status') or 0) == -1:
            if method == 'GET':
                # A fetch the page may not make (another origin, CORS): open the URL as a page instead.
                return await self._page_response(url)
            raise RuntimeError(str(result.get('error') or 'fetch failed')[:120])
        return to_response(result, url, method)

    async def _page_response(self, url: str) -> Response:
        async with self.slots:
            status = await self._page.goto(url)
            html = await self._page.content()
        return Response(status or 200, [('content-type', 'text/html; charset=utf-8')], html.encode('utf-8'), url, profile='hosted-browser', request_method='GET')

    def _blocked(self, resp: Response) -> Optional[str]:
        hdrs = {k.lower(): v for k, v in resp.headers.multi_items()}
        reason = detect_block(resp.status_code, hdrs, resp.content)
        if reason is None and self.is_block is not None:
            reason = self.is_block(resp)
        return reason

    async def fetch(self, method: str, url: str, headers: dict, body: Optional[bytes], follow: bool = True) -> Tuple[Optional[Response], Optional[str]]:
        """(response, None) when the page came through; (last response, block reason) when the check stayed
        after settling and opening the URL itself. Raises when the session broke."""
        if self.recovering.locked():
            async with self.recovering:  # another request is clearing a check: wait for it
                pass
        resp = await self._fetch_once(method, url, headers, body, follow)
        reason = self._blocked(resp)
        if reason is None:
            return resp, None
        async with self.recovering:
            for pause in SETTLE_WAITS:
                await asyncio.sleep(pause)
                try:
                    resp = await self._fetch_once(method, url, headers, body, follow)
                except Exception:  # noqa: BLE001
                    continue
                reason = self._blocked(resp)
                if reason is None:
                    return resp, None
            if method == 'GET':
                try:
                    if await self._navigate(url, PAGE_WAIT_SECS):
                        resp = await self._fetch_once(method, url, headers, body, follow)
                        reason = self._blocked(resp)
                        if reason is None:
                            return resp, None
                except Exception:  # noqa: BLE001
                    pass
        return resp, reason or 'browser'
