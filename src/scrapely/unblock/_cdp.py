"""A minimal Chrome DevTools Protocol page over the SDK's own ``websockets`` dependency.

Used for the browser rung when Playwright is not installed (most HTTP-only Actors), so those Actors get
rung 4 without a bigger image. It does only what the rung needs: open a page, navigate, read the title and
HTML, and evaluate a function (the in-page ``fetch()``). Playwright is used instead when it is installed.
"""

from __future__ import annotations

import asyncio
import itertools
import json
from typing import Any, Dict, Optional

CALL_TIMEOUT = 60.0


class CdpError(RuntimeError):
    pass


class CdpPage:
    """One page target of a remote browser, attached in flat session mode."""

    def __init__(self) -> None:
        self._ws: Any = None
        self._ids = itertools.count(1)
        self._pending: Dict[int, asyncio.Future] = {}
        self._reader: Optional[asyncio.Task] = None
        self._session: Optional[str] = None
        self.closed = False

    @classmethod
    async def connect(cls, endpoint: str, timeout: float = 75.0) -> 'CdpPage':
        import websockets

        page = cls()
        last: Optional[BaseException] = None
        for attempt in range(3):  # a remote browser at capacity answers 429/503 for a moment
            try:
                page._ws = await asyncio.wait_for(
                    websockets.connect(endpoint, max_size=None, ping_interval=20, ping_timeout=60, open_timeout=timeout), timeout + 5
                )
                break
            except Exception as exc:  # noqa: BLE001
                last = exc
                await asyncio.sleep(1.0 + 2.0 * attempt)
        if page._ws is None:
            raise CdpError(f'could not connect ({type(last).__name__})')
        page._reader = asyncio.get_running_loop().create_task(page._read())
        try:
            targets = await page.call('Target.getTargets')
            target_id = next((t['targetId'] for t in targets.get('targetInfos') or [] if t.get('type') == 'page'), None)
            if target_id is None:
                target_id = (await page.call('Target.createTarget', {'url': 'about:blank'}))['targetId']
            attached = await page.call('Target.attachToTarget', {'targetId': target_id, 'flatten': True})
            page._session = attached['sessionId']
            await page.call('Page.enable', session=True)
            await page.call('Runtime.enable', session=True)
        except BaseException:
            await page.close()
            raise
        return page

    async def _read(self) -> None:
        try:
            async for raw in self._ws:
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                fut = self._pending.pop(msg.get('id'), None) if 'id' in msg else None
                if fut is None or fut.done():
                    continue
                if 'error' in msg:
                    fut.set_exception(CdpError(str(msg['error'].get('message') or msg['error'])[:200]))
                else:
                    fut.set_result(msg.get('result') or {})
        except Exception:  # noqa: BLE001 - the connection ended
            pass
        finally:
            self.closed = True
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(CdpError('the browser connection closed'))
            self._pending.clear()

    async def call(self, method: str, params: Optional[dict] = None, *, session: bool = False, timeout: float = CALL_TIMEOUT) -> dict:
        if self.closed or self._ws is None:
            raise CdpError('the browser connection is closed')
        msg_id = next(self._ids)
        msg: Dict[str, Any] = {'id': msg_id, 'method': method, 'params': params or {}}
        if session:
            msg['sessionId'] = self._session
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[msg_id] = fut
        await self._ws.send(json.dumps(msg))
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._pending.pop(msg_id, None)

    async def evaluate(self, expression: str, timeout: float = CALL_TIMEOUT) -> Any:
        result = await self.call('Runtime.evaluate', {'expression': expression, 'awaitPromise': True, 'returnByValue': True}, session=True, timeout=timeout)
        if result.get('exceptionDetails'):
            text = result['exceptionDetails'].get('text') or 'evaluation failed'
            raise CdpError(str(text)[:200])
        return (result.get('result') or {}).get('value')

    async def call_function(self, source: str, args: list, timeout: float = CALL_TIMEOUT) -> Any:
        return await self.evaluate(f'({source})({json.dumps(args)})', timeout)

    async def goto(self, url: str, timeout: float = 45.0) -> Optional[int]:
        """Navigate and wait for the document; returns the navigation's HTTP status when the browser knows it."""
        nav = await self.call('Page.navigate', {'url': url}, session=True, timeout=timeout)
        if nav.get('errorText'):
            raise CdpError(f'navigation failed ({nav["errorText"]})')
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            try:
                state = await self.evaluate('document.readyState', timeout=10)
            except CdpError:
                state = None
            if state in ('interactive', 'complete'):
                break
            await asyncio.sleep(0.5)
        try:
            status = await self.evaluate(
                "(() => { const n = performance.getEntriesByType('navigation')[0]; return n && n.responseStatus ? n.responseStatus : null })()",
                timeout=10,
            )
            return int(status) if status else None
        except (CdpError, ValueError, TypeError):
            return None

    async def title(self) -> str:
        return str(await self.evaluate('document.title', timeout=15) or '')

    async def content(self) -> str:
        return str(await self.evaluate('document.documentElement ? document.documentElement.outerHTML : ""', timeout=30) or '')

    async def close(self) -> None:
        self.closed = True
        try:
            if self._ws is not None:
                await asyncio.wait_for(self._ws.close(), 10)
        except Exception:  # noqa: BLE001
            pass
        if self._reader is not None:
            self._reader.cancel()
