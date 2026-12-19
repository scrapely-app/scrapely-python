"""Rung 2 helpers: which blocks the platform solver can answer, its status check, and the solve itself.

The solve runs on a kept scrapely.http session (one identity, jar and exit) pinned to Chrome 154 on macOS,
the profile the solver's provider answers for (``scrapely.solver`` docs). Akamai (SBSD bundle and the
``_abck`` sensor) is solved with ``AkamaiSensor`` on that session. DataDome is not solved on scrapely.http
sessions in this version (the solver reads and writes cookies through a cookie jar these sessions do not
expose); an Actor with its own DataDome flow passes it as ``solve=``.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Optional, Tuple

SOLVER_PROFILE = 'chrome-154-macos'
SOLVER_FINGERPRINT = {
    'browsers': [{'name': 'chrome', 'min_version': 154, 'max_version': 154}],
    'operating_systems': ['macos'],
}
# Vendors the platform has a solver for (perimeterx / kasada answer "unsupported" in the status check today).
ASKABLE = ('datadome', 'akamai', 'akamai-sbsd', 'perimeterx', 'kasada')
BUILT_IN = ('akamai', 'akamai-sbsd')

SolveHook = Callable[[Any, str, Any, str], Awaitable[bool]]


def solver_vendor(resp: Any) -> Optional[str]:
    """The solver vendor behind a blocked response, or None (Cloudflare, plain 403/429, unknown)."""
    if resp is None:
        return None
    try:
        from scrapely.solver import detect_vendor

        found = detect_vendor(int(resp.status_code), resp.text or '')
    except Exception:  # noqa: BLE001
        found = None
    if found:
        return found
    blocked = getattr(resp, 'blocked', None)
    if blocked in ('datadome', 'akamai', 'perimeterx'):
        return blocked
    return None


async def status(vendor: str) -> Tuple[bool, str]:
    """(usable, code) from the platform's free, cached status check. Never raises."""
    try:
        from scrapely.solver import solver_status_async

        st = await solver_status_async(vendor)
    except Exception:  # noqa: BLE001
        return False, 'status-unknown'
    return bool(st.get('usable')), str(st.get('code') or st.get('status') or 'unknown')


async def solve(session: Any, url: str, resp: Any, vendor: str, hook: Optional[SolveHook]) -> Tuple[bool, Optional[Callable[[bool], Awaitable[None]]]]:
    """Solve on ``session``. Returns (attempted, report) where ``report(ok)`` tells the platform whether the
    site accepted the answer. Raises the solver's errors (VendorUnavailable, SolveAttemptError, ...)."""
    if hook is not None:
        return bool(await hook(session, url, resp, vendor)), None
    if vendor in BUILT_IN:
        from scrapely.solver import AkamaiSensor

        sensor = AkamaiSensor(profile_id=SOLVER_PROFILE)
        await sensor.solve(session, url, resp.text or '')

        async def report(ok: bool) -> None:
            await sensor.report(session, ok)

        return True, report
    return False, None
