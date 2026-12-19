"""The run's unblock record: which rung delivered each request, what was lost, and the run outcome.

One record per process (all clients share it). Thread-safe: the sync client runs on its own loop thread.

- Losses are keyed by request (method, URL and a hash of the body) or by the input an Actor names in
  ``lost()``, so the same page given up twice counts once, and a later success takes it back.
- The outcome goes to the platform on the run itself (``PUT /v2/actor-runs/{id} {"outcome": …}``):
  at the first loss (so a crash or kill still leaves it), again when losses change (at most every
  ``REPORT_EVERY_SECS``), and at ``end()`` / Actor shutdown.
- No key-value store record is read or written: storage operations are billed to the run's user, and these
  are the platform's own stats. The counters ride in the outcome's ``ladderSteps`` (rung passed/tried, losses,
  parks, recoveries, budget hits, peak requests in flight, p50/p95 seconds, top skip reasons), which the
  platform stores in its own table. ``unblock.stats()`` gives the full record in code. A rebooted or
  resurrected run starts a new record: the platform keeps the earlier generation's partial outcome (G2).
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import random
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from . import _actor

logger = logging.getLogger('scrapely.unblock')

RUNGS = ('identity', 'solver', 'residential', 'browser', 'retry')
REPORT_EVERY_SECS = 60.0
_RESERVOIR = 256
_MAX_LOSSES_KEPT = 2000
_MAX_STEPS = 20


def request_key(method: str, url: str, body: Any = None) -> str:
    """One page: method + URL + a hash of the body (GraphQL POSTs to one URL are different pages)."""
    h = ''
    if body is not None:
        raw = body if isinstance(body, (bytes, bytearray)) else repr(body).encode('utf-8', 'replace')
        h = '#' + hashlib.sha1(bytes(raw)).hexdigest()[:16]
    return f'{method.upper()} {url}{h}'


@dataclass
class RungCount:
    tried: int = 0
    passed: int = 0
    blocked: int = 0
    errors: int = 0
    skipped: int = 0
    secs: float = 0.0


@dataclass
class Loss:
    key: str
    host: str
    url: str
    rungs: List[str]
    reason: str
    kind: str = 'page'  # page (a request every rung was tried on) | input (named by the Actor)
    at: float = field(default_factory=time.time)


class HostRecord:
    def __init__(self, host: str) -> None:
        self.host = host
        self.rungs: Dict[str, RungCount] = {r: RungCount() for r in RUNGS}
        self.requests = 0  # requests the Actor made (not attempts)
        self.delivered = 0
        self.in_flight = 0
        self.peak_in_flight = 0
        self.durations: List[float] = []
        self._seen = 0
        self.skips: Dict[str, int] = {}
        self.vendors: Dict[str, int] = {}
        self.backoff_reason: Optional[str] = None

    def duration(self, secs: float, rng: random.Random) -> None:
        self._seen += 1
        if len(self.durations) < _RESERVOIR:
            self.durations.append(secs)
        else:
            j = rng.randrange(self._seen)
            if j < _RESERVOIR:
                self.durations[j] = secs

    def as_dict(self) -> Dict[str, Any]:
        d = sorted(self.durations)

        def pct(p: float) -> Optional[float]:
            return round(d[min(len(d) - 1, int(p * len(d)))], 3) if d else None

        return {
            'requests': self.requests,
            'delivered': self.delivered,
            'peakInFlight': self.peak_in_flight,
            'p50Secs': pct(0.5),
            'p95Secs': pct(0.95),
            'rungs': {k: vars(v).copy() for k, v in self.rungs.items() if v.tried or v.skipped},
            'skips': dict(self.skips),
            'vendors': dict(self.vendors),
            **({'backoffReason': self.backoff_reason} if self.backoff_reason else {}),
        }


class Ledger:
    def __init__(self, clock: Any = None) -> None:
        self.lock = threading.Lock()
        self.clock = clock or time.monotonic
        self.rng = random.Random()
        self.hosts: Dict[str, HostRecord] = {}
        self.losses: Dict[str, Loss] = {}
        self.parked = 0
        self.recovered = 0
        self.budget_hits = 0
        self.passthrough: Dict[str, int] = {}
        self.used = False
        self.saved: Optional[int] = None
        self.stopped: Optional[bool] = None
        self.ended = False
        self.version = 0  # bumped on every loss change
        self.reported_version = -1
        self.last_report = 0.0
        self.final_sent = False
        self._report_lock: Optional[asyncio.Lock] = None
        # Ladder wall-clock (any request above rung 1), for the per-run budget.
        self.climbing = 0
        self.climb_since = 0.0
        self.climb_secs = 0.0

    # ── counters ──
    def host(self, host: str) -> HostRecord:
        with self.lock:
            rec = self.hosts.get(host)
            if rec is None:
                rec = self.hosts[host] = HostRecord(host)
            return rec

    def start_request(self, host: str) -> HostRecord:
        rec = self.host(host)
        with self.lock:
            self.used = True
            rec.requests += 1
            rec.in_flight += 1
            rec.peak_in_flight = max(rec.peak_in_flight, rec.in_flight)
        return rec

    def end_request(self, rec: HostRecord, secs: float, delivered: bool) -> None:
        with self.lock:
            rec.in_flight = max(0, rec.in_flight - 1)
            if delivered:
                rec.delivered += 1
            rec.duration(secs, self.rng)

    def rung(self, host: str, rung: str, outcome: str, secs: float = 0.0) -> None:
        """outcome: passed | blocked | error | skipped."""
        rec = self.host(host)
        with self.lock:
            c = rec.rungs[rung]
            if outcome == 'skipped':
                c.skipped += 1
                return
            c.tried += 1
            c.secs += secs
            if outcome == 'passed':
                c.passed += 1
            elif outcome == 'blocked':
                c.blocked += 1
            else:
                c.errors += 1

    def skip(self, host: str, why: str) -> None:
        rec = self.host(host)
        with self.lock:
            rec.skips[why] = rec.skips.get(why, 0) + 1

    def vendor(self, host: str, vendor: Optional[str]) -> None:
        if not vendor:
            return
        rec = self.host(host)
        with self.lock:
            rec.vendors[vendor] = rec.vendors.get(vendor, 0) + 1

    def climb_enter(self) -> None:
        with self.lock:
            if self.climbing == 0:
                self.climb_since = self.clock()
            self.climbing += 1

    def climb_exit(self) -> None:
        with self.lock:
            self.climbing = max(0, self.climbing - 1)
            if self.climbing == 0:
                self.climb_secs += max(0.0, self.clock() - self.climb_since)

    def climb_time(self) -> float:
        with self.lock:
            extra = max(0.0, self.clock() - self.climb_since) if self.climbing else 0.0
            return self.climb_secs + extra

    # ── losses ──
    def add_loss(self, loss: Loss) -> bool:
        """True when this is a new loss (not a repeat of the same page or input)."""
        with self.lock:
            if loss.key in self.losses:
                return False
            if len(self.losses) >= _MAX_LOSSES_KEPT:
                # Keep counting, but not every URL: an anonymous slot.
                loss = Loss(key=f'{loss.key}', host=loss.host, url='', rungs=loss.rungs, reason=loss.reason, kind=loss.kind)
            self.losses[loss.key] = loss
            self.version += 1
            return True

    def take_back(self, key: str) -> bool:
        with self.lock:
            if self.losses.pop(key, None) is None:
                return False
            self.recovered += 1
            self.version += 1
            return True

    def has_losses(self) -> bool:
        with self.lock:
            return bool(self.losses)

    # ── outcome ──
    def ladder_steps(self) -> List[str]:
        with self.lock:
            totals = {r: RungCount() for r in RUNGS}
            for rec in self.hosts.values():
                for r, c in rec.rungs.items():
                    t = totals[r]
                    t.tried += c.tried
                    t.passed += c.passed
            steps = [f'{r}:{totals[r].passed}/{totals[r].tried}' for r in RUNGS if totals[r].tried]
            if self.losses:
                steps.append(f'lost:{len(self.losses)}')
            if self.parked:
                steps.append(f'parked:{self.parked}')
            if self.recovered:
                steps.append(f'recovered:{self.recovered}')
            if self.budget_hits:
                steps.append(f'budget:{self.budget_hits}')
            if self.hosts:
                steps.append(f'peak-inflight:{max(rec.peak_in_flight for rec in self.hosts.values())}')
                durs = sorted(d for rec in self.hosts.values() for d in rec.durations)
                if durs:
                    steps.append(f'p50:{durs[len(durs) // 2]:.1f}s')
                    steps.append(f'p95:{durs[min(len(durs) - 1, int(0.95 * len(durs)))]:.1f}s')
                skips: Dict[str, int] = {}
                for rec in self.hosts.values():
                    for why, n in rec.skips.items():
                        skips[why] = skips.get(why, 0) + n
                for why, n in sorted(skips.items(), key=lambda kv: -kv[1])[:3]:
                    steps.append(f'skip:{why}:{n}')
                if len(self.hosts) > 1:
                    steps.append(f'hosts:{len(self.hosts)}')
            return [s[:60] for s in steps[:_MAX_STEPS]]

    def main_host(self) -> Optional[str]:
        with self.lock:
            if self.losses:
                counts: Dict[str, int] = {}
                for loss in self.losses.values():
                    counts[loss.host] = counts.get(loss.host, 0) + 1
                return max(counts.items(), key=lambda kv: kv[1])[0] or None
            best, score = None, 0
            for host, rec in self.hosts.items():
                s = sum(c.tried for r, c in rec.rungs.items() if r != 'identity')
                if s > score:
                    best, score = host, s
            return best

    def outcome(self) -> Dict[str, Any]:
        steps = self.ladder_steps()
        host = self.main_host()
        with self.lock:
            saved = self.saved
            pages_lost = sum(1 for loss in self.losses.values() if loss.kind == 'page')
            inputs_lost = sum(1 for loss in self.losses.values() if loss.kind == 'input')
            total = sum(rec.delivered for rec in self.hosts.values()) + pages_lost
            if not self.losses:
                body: Dict[str, Any] = {'kind': 'complete', 'ladderSteps': steps}
                if saved is not None:
                    body['savedRows'] = saved
                return body
            stopped = self.stopped if self.stopped is not None else (saved == 0)
            body = {
                'kind': 'partial_blocked',
                'class': 'stopped' if stopped else 'per_input',
                'pagesLost': pages_lost,
                'pagesTotal': total,
                'wholeInputLost': inputs_lost > 0,
                'ladderSteps': steps,
            }
            if saved is not None:
                body['savedRows'] = saved
        if host:
            body['host'] = host
        return body

    def as_dict(self) -> Dict[str, Any]:
        body = self.outcome()
        with self.lock:
            return {
                'version': 1,
                'climbSecs': round(self.climb_secs, 3),
                'hosts': {h: rec.as_dict() for h, rec in self.hosts.items()},
                'losses': [
                    {'key': l.key, 'host': l.host, 'url': l.url[:500], 'rungs': l.rungs, 'reason': l.reason[:200], 'kind': l.kind}
                    for l in list(self.losses.values())[:500]
                ],
                'lossCount': len(self.losses),
                'parked': self.parked,
                'recovered': self.recovered,
                'budgetHits': self.budget_hits,
                'passthrough': dict(self.passthrough),
                'outcome': body,
            }

    # ── reporting ──
    def _lock(self) -> asyncio.Lock:
        # One report at a time per loop; reports from the sync client's loop go through the Actor's loop anyway.
        if self._report_lock is None:
            self._report_lock = asyncio.Lock()
        return self._report_lock

    async def report(self, force: bool = False) -> None:
        """Send the outcome + stats when the losses changed (first loss at once, then throttled), or when forced."""
        with self.lock:
            changed = self.version != self.reported_version
            due = force or (changed and (self.reported_version < 1 or self.clock() - self.last_report >= REPORT_EVERY_SECS))
            if not due:
                return
            self.reported_version = self.version
            self.last_report = self.clock()
        await _actor.put_outcome(self.outcome())

    def report_soon(self) -> None:
        """Schedule a report from synchronous code paths (never blocks)."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        loop.create_task(self._report_quiet())

    async def _report_quiet(self) -> None:
        try:
            await self.report()
        except Exception as exc:  # noqa: BLE001
            logger.debug('scrapely.unblock: report failed (%s)', type(exc).__name__)

    async def flush_final(self) -> None:
        """The last report of the process (end() or Actor shutdown)."""
        if not self.used and not self.losses:
            return
        if self.final_sent and self.version == self.reported_version:
            return
        self.final_sent = True
        await self.report(force=True)


LEDGER = Ledger()


async def flush_at_shutdown() -> None:
    """Called by Actor shutdown when scrapely.unblock was imported: the final outcome. ``savedRows`` is sent only
    when the Actor gave it to ``end()`` (no extra read: storage reads are billed to the run's user)."""
    led = LEDGER
    if not led.used and not led.losses:
        return
    await led.flush_final()
