"""Live NBA game status and play-by-play from Kalshi (A2).

docs/decisions/2026-12-24-a2-scope-and-nba-source.md, decision 3. The play-by-play's tip-off
time is the supplier's; these polls are ours. The last poll that shows a game not yet running
and the first that shows it running bound its start by our own clock, whatever the supplier's
says. Three tasks share one `LiveGames`:

    list     the NBA game-winner events with their milestones, every `list_interval_s`: which
             games there are and when they are listed to start. It looks back
             `list_lookback_s`, so a restart picks up games in progress and just finished.
    status   one batch request for every game due, every `poll_interval_s` from `lead_s` before
             the listed start until `after_start_s` after the clock was first seen running;
             then every `slow_interval_s` until Kalshi reports 'closed'.
    plays    the play-by-play once a game is closed, and again `settle_s` after its listed
             start, for corrections. Retry missing or empty feeds with backoff until pruned.

The start is read from the game clock, not from `status`: a status may change before the tip,
at which the clock leaves 12:00 of period 1. Nothing here decides a start or links a game to a
Novig event: every response is archived, and A2's import does both.
"""
from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from .kalshi import timed_plays
from .rest import RestRecorder

BATCH_MAX = 100             # milestones per /live_data/batch request (Kalshi's limit)
FIRST_CLOCK = "12:00"       # a period's clock before it runs
PLAYS_RETRY_S = (30, 60, 120, 300, 900, 3600)
_INTS = ("poll_interval_s", "lead_s", "tail_s", "after_start_s", "slow_interval_s", "give_up_s",
         "settle_s", "list_interval_s", "list_lookback_s")


def check(section: dict) -> dict:
    """The `[nba_live]` section, or ValueError: a zero interval would spin and a missing one would
    fail only once a game is on."""
    if not isinstance(section.get("enabled"), bool):
        raise ValueError("nba_live.enabled must be true or false")
    if not section["enabled"]:
        return section
    if not section.get("series") or not isinstance(section["series"], str):
        raise ValueError("nba_live.series must name Kalshi's NBA game-winner series")
    for name in _INTS:
        if type(section.get(name)) is not int or section[name] < 1:
            raise ValueError(f"nba_live.{name} must be a positive integer")
    return section


def running(details: dict) -> bool:
    """Whether the game clock has started: past period 1, or below 12:00 in it, or over."""
    period, left = details.get("period"), details.get("period_remaining_time")
    if details.get("status") == "closed":
        return True
    return type(period) is int and (period > 1 or period == 1 and bool(left) and left != FIRST_CLOCK)


@dataclass
class LiveGame:
    milestone: str
    title: str
    start_ms: int                       # Kalshi's listed start: never an off
    tickers: tuple[str, ...]
    running_ms: int | None = None       # when a poll first showed the clock running
    closed_ms: int | None = None
    polled_ms: int | None = None        # the last poll that answered for this game
    plays_ms: int | None = None         # last response with timestamped plays
    plays_failures: int = 0
    plays_retry_ms: int | None = None

    def record_plays(self, has_plays: bool, t_ms: int) -> None:
        if has_plays:
            self.plays_ms = t_ms
            self.plays_failures = 0
            self.plays_retry_ms = None
        else:
            delay = PLAYS_RETRY_S[min(self.plays_failures, len(PLAYS_RETRY_S) - 1)]
            self.plays_retry_ms = t_ms + delay * 1000
            self.plays_failures += 1

    @property
    def subjects(self) -> list[str]:
        return [f"kalshi:milestone:{self.milestone}"] + [f"kalshi:event:{t}" for t in self.tickers]


class LiveGames:
    """Which NBA games there are, and what is due for each."""

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.games: dict[str, LiveGame] = {}

    def update(self, milestones: Iterable[dict]) -> list[LiveGame]:
        """Merge a listing; returns the games that are new or whose start moved. A moved start is
        a new schedule: what was seen of the old one no longer says when to poll."""
        changed, prefix = [], self.cfg["series"] + "-"
        for m in milestones:
            tickers = tuple(t for t in m.get("primary_event_tickers") or [] if t.startswith(prefix))
            if not tickers or (m.get("details") or {}).get("league") != "NBA":
                continue
            start = int(datetime.fromisoformat(m["start_date"].replace("Z", "+00:00")).timestamp() * 1000)
            known = self.games.get(m["id"])
            if known is None or known.start_ms != start:
                self.games[m["id"]] = LiveGame(m["id"], m.get("title") or "", start, tickers)
                changed.append(self.games[m["id"]])
        return changed

    def prune(self, t_ms: int) -> None:
        """Forget games past every deadline, so a recorder that runs for months does not grow."""
        keep_ms = (max(self.cfg["give_up_s"], self.cfg["settle_s"]) + self.cfg["list_lookback_s"]) * 1000
        self.games = {k: g for k, g in self.games.items() if t_ms < g.start_ms + keep_ms}

    def due(self, t_ms: int) -> list[LiveGame]:
        """The games to ask about now."""
        c, out = self.cfg, []
        for g in self.games.values():
            if g.closed_ms is not None or not g.start_ms - c["lead_s"] * 1000 <= t_ms < g.start_ms + c["give_up_s"] * 1000:
                continue
            if g.running_ms is not None:
                dense = t_ms < g.running_ms + c["after_start_s"] * 1000
            else:
                dense = t_ms < g.start_ms + c["tail_s"] * 1000
            if dense or g.polled_ms is None or t_ms - g.polled_ms >= c["slow_interval_s"] * 1000:
                out.append(g)
        return sorted(out, key=lambda g: (g.start_ms, g.milestone))

    def observe(self, batch: list[LiveGame], body: bytes, t_ms: int) -> list[tuple[str, LiveGame, dict]]:
        """Only update schedules still current when their batch response arrives."""
        requested = {g.milestone: g for g in batch}
        news = []
        for entry in json.loads(body).get("live_datas") or []:
            g, details = requested.get(entry.get("milestone_id")), entry.get("details") or {}
            if g is None or self.games.get(g.milestone) is not g:
                continue
            g.polled_ms = t_ms
            if g.running_ms is None and running(details):
                g.running_ms = t_ms
                news.append(("running", g, details))
            if g.closed_ms is None and details.get("status") == "closed":
                g.closed_ms = t_ms
                news.append(("closed", g, details))
        return news

    def plays_due(self, t_ms: int) -> list[LiveGame]:
        """Closed games with no play-by-play yet, or only one from before they settled."""
        out = []
        for g in self.games.values():
            if g.plays_retry_ms is not None and t_ms < g.plays_retry_ms:
                continue
            settled = g.start_ms + self.cfg["settle_s"] * 1000
            if g.closed_ms is not None and (g.plays_ms is None or g.plays_ms < settled <= t_ms):
                out.append(g)
        return out


async def list_games(rest: RestRecorder, base: str, cfg: dict, t_ms: int) -> tuple[list[dict], bool]:
    """The series' events' milestones, paginated and archived, and whether every page was read."""
    out, cursor = [], None
    while True:
        params = {"series_ticker": cfg["series"], "with_milestones": "true", "limit": "200",
                  "min_close_ts": str(t_ms // 1000 - cfg["list_lookback_s"])}
        if cursor:
            params["cursor"] = cursor
        res = await rest.request("GET", base, "/events", params=params, purpose="nba_games",
                                 subjects=[f"kalshi:series:{cfg['series']}"])
        if not res.ok or res.body is None:
            return out, False
        page = json.loads(res.body)
        out += page.get("milestones") or []
        cursor = page.get("cursor")
        if not cursor:
            return out, True


async def poll_status(rest: RestRecorder, base: str, games: list[LiveGame]) -> list[tuple[list[LiveGame], bytes]]:
    """Keep each response with the schedules requested, even if a listing changes mid-poll."""
    batches = []
    for i in range(0, len(games), BATCH_MAX):
        part = games[i:i + BATCH_MAX]
        res = await rest.request("GET", base, "/live_data/batch", purpose="nba_live_status",
                                 params=[("milestone_ids", g.milestone) for g in part],
                                 subjects=[s for g in part for s in g.subjects])
        if res.ok and res.body is not None:
            batches.append((part, res.body))
    return batches


async def fetch_plays(rest: RestRecorder, base: str, g: LiveGame) -> bool:
    res = await rest.request("GET", base, f"/live_data/milestone/{g.milestone}/game_stats",
                             purpose="nba_play_by_play", subjects=g.subjects)
    return res.ok and res.body is not None and any(timed_plays(res.body))
