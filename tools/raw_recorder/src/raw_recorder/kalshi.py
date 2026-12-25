"""Kalshi public market data (no authentication).

Endpoint knowledge from edge-scanner/scanner/connectors/kalshi.py and
docs.kalshi.com. The single-market order-book body omits its ticker, so each
request names its subject in the REST envelope (DESIGN.md §7.1).
"""
from __future__ import annotations

import json
from collections.abc import Iterator

from .rest import RestRecorder


def subject(ticker: str) -> str:
    return f"kalshi:market:{ticker}"


def timed_plays(body: str | bytes) -> Iterator[tuple[int | None, dict]]:
    """Period and event for each play with a wall clock in a game_stats response."""
    try:
        data = json.loads(body)
    except ValueError:
        return
    pbp = data.get("pbp") if isinstance(data, dict) else None
    periods = pbp.get("periods") if isinstance(pbp, dict) else None
    if not isinstance(periods, list):
        return
    for period in periods:
        events = period.get("events") if isinstance(period, dict) else None
        if isinstance(events, list):
            for event in events:
                if isinstance(event, dict) and event.get("wall_clock"):
                    yield period.get("period_number"), event


async def poll_orderbooks(rest: RestRecorder, base: str, tickers: tuple[str, ...]) -> None:
    for ticker in tickers:
        await rest.request("GET", base, f"/markets/{ticker}/orderbook",
                           subjects=[subject(ticker)], purpose="orderbook")


async def fetch_markets(rest: RestRecorder, base: str, tickers: tuple[str, ...]) -> bool:
    """Catalog evidence for the tickers being polled (rules, status, times); whether it arrived."""
    if not tickers:
        return True
    res = await rest.request("GET", base, "/markets", params={"tickers": ",".join(tickers)},
                             subjects=[subject(t) for t in tickers], purpose="catalog")
    return res.ok


async def fetch_series(rest: RestRecorder, base: str, series_ticker: str) -> tuple[list[dict], bool]:
    """All open markets of a series, paginated and archived, and whether every page was read."""
    markets, cursor = [], None
    while True:
        params = {"series_ticker": series_ticker, "status": "open", "limit": "200"}
        if cursor:
            params["cursor"] = cursor
        res = await rest.request("GET", base, "/markets", params=params,
                                 subjects=[f"kalshi:series:{series_ticker}"], purpose="catalog")
        if not res.ok or res.body is None:
            return markets, False
        page = json.loads(res.body)
        markets.extend(page.get("markets", []))
        cursor = page.get("cursor")
        if not cursor:
            return markets, True
