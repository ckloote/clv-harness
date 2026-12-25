"""Live NBA status (A2): when each game is polled, what counts as its start, and the recorder
running it against a local Kalshi."""
import dataclasses
import json
import time
from collections import Counter
from datetime import datetime, timezone

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from raw_recorder import nba_live
from raw_recorder.archive import iter_archive
from raw_recorder.config import DEFAULT_CONFIG, load_config
from raw_recorder.replay import rest_exchanges
from raw_recorder.runtime import Recorder
from test_recorder_runtime import config, fake_vendors, run_for

CFG = {"enabled": True, "series": "KXNBAGAME", "poll_interval_s": 10, "lead_s": 1200, "tail_s": 14400,
       "after_start_s": 300, "slow_interval_s": 300, "give_up_s": 86400, "settle_s": 43200,
       "list_interval_s": 3600, "list_lookback_s": 129600}
S = 1000
START = 1_798_218_000 * S                   # 2026-12-25T17:00Z


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def milestone(mid, start_ms, league="NBA", series="KXNBAGAME"):
    return {"id": mid, "title": f"game {mid}", "start_date": iso(start_ms), "details": {"league": league},
            "primary_event_tickers": [f"{series}-{mid}", f"KXNBASPREAD-{mid}"]}


def details(status="scheduled", period=0, left="12:00"):
    return {"status": status, "period": period, "period_remaining_time": left}


def body(**by_id):
    return json.dumps({"live_datas": [{"milestone_id": k, "details": d} for k, d in by_id.items()]}).encode()


def live(*milestones):
    g = nba_live.LiveGames(CFG)
    g.update(milestones)
    return g


def due(g, t_ms):
    return [x.milestone for x in g.due(t_ms)]


def test_only_nba_games_of_the_series_are_listed():
    g = live(milestone("a", START), milestone("college", START, league="NCAAMB"),
             milestone("other", START, series="KXNBASERIES"))
    assert list(g.games) == ["a"] and g.games["a"].tickers == ("KXNBAGAME-a",)


@pytest.mark.parametrize("d, want", [
    (details(), False),
    (details("inprogress", 1, "12:00"), False),         # the status moved before the tip
    (details("inprogress", 1, ""), False), (details("inprogress", None, None), False),
    (details("inprogress", 1, "11:59"), True), (details("inprogress", 2, "12:00"), True),
    (details("closed", 4, "0:00"), True)])
def test_a_game_runs_once_its_clock_does(d, want):
    assert nba_live.running(d) is want


def test_a_game_is_polled_densely_through_its_start_then_slowly_until_closed():
    g = live(milestone("a", START))
    assert due(g, START - 1200 * S - 1) == [] and due(g, START - 1200 * S) == ["a"]
    t = START + 640 * S                                 # the tip comes after the listed start
    assert g.observe(body(a=details("inprogress", 1, "12:00")), t) == [] and due(g, t + 10 * S) == ["a"]
    (what, game, _), = g.observe(body(a=details("inprogress", 1, "11:52")), t + 10 * S)
    assert what == "running" and game.running_ms == t + 10 * S
    assert g.observe(body(a=details("inprogress", 1, "11:40")), t + 20 * S) == []      # announced once
    assert due(g, t + 30 * S) == ["a"]                  # still dense for after_start_s
    end = t + 310 * S
    g.observe(body(a=details("inprogress", 1, "7:00")), end - S)
    assert due(g, end) == [] and due(g, end + 299 * S) == ["a"]
    assert [n[0] for n in g.observe(body(a=details("closed", 4, "0:00")), end + 299 * S)] == ["closed"]
    assert due(g, end + 9000 * S) == []


def test_a_game_that_never_starts_slows_down_and_is_given_up():
    g = live(milestone("a", START))
    t = START + 14400 * S
    g.observe(body(a=details()), t - S)
    assert due(g, t) == [] and due(g, t + 299 * S) == ["a"] and due(g, START + 86400 * S) == []


def test_a_moved_start_is_a_new_schedule_and_an_unchanged_one_keeps_what_was_seen():
    g = live(milestone("a", START))
    g.observe(body(a=details("inprogress", 1, "3:00")), START)
    assert g.update([milestone("a", START)]) == [] and g.games["a"].running_ms == START
    later = START + 48 * 3600 * S
    assert [x.start_ms for x in g.update([milestone("a", later)])] == [later]
    assert g.games["a"].running_ms is None and due(g, START + 60 * S) == [] and due(g, later) == ["a"]


def test_the_play_by_play_is_due_at_the_close_and_once_more_when_settled():
    g = live(milestone("a", START))
    end, settled = START + 9000 * S, START + 43200 * S
    assert g.plays_due(end) == []
    g.observe(body(a=details("closed", 4, "0:00")), end)
    assert [x.milestone for x in g.plays_due(end)] == ["a"]
    g.games["a"].plays_ms = end + S
    assert g.plays_due(settled - 1) == [] and [x.milestone for x in g.plays_due(settled)] == ["a"]
    g.games["a"].plays_ms = settled
    assert g.plays_due(settled + 9000 * S) == []


def test_old_games_are_forgotten():
    g = live(milestone("a", START))
    g.prune(START + (86400 + 129600) * S - 1)
    assert g.games
    g.prune(START + (86400 + 129600) * S)
    assert not g.games


@pytest.mark.parametrize("key, value", [("poll_interval_s", 0), ("lead_s", -1), ("slow_interval_s", True),
                                        ("tail_s", 1.5), ("settle_s", None), ("series", ""), ("enabled", 1)])
def test_a_bad_section_is_refused_at_load(key, value):
    with pytest.raises(ValueError, match=f"nba_live.{key}"):
        nba_live.check({**CFG, key: value})


def test_the_committed_config_collects_and_paper_does_not():
    assert load_config(DEFAULT_CONFIG).nba_live["enabled"] is True
    for name in ("config.paper.toml", "config.paper-rehearsal.toml"):
        assert load_config(DEFAULT_CONFIG.with_name(name)).nba_live == {"enabled": False}


class Kalshi:
    """One game about to tip and one just finished; the first listing and the first play-by-play fail."""

    def __init__(self):
        self.hits, self.polls, self.asked = Counter(), 0, []
        now = time.time_ns() // 1_000_000
        self.listing = [milestone("tip", now - 600 * S), milestone("done", now - 9000 * S),
                        milestone("tomorrow", now + 86400 * S)]
        self.app = fake_vendors()
        self.app.router.add_get("/events", self.events)
        self.app.router.add_get("/live_data/batch", self.batch)
        self.app.router.add_get("/live_data/milestone/{m}/game_stats", self.plays)

    async def events(self, request):
        self.hits["events"] += 1
        if self.hits["events"] == 1:
            return web.Response(status=503)
        page = request.query.get("cursor")
        return web.json_response({"events": [], "milestones": self.listing[1:] if page else self.listing[:1],
                                  "cursor": "" if page else "p2"})

    async def batch(self, request):
        self.polls += 1
        ids = request.query.getall("milestone_ids")
        self.asked.append(sorted(ids))
        state = {"tip": details("inprogress", 1, "12:00" if self.polls < 3 else "11:55"),
                 "done": details("closed", 4, "0:00")}
        return web.Response(body=body(**{i: state[i] for i in ids}), content_type="application/json")

    async def plays(self, request):
        self.hits[request.match_info["m"]] += 1
        return web.Response(status=503) if self.hits["done"] == 1 else web.json_response({"pbp": {"periods": []}})


async def test_the_recorder_archives_the_start_and_the_play_by_play(tmp_path, monkeypatch):
    monkeypatch.setattr(Recorder, "NBA_CHECK_S", 0.2)
    k = Kalshi()
    srv = TestServer(k.app)
    await srv.start_server()
    try:
        cfg = dataclasses.replace(config(tmp_path, str(srv.make_url("")).rstrip("/")),
                                  nba_live={**CFG, "poll_interval_s": 0.1})
        await run_for(cfg, [], 1.5)
    finally:
        await srv.close()
    assert k.hits["events"] == 3                                # retried once, two pages, then left for an hour
    assert k.asked[0] == ["done", "tip"] and k.asked[1] == ["tip"]  # one request for both; the closed one is dropped
    assert k.polls >= 5 and k.hits["done"] == 2 and k.hits["tip"] == k.hits["tomorrow"] == 0
    frames = list(iter_archive(cfg.archive_root))
    xs = [x for x in rest_exchanges(frames).values() if (x.start or {}).get("purpose", "").startswith("nba_")]
    assert Counter(x.start["purpose"] for x in xs) == {"nba_games": 3, "nba_live_status": k.polls, "nba_play_by_play": 2}
    assert "kalshi:milestone:tip" in next(x for x in xs if x.start["purpose"] == "nba_live_status").start["subjects"]
    notes = [json.loads(f["frame"]) for f in frames if f["dir"] == "event"]
    assert [n["milestone"] for n in notes if n["type"] == "nba_game_running"] == ["done", "tip"]
    assert [n["milestone"] for n in notes if n["type"] == "nba_game_closed"] == ["done"]
    assert not [n for n in notes if n["type"] in ("task_error", "task_died")]


async def test_it_stays_off_unless_enabled_and_says_so_when_kalshi_is_off(tmp_path):
    k = Kalshi()
    srv = TestServer(k.app)
    await srv.start_server()
    try:
        cfg = config(tmp_path, str(srv.make_url("")).rstrip("/"))
        await run_for(cfg, [], 0.3)
        off = dataclasses.replace(cfg, nba_live=CFG, kalshi={**cfg.kalshi, "enabled": False})
        rec = await run_for(off, [], 0.3)
    finally:
        await srv.close()
    assert not k.hits and not k.polls
    assert any("NBA live status off" in w for w in rec.config_warnings)
