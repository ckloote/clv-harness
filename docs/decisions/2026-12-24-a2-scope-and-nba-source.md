# A2: scope, and the source of NBA start times

Date: 2026-12-24

Status: accepted 2026-12-24.

## Context

Gate A1 passed on 2026-12-22. A2 (DESIGN.md §13) adds start observations for the live league, a resolver version that handles them, and the link from Novig markets to NBA games.

`docs/measurement-contract-nba.md` says the A1 collector archives an official NBA source from day one. **It does not.** The archive holds only Novig's side of each NBA game: its scheduled start and its `GOLIVE`. Under DESIGN.md §5.2 neither gives a trusted start on its own, so no NBA game recorded so far has one.

## Sources considered

| Source | Finding | Verdict |
|---|---|---|
| **NBA.com** (`cdn.nba.com`, `stats.nba.com`) | Terms last updated 2026-07-13, read 2026-12-24. The "NBA Statistics" section bars use with any gambling activity, "including legal gambling activity", and products that archive play-by-play. | **Not used.** This project measures betting entries. No data was requested from it. |
| **Kalshi milestones and live data** | Public play-by-play with a clock time on each play. Kalshi is already a vendor here, and its terms were checked for personal research on 2026-10-13 (feasibility §6 item 2). | **The source** |
| **Sportradar, balldontlie** | Both advertise play-by-play. Terms, price and timestamps were not checked in full. | Held in reserve |

## What the Kalshi sample shows

31 past games, spread from 2026-10-28 to 2026-12-23 (US Eastern), read from the public API on 2026-12-24:

- `GET /milestones` lists NBA games and names each one's `KXNBAGAME` event. `GET /live_data/milestone/{id}/game_stats` gives the play-by-play, newest play first.
- **30 of 31 games start with an `opentip` play at 12:00**, with `wall_clock` in whole seconds. The other game's feed is cut short: it holds one period, and its earliest play is over two hours after the scheduled start.
- The tip came 617–811 s after Kalshi's listed start.
- The plays are supplied by TxODDS, judging by their IDs. Kalshi does not document what `wall_clock` measures: the play, or its entry by an operator.

**Novig's `GOLIVE` follows the tip in the NBA.** In the 26 games with a recorded tip and a matched `GOLIVE`, it came 9–105 s after the tip, with a median of 19 s. In MLB it preceded the first pitch on every game observed.

- `off-v0.1` counts on `GOLIVE` only ever moving the earliest bound earlier. For the NBA it cannot do that, so the tip carries the earliest bound alone.
- If `wall_clock` is late, the close could include in-play prices. `close.buffer_s` is 60 s. The backfill below found a partial check.

These figures come from exploring the source. **They are not the Gate A2 report**, and these 31 games are listed as already seen when it is run.

## What the full backfill shows

Run 2026-12-24 into `archive-hist/kalshi_nba_hist/`: 392 past games from 2026-10-29 UTC, no failed request. All 385 NBA games A1 recorded by then match exactly one of them.

**Kalshi has two suppliers of plays, and only one gives usable times.**

| Supplier | Games | Opening tip as the earliest play |
|---|---:|---:|
| TxODDS | 379 | 376 |
| Stats Perform | 13 | 1 |

- **Stats Perform stamps plays in batches.** In one game its first batch covers 2 min 11 s of game time under a single `wall_clock`. All 13 games fall on 2026-11-23 to 11-25 (US Eastern). None of them has a trusted tip, including the one whose first play is an `opentip`.
- **The 3 TxODDS games without a tip:** two feeds are cut short, and one lists its `opentip` at 11:56.

**The game clock bounds the tip.** It cannot run faster than real time, so a first-quarter play at game clock `c` puts the tip at or before its `wall_clock` minus the game time elapsed. For the 376 TxODDS tips, the tightest bound falls at most 28 s before the recorded tip. It is within 5 s for 365 of them. This catches a tip recorded late relative to the plays after it. It cannot catch a delay common to the whole feed.

## Decision

1. **Kalshi's play-by-play is the NBA start source**, as a new observation kind `tip_off`. It counts only when TxODDS supplies it and it is the game's earliest play, at 12:00 of period 1. Otherwise the game has no tip observation. The resolver's earliest bound uses the game-clock bound above when that is earlier than the tip.
2. **Past games are backfilled now.** Nothing says how long Kalshi keeps this data. Raw responses go to `archive-hist/`, like B1's, and are never committed.
3. **The recorder collects it live from here on.** It polls each game's live status through the start, which gives a `[last pregame, first in-progress]` interval independent of `wall_clock`, and reads the play-by-play after the game.
4. **A new resolver version** handles the NBA. MLB results under `off-v0.1` do not change.

### Live collection, as built (2026-12-24)

`raw_recorder.nba_live`, in the recorder on the Pi:

- **The interval is 10 s**, not the 60 s `scores.poll_interval_s` had. The start is only known to within one poll, and 60 s would use up all of `close.buffer_s`. One batch request covers every game due.
- **The start is read from the game clock** leaving 12:00 of period 1, not from `status`, which may change before the tip. The raw responses hold both.
- **Polling starts 20 min before the listed start** and keeps its rate until 5 min after the clock is first seen running. Those minutes show how far Kalshi's feed trails its own times. It then slows to every 5 min until the game is `closed`.
- **A moved start resets the polling schedule.** The recorder archives any status response still in flight for the old schedule and ignores it when scheduling polls for the new start.
- **The play-by-play is fetched when the game closes**, and again 12 h after the listed start, for corrections. If a request fails or returns no plays with a `wall_clock`, the recorder retries after 30 s, then 1, 2, 5 and 15 min, then hourly until it receives timestamped plays or drops the game from its list.
- **A poll that fails is not a pregame observation.** The import must take the last poll that answered, so a failure widens the interval.
- **What it cannot show:** a delay in Kalshi's live status itself. The first poll with the clock running is an upper bound on the tip. The last one before it is a lower bound only if the feed was current.

## Scope of A2, in order

1. **Backfill** Kalshi milestones and play-by-play for every NBA game since 2026-10-29.
2. **Live collection** on the Pi (decision 3).
3. **Contract sign-off:** `docs/measurement-contract-nba.md`. Novig's NBA terms were read on 2026-12-24 and are now in it. Its `gameId` identity needs a replacement, since NBA.com is not used.
4. **Schema stage A2:** the NBA as a league, the new sources and kinds, `event_schedule_observation`, with their §8.4 tests.
5. **Linking** Novig events to games by teams and start time, with ambiguous matches quarantined (§4.2).
6. **The resolver**, tested with delayed and off-by-one-poll transitions.
7. **MLB:** how "In Progress" relates to first pitch on the 395 `off_disagreement` games.
8. **Gate A2:** the agreement report's definition is written and committed before it is run on a full slate.

## Out of scope

- Any close price (A3), and any check-1 statistic. The 24 h offset decision still waits for MLB's listing lead.
- Kalshi's NBA order book as a price cross-check. That is A1's last item and separate from this use of its game data.

## Open questions

- What does `wall_clock` measure, and how late can it be? The live polls in decision 3 are the first test.
- Does `opentip` keep its time if a play is corrected later?
- Which result source gives us the winner? Novig settles on the NBA's official box score, then ESPN, the Associated Press and Fox Sports, in that order. Kalshi's live data names a winner, but is not on that list.
