# Measurement Contract — NBA Moneyline

**Status:** draft. It must be signed off before A2 links Novig markets to NBA events (`docs/decisions/2026-10-16-a1-league.md`). Not frozen.  
**Date:** 2026-10-16

This is the NBA version of §2–§3 of `docs/measurement-contract.md`, as that document's §1 requires. The vocabulary, instruments and polarity (§4), primary analysis population (§5) and change rules come from that document unchanged, read with "game" for an NBA game and "tip-off" for first pitch. Thresholds stay in DESIGN.md §10.

Every rule below is marked as either **verified** or **unverified**, and the owning phase verifies the unverified ones. Nothing here is primary-eligible yet.

## 1. Scope

| In | Not in |
|---|---|
| Full-game moneyline: two outcomes, "team X wins this game", overtime included | Spreads, totals, quarter and half markets, props |
| Regular-season, Play-In and playoff games | Preseason, the All-Star Game and its events |
| Pregame entries | In-play entries |

## 2. The canonical contract

**Canonical event:** one NBA game, identified by the league's `gameId`.
- **Needs a replacement:** `gameId` comes from NBA.com, whose terms bar this use (`docs/decisions/2026-12-24-a2-scope-and-nba-source.md`).
- Its first digits are believed to encode the season type: preseason, regular season, All-Star, playoffs, Play-In. **Unverified — A2.**
- The date and teams alone never identify a game.
- Whether a postponed game keeps its `gameId` is **unverified — A2**.

**Canonical outcome:** `P(team X wins game gameId)`, with the winner taken from the league's official final result. The official source and its fields are chosen in A2. The two outcomes are exact complements: an NBA game plays overtime periods until there is a winner.

**Settlement states.** One per event, assigned after the game from the league's status history:

| State | What happened | Novig `MONEY` |
|---|---|---|
| **N1** | Tipped off and completed, including overtime | Winner, overtime included. **Verified** |
| **N2** | Postponed before tip-off, played later | The played game's winner, if it tips off within 48 h of the original start (45 days in the playoffs) or Novig formally moves the date. Otherwise fair value. **Verified** |
| **N3** | Postponed and cancelled | Fair value: the 30 minutes of trading before the news. **Verified** |
| **N4** | Started and not completed | The winner if the NBA records one, or if play resumes within the same window. Otherwise fair value. **Verified** |

Sources: the `voids: FMV` catalog field is observed on every NBA market (`docs/decisions/2026-10-16-a1-league.md`). Novig's rules are its exchange filing "NBA Winner" (ticker `NBAWIN`, [filing](https://ludlow-filings.s3.us-east-1.amazonaws.com/NBA-winner-anchor-2.0-a.pdf)), read 2026-12-24. **Verified** here means read in that filing, not observed in a settlement. A forfeit before tip-off also settles at fair value.

## 3. Settlement equivalence

The verdicts and their meaning are those of `docs/measurement-contract.md` §3, with N1 in place of S1–S2 and N2–N4 in place of S3–S6. As there:
- a postponement (N2, N3) is known before the close, so it never has a trusted off for its scheduled date;
- an incomplete game (N4) is decided after the off, independently of the entry's side.

**Current verdicts:** every pair is `pending` until each entry venue's NBA house rules are read. Novig's side is read.

## 4. Open items

1. **Novig's NBA rules text:** read 2026-12-24 (section 2). Still to check: which filing version governed games before today.
2. **The official NBA source:** the `gameId` meaning, schedule revisions, final results and the tip-off time. Also its terms for personal research use (A2). *Corrected 2026-12-24:* this said the A1 collector archives the source from day one. It never did.
3. **Entry venues' NBA house rules** (A4).
