# Player Profile History & Title Tracking (SCD Type 2)

Completes `REQUIREMENTS.md`'s project-specific requirement "SCD Type 2 player
profile history" (also listed in `RISKS_AND_TRADEOFFS.md`), never
implemented before this project's other gaps were fixed. This is the
"Chess Elo/Title Tracker" scope for `chess_grandmaster` — extending the
existing project rather than starting a second chess project.

## What already exists (no changes)

- **Rating progression**: `chess_gold_rating_progression` already tracks
  end-of-day rating and day-over-day change per player, derived from the
  rating embedded in each game (`modules/gold.py::build_gold`). This is
  in-game rating, sourced from Silver games — genuinely already "Elo
  tracking" in the sense of rating-over-time.
- **Profile fetch capability**: `sources.py::ChessComClient.get("profile",
  url)` and `resources.py`'s `resource_records()` already know how to fetch
  and Bronze-store a `kind="profile"` resource (conditional GET included).
  It is simply never called by the main ingestion path — `bronze_job.py`'s
  `main()` only calls `iter_user_games()`, never fetches profiles.

## What is genuinely missing

The Chess.com profile endpoint (`GET /pub/player/{username}`) returns
`title` (e.g. `GM`, `IM`, `FM`, `WGM`, or absent), `status`, `followers`,
`league`, and other fields that change over time. Nothing today observes a
player's title, or notices when it changes (a real, meaningful event — a
title achievement). This is a new capability, not a bug fix.

## Proposed scope

1. **Bronze** — add a profile fetch per configured username to
   `bronze_job.py::main()`, alongside the existing archive/games fetch,
   writing into the same `chess_bronze_pubapi` table (`record_type =
   'profile'`) it already supports. No `bronze.py` schema change needed.
2. **Silver** — new `modules/profile.py::transform_profiles(bronze) ->
   DataFrame`, parsing `record_type == 'profile'` rows into a proper SCD2
   table: `effective_start`/`effective_end`/`version_rank`/`is_current`,
   versioning on any change to `title` or `status` (not on every
   observation — most profile snapshots are unchanged from the last one).
3. **Gold**:
   - `chess_gold_title_history` — one row per detected title change
     (`target_username`, `previous_title`, `new_title`, `changed_at`),
     derived from consecutive SCD2 versions where `title` differs.
   - `chess_gold_current_titles` — one row per player, latest known title
     and status (a simple "who holds what title today" snapshot).

## New contract entries (DATA_CONTRACTS.md style)

| Table | Grain / key | Core semantics | MVP update strategy |
|---|---|---|---|
| `chess_silver_player_profile_history` | `target_username`, `version_rank` | SCD2: title/status over time, `effective_start`/`effective_end`/`is_current` | Deterministic full rebuild from Bronze profile records |
| `chess_gold_title_history` | `target_username`, `changed_at` | Detected title transitions (including first-observed title) | Full publish from Silver profile history |
| `chess_gold_current_titles` | `target_username` | Latest known title/status per player | Full publish from Silver profile history |

## Explicitly not in this pass (separate decisions)

- **No dashboard changes.** `chess_grandmaster` has no dashboard task in
  its bundle at all today — adding one is a separate scope decision, not
  bundled into this.
- **No `/pub/player/{username}/stats` endpoint** (official per-format
  ratings: rapid/blitz/bullet/daily — a different, more authoritative
  signal than in-game rating). Would be a genuinely new API surface, not a
  reuse of existing capability. Flagging as a natural follow-on, not
  building it here.
- **No WAP staging/audit gate** for the new Gold tables. `DATA_CONTRACTS.md`
  already documents that direct Silver-to-Gold publish is the project's
  current (temporary, milestone-gated) pattern for every existing Gold
  table; the new tables match that, not a new standard.
