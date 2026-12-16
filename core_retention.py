"""Retention for the core DB (Neon, kronos-x402): keep it well under its 1 GB plan limit.

Daily (core-retention.yml). What it does, in order:
  1) forecasts.paths older than PATHS_KEEP_DAYS (default 14): copy (id, symbol, venue, timeframe, model, as_of, created_at, paths)
     to the archive DB's forecast_paths, then set paths = '[]' on core. The site never reads stored paths; every other
     forecast column stays on core, so outcomes, scoring and the track record are unaffected.
  2) calibration_snapshots older than CALIB_KEEP_DAYS (default 7): keep the newest row per (scope, symbol, timeframe, model, day),
     copy the rest to the archive DB, then delete them on core. The newest row per key (what the site reads) is always kept.
  3) vacuum (analyze) both tables so the freed space is reused, then report the size.

Nothing is cleared on core unless its copy is confirmed on the archive DB first. Without ARCHIVE_DATABASE_URL both steps are
skipped, unless ALLOW_NO_ARCHIVE=1 (then old paths and duplicate snapshots are dropped without a copy).

Env: DATABASE_URL (core), ARCHIVE_DATABASE_URL (kronos-x402-archive), PATHS_KEEP_DAYS, CALIB_KEEP_DAYS, CORE_CAP_MB (default 800),
ARCHIVE_CAP_MB (default 900), BATCH (default 500), DRY_RUN=1, ALLOW_NO_ARCHIVE=1. Connection strings are never printed."""
import os, sys

E = os.environ.get
CORE, ARCH = E("DATABASE_URL", ""), E("ARCHIVE_DATABASE_URL", "")
DRY, NO_ARCH_OK = E("DRY_RUN") == "1", E("ALLOW_NO_ARCHIVE") == "1"
PATHS_DAYS, CALIB_DAYS = int(E("PATHS_KEEP_DAYS", "14")), int(E("CALIB_KEEP_DAYS", "7"))
CORE_CAP, ARCH_CAP, BATCH = int(E("CORE_CAP_MB", "800")), int(E("ARCHIVE_CAP_MB", "900")), int(E("BATCH", "500"))

FP_COLS = ["id", "symbol", "venue", "timeframe", "model", "as_of", "created_at", "paths"]
# Rows on core that are not the newest of their (key, day), older than the cutoff.
CALIB_EXTRA = """from calibration_snapshots where computed_at < now() - make_interval(days => %s) and id not in (
  select distinct on (scope, symbol, timeframe, model, computed_at::date) id from calibration_snapshots
  where computed_at < now() - make_interval(days => %s)
  order by scope, symbol, timeframe, model, computed_at::date, computed_at desc)"""


def size_mb(c): return float(c.execute("select pg_database_size(current_database())/1048576.0").fetchone()[0])


def ensure_archive(a):
    a.execute("""create table if not exists forecast_paths (id bigint primary key, symbol text, venue text, timeframe text,
                 model text, as_of timestamptz, created_at timestamptz, paths jsonb)""")
    a.execute("create table if not exists calibration_snapshots (id bigint, computed_at timestamptz, scope text, symbol text, timeframe text, "
              "model text, n integer, hit_rate real, brier real, band_80_coverage real, band_scale_80 real, reliability jsonb)")
    a.execute("create unique index if not exists calibration_snapshots_id_uq on calibration_snapshots (id)")


def paths_step(c, a):
    from psycopg.types.json import Jsonb
    where = "as_of < now() - make_interval(days => %s) and paths <> '[]'::jsonb"
    total = c.execute(f"select count(*) from forecasts where {where}", (PATHS_DAYS,)).fetchone()[0]
    print(f"forecasts.paths older than {PATHS_DAYS} days: {total} rows")
    if DRY or not total: return 0
    done = 0
    while True:
        rows = c.execute(f"select {', '.join(FP_COLS)} from forecasts where {where} order by id limit %s", (PATHS_DAYS, BATCH)).fetchall()
        if not rows: break
        ids = [r[0] for r in rows]
        if a is not None:
            with a.transaction():
                for r in rows:
                    a.execute(f"insert into forecast_paths ({', '.join(FP_COLS)}) values ({', '.join(['%s'] * len(FP_COLS))}) on conflict (id) do nothing",
                              list(r[:-1]) + [Jsonb(r[-1])])
            have = a.execute("select count(*) from forecast_paths where id = any(%s)", (ids,)).fetchone()[0]
            if have != len(ids):
                print(f"archive check failed ({have} of {len(ids)}): stopping before clearing core", file=sys.stderr); return -1
        c.execute("update forecasts set paths = '[]'::jsonb where id = any(%s)", (ids,))
        done += len(ids)
    print(f"cleared paths on {done} rows{' (archived first)' if a is not None else ''}")
    return done


def calib_step(c, a):
    n = c.execute(f"select count(*) {CALIB_EXTRA}", (CALIB_DAYS, CALIB_DAYS)).fetchone()[0]
    print(f"calibration_snapshots duplicates older than {CALIB_DAYS} days: {n} rows")
    if DRY or not n: return 0
    cols = "id, computed_at, scope, symbol, timeframe, model, n, hit_rate, brier, band_80_coverage, band_scale_80, reliability"
    if a is not None:
        from psycopg.types.json import Jsonb
        rows = c.execute(f"select {cols} {CALIB_EXTRA}", (CALIB_DAYS, CALIB_DAYS)).fetchall()
        with a.transaction():
            for r in rows:
                a.execute(f"insert into calibration_snapshots ({cols}) values ({', '.join(['%s'] * 12)}) on conflict (id) do nothing",
                          list(r[:-1]) + [Jsonb(r[-1]) if r[-1] is not None else None])
        ids = [r[0] for r in rows]
        have = a.execute("select count(*) from calibration_snapshots where id = any(%s)", (ids,)).fetchone()[0]
        if have != len(ids):
            print(f"archive check failed ({have} of {len(ids)}): stopping before deleting on core", file=sys.stderr); return -1
        return c.execute("delete from calibration_snapshots where id = any(%s)", (ids,)).rowcount
    return c.execute(f"delete {CALIB_EXTRA}", (CALIB_DAYS, CALIB_DAYS)).rowcount


def _core_sync_paused():
    """Neon throttle mirror of worker.py core_sync_paused (2026-12-15 .. 2027-01-01)."""
    import os
    from datetime import datetime, timezone
    if os.environ.get("CORE_SYNC_FORCE") == "1": return False
    if os.environ.get("CORE_SYNC_PAUSED") == "1": return True
    raw = os.environ.get("CORE_SYNC_PAUSED_UNTIL") or "2027-01-01T00:00:00Z"
    try: until = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError: until = datetime(2027, 1, 1, tzinfo=timezone.utc)
    if until.tzinfo is None: until = until.replace(tzinfo=timezone.utc)
    return datetime(2026, 12, 15, tzinfo=timezone.utc) <= datetime.now(timezone.utc) < until

def main():
    # Neon throttle: retention (calibration archive + vacuum) still opened Neon daily while paused.
    # Core logical size was ~584 MB of 1 GB on 2026-12-15, so skipping until Jan 1 is safe.
    if _core_sync_paused(): print("core sync paused until 2027-01-01 (Neon throttle): core retention skipped"); return 0
    if not CORE: print("DATABASE_URL unset: nothing to do"); return 0
    if CORE == E("SUPABASE_DATABASE_URL", "") or (ARCH and ARCH == CORE):
        print("refusing: DATABASE_URL must be the core DB, and ARCHIVE_DATABASE_URL a different DB", file=sys.stderr); return 2
    if not ARCH and not NO_ARCH_OK:
        print("ARCHIVE_DATABASE_URL unset: skipping (set it, or ALLOW_NO_ARCHIVE=1 to clear without a copy)"); return 0
    import psycopg
    a = psycopg.connect(ARCH, autocommit=True, connect_timeout=15) if ARCH else None
    rc = 0
    try:
        with psycopg.connect(CORE, autocommit=True, prepare_threshold=None, connect_timeout=15) as c:
            print(f"core size before: {size_mb(c):.0f} MB (cap {CORE_CAP})")
            if a is not None:
                if not DRY: ensure_archive(a)
                asz = size_mb(a); print(f"archive size: {asz:.0f} MB (cap {ARCH_CAP})")
                if asz > ARCH_CAP:
                    print(f"WARNING: archive DB is {asz:.0f} MB > {ARCH_CAP} MB; create a new archive project and point ARCHIVE_DATABASE_URL at it",
                          file=sys.stderr); rc = 1
            # Paths archiving paused until the Jan 1 quota reset: it reads ~320 MB/day off core Neon
            # (4.16 of 5 GB transfer burned by Dec 13). New rows no longer sync paths to core at all
            # (worker.py SYNC_COLS); this stops the backlog drain from burning the rest of December.
            from datetime import datetime, timezone
            if datetime.now(timezone.utc) < datetime(2027, 1, 1, tzinfo=timezone.utc):
                print("paths archiving paused until 2027-01-01 (Neon transfer cap)")
            elif paths_step(c, a) < 0: rc = 1
            r = calib_step(c, a)
            if r < 0: rc = 1
            elif r: print(f"deleted {r} calibration_snapshots rows")
            if not DRY:
                for t in ("forecasts", "calibration_snapshots"): c.execute(f"vacuum (analyze) {t}")
            after = size_mb(c); print(f"core size after: {after:.0f} MB")
            if after > CORE_CAP: print(f"WARNING: core DB still {after:.0f} MB > {CORE_CAP} MB", file=sys.stderr); rc = 1
    finally:
        if a is not None: a.close()
    return rc


if __name__ == "__main__":
    sys.exit(main())
