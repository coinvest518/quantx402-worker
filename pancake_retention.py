"""Retention for the data bank's PancakeSwap rounds on the always-on DB: roll raw rounds older than 7 full UTC days into one row per day
(pancake_daily_rollup), then delete ONLY those raw pancake rows. Scope is hard-coded: markets/market_outcomes/snapshots rows of
source 'pancake_prediction' and prices rows of source 'pancake_oracle'. Never touches any other table or source.
Env: PANCAKE_INGEST_ENABLED=1 (required), DATABANK_DATABASE_URL or SUPABASE_DATABASE_URL, DRY_RUN=1 (count only), PANCAKE_KEEP_DAYS (default 7, min 7)."""
import os, sys
from urllib.parse import urlsplit
E = os.environ.get
SOURCE, PRICE_SOURCE = "pancake_prediction", "pancake_oracle"
KEEP_DAYS = max(7, int(E("PANCAKE_KEEP_DAYS", "7")))
CUTOFF = "date_trunc('day', now() - make_interval(days => %(keep)s), 'UTC')"   # UTC midnight; only whole days older than the window

ROLLUP = f"""
insert into pancake_daily_rollup (source, asset_symbol, day, rounds, resolved, up_wins, down_wins, ties, unknown, avg_up_share, volume_bnb, price_open, price_high, price_low, price_close)
select m.source, m.asset_symbol, m.day, count(*), count(*) filter (where m.status = 'resolved'),
       count(*) filter (where m.winning_idx = 0), count(*) filter (where m.winning_idx = 1),
       count(*) filter (where m.status = 'resolved' and m.winning_idx is null), count(*) filter (where m.status in ('unknown','open','locked')),
       avg(s.up_share), sum(s.vol), p.price_open, p.price_high, p.price_low, p.price_close
from (select id, source, asset_symbol, status, winning_idx, (resolve_time at time zone 'UTC')::date as day
        from markets where source = '{SOURCE}' and resolve_time < {CUTOFF}) m
left join (select market_id, max(price) filter (where idx = 0) as up_share, sum(volume) as vol from snapshots group by market_id) s on s.market_id = m.id
left join (select (ts at time zone 'UTC')::date as day, (array_agg(price order by ts))[1] as price_open, max(price) as price_high, min(price) as price_low,
                  (array_agg(price order by ts desc))[1] as price_close
             from prices where source = '{PRICE_SOURCE}' and symbol = 'BNB-USD' and ts < {CUTOFF} group by 1) p on p.day = m.day
group by m.source, m.asset_symbol, m.day, p.price_open, p.price_high, p.price_low, p.price_close
on conflict (source, asset_symbol, day) do nothing"""

# raw rows go only for days that already have a rollup row
ROLLED = f"""exists (select 1 from pancake_daily_rollup r where r.source = '{SOURCE}' and r.asset_symbol = m.asset_symbol and r.day = (m.resolve_time at time zone 'UTC')::date)"""
OLD_MARKETS = f"select m.id from markets m where m.source = '{SOURCE}' and m.resolve_time < {CUTOFF} and {ROLLED}"
DELETES = [
    ("snapshots", f"delete from snapshots where market_id in ({OLD_MARKETS})"),
    ("market_outcomes", f"delete from market_outcomes where market_id in ({OLD_MARKETS})"),
    ("markets", f"delete from markets m where m.source = '{SOURCE}' and m.resolve_time < {CUTOFF} and {ROLLED}"),
    ("prices", f"""delete from prices p where p.source = '{PRICE_SOURCE}' and p.symbol = 'BNB-USD' and p.ts < {CUTOFF}
                   and exists (select 1 from pancake_daily_rollup r where r.source = '{SOURCE}' and r.asset_symbol = 'BNB' and r.day = (p.ts at time zone 'UTC')::date)"""),
]
COUNTS = [
    ("markets to roll up", f"select count(*) from markets where source = '{SOURCE}' and resolve_time < {CUTOFF}"),
    ("days to roll up", f"select count(distinct (resolve_time at time zone 'UTC')::date) from markets where source = '{SOURCE}' and resolve_time < {CUTOFF}"),
    ("prices to delete", f"select count(*) from prices where source = '{PRICE_SOURCE}' and ts < {CUTOFF}"),
]

def main():
    if E("PANCAKE_INGEST_ENABLED") != "1": print("pancake retention: PANCAKE_INGEST_ENABLED is not 1, nothing to do"); return 0
    url = E("DATABANK_DATABASE_URL") or E("SUPABASE_DATABASE_URL")
    if not url: print("pancake retention: no always-on DB URL set, nothing to do"); return 0
    host = (urlsplit(url).hostname or "").lower()
    if "neon.tech" in host or (E("DATABASE_URL") and url == E("DATABASE_URL")):
        print("refusing: database URL points at the core DB; this job runs only on the always-on DB", file=sys.stderr); return 2
    import psycopg
    p = {"keep": KEEP_DAYS}
    with psycopg.connect(url, prepare_threshold=None, connect_timeout=15) as c:   # one transaction: rollup and deletes commit together or not at all
        for label, q in COUNTS: print(f"{label}: {c.execute(q, p).fetchone()[0]}")
        if E("DRY_RUN") == "1": print("DRY_RUN: nothing written or deleted"); c.rollback(); return 0
        print(f"rolled up rows inserted: {c.execute(ROLLUP, p).rowcount}")
        for t, q in DELETES: print(f"{t}: deleted {c.execute(q, p).rowcount}")
    return 0

if __name__ == "__main__":
    sys.exit(main())
