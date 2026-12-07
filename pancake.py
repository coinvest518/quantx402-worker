"""PancakeSwap Prediction ingest (BNB up/down rounds) for the data bank. INTERNAL INPUT ONLY: raw rows go to the always-on DB
tables markets / market_outcomes / snapshots / prices; nothing re-serves them. Port of site repo scripts/ingest/pancake_prediction.ts.
Contract: PancakePredictionV2 (BNB) 0x18B2A687610328590Bc8F2e5fEdDe3b582A49cdA on BSC, from developer.pancake.xyz/contracts/prediction/addresses;
Round struct (BNB variant) from developer.pancake.xyz/contracts/prediction/how-to-bet-and-claim; oracle = Chainlink BNB/USD, 8 decimals (checked on-chain).
Free public RPC, no key. Never fails the workflow job: errors are printed and the exit code is 0 unless --strict.
Env: PANCAKE_INGEST_ENABLED=1 (required to write), DATABANK_DATABASE_URL or SUPABASE_DATABASE_URL (always-on DB; refuses the core DB),
     BSC_RPC_URL (optional), PANCAKE_ROUNDS (default 36, about 3 hours of overlap for an hourly run).
Usage: python pancake.py [--rounds N] [--out file.json] [--db] [--strict]"""
import json, os, sys, time
from datetime import datetime, timezone
from urllib.parse import urlsplit

E = os.environ.get
SOURCE, CHAIN_ID = "pancake_prediction", 56
CONTRACT = "0x18B2A687610328590Bc8F2e5fEdDe3b582A49cdA"
SEL_ROUNDS, SEL_CURRENT_EPOCH = "0x8c65c81f", "0x76671808"
ORACLE_DECIMALS = 8
DEFAULT_RPC = "https://bsc-dataseed.bnbchain.org"
STATS = {"rpc_calls": 0, "rpc_retries": 0}

def iso(sec): return datetime.fromtimestamp(sec, timezone.utc).isoformat().replace("+00:00", "Z")
def _s(v): return v - (1 << 256) if v >= 1 << 255 else v

def decode_round(h):
    """rounds(uint256) return for the BNB contract: 14 static 32-byte words in struct order, oracleCalled last."""
    if not (isinstance(h, str) and h.startswith("0x") and len(h) == 2 + 64 * 14): raise ValueError(f"unexpected rounds() return length {len(h or '')}")
    w = [int(h[2 + 64 * i: 2 + 64 * (i + 1)], 16) for i in range(14)]
    return dict(epoch=w[0], start=w[1], lock=w[2], close=w[3], lock_price=_s(w[4]), close_price=_s(w[5]), lock_oracle_id=w[6],
                close_oracle_id=w[7], total=w[8], bull=w[9], bear=w[10], reward_base=w[11], reward=w[12], oracle_called=w[13] == 1)

def encode_rounds(epoch): return SEL_ROUNDS + format(epoch, "064x")
def px(raw): return raw / 10 ** ORACLE_DECIMALS

def map_round(r, now):
    """-> dict(market, outcomes, snapshots, prices) or None for a round that has not started."""
    if r["start"] == 0: return None
    ext_id = f"bnb:{r['epoch']}"
    locked = now >= r["lock"]
    winning, tie = None, False
    if r["oracle_called"]:
        status = "resolved"
        if r["close_price"] > r["lock_price"]: winning = 0
        elif r["close_price"] < r["lock_price"]: winning = 1
        else: tie = True
    elif now >= r["close"]: status = "unknown"   # closed on the clock, oracle never ran (missed or refunded round)
    else: status = "locked" if locked else "open"
    market = dict(
        source=SOURCE, ext_id=ext_id, question=f"Will BNB close higher than its lock price? (5-minute round {r['epoch']})",
        category="crypto_updown", asset_symbol="BNB", strike=px(r["lock_price"]) if r["lock_price"] != 0 else None, comparator="up",
        venue_class="on-chain", open_time=iso(r["start"]), lock_time=iso(r["lock"]), resolve_time=iso(r["close"]),
        resolution_text="Up wins if the oracle close price is above the lock price, Down if below; equal means neither side wins.",
        status=status, winning_idx=winning, resolved_at=iso(r["close"]) if r["oracle_called"] else None,
        meta=dict(chain_id=CHAIN_ID, contract=CONTRACT, epoch=r["epoch"], volume_unit="BNB", oracle_decimals=ORACLE_DECIMALS, tie=tie,
                  bull_wei=str(r["bull"]), bear_wei=str(r["bear"]), total_wei=str(r["total"]), lock_price_raw=str(r["lock_price"]),
                  close_price_raw=str(r["close_price"]), lock_oracle_id=str(r["lock_oracle_id"]), close_oracle_id=str(r["close_oracle_id"])))
    snaps = []
    if locked and r["total"] > 0:   # bets stop at lock, so the pools at lock are the final split
        snaps = [dict(ext_id=ext_id, idx=0, ts=iso(r["lock"]), price=r["bull"] / r["total"], volume=r["bull"] / 1e18),
                 dict(ext_id=ext_id, idx=1, ts=iso(r["lock"]), price=r["bear"] / r["total"], volume=r["bear"] / 1e18)]
    prices = []
    if r["lock_price"] != 0: prices.append(dict(source="pancake_oracle", symbol="BNB-USD", ts=iso(r["lock"]), price=px(r["lock_price"]), ref=f"round:{r['epoch']}:lock"))
    if r["oracle_called"] and r["close_price"] != 0: prices.append(dict(source="pancake_oracle", symbol="BNB-USD", ts=iso(r["close"]), price=px(r["close_price"]), ref=f"round:{r['epoch']}:close"))
    return dict(market=market, outcomes=[(0, "Up"), (1, "Down")], snapshots=snaps, prices=prices)

def rpc_batch(url, calls):
    import requests
    body = [dict(jsonrpc="2.0", id=i, method="eth_call", params=[{"to": CONTRACT, "data": d}, "latest"]) for i, d in enumerate(calls)]
    for attempt in range(5):
        try:
            STATS["rpc_calls"] += len(calls)
            res = requests.post(url, json=body, timeout=15)
            if res.status_code == 429 or res.status_code >= 500: raise RuntimeError(f"rpc http {res.status_code}")
            j = res.json()
            if not isinstance(j, list): raise RuntimeError(f"rpc error {str(j)[:200]}")
            out = [None] * len(calls)
            for x in j:
                if "error" in x: raise RuntimeError(f"rpc error {str(x['error'])[:200]}")
                out[x["id"]] = x["result"]
            return out
        except Exception:
            if attempt == 4: raise
            STATS["rpc_retries"] += 1; time.sleep(0.5 * 2 ** attempt)

def read_rounds(url, count):
    cur = int(rpc_batch(url, [SEL_CURRENT_EPOCH])[0], 16)
    rounds = []
    for e in range(cur - count, cur + 1, 20):
        eps = list(range(e, min(e + 20, cur + 1)))
        rounds += [decode_round(h) for h in rpc_batch(url, [encode_rounds(x) for x in eps])]
        time.sleep(0.15)
    return cur, rounds

def check_hot_url(url):
    """The data bank raw tables live on the always-on DB only. Refuse anything that looks like the core DB."""
    host = (urlsplit(url).hostname or "").lower()
    if "neon.tech" in host or (E("DATABASE_URL") and url == E("DATABASE_URL")):
        raise SystemExit("refusing: database URL points at the core DB; the data bank writes only to the always-on DB")

def write_db(url, mapped):
    import psycopg
    from psycopg.types.json import Jsonb
    check_hot_url(url)
    cols = "source ext_id question category asset_symbol strike comparator venue_class open_time lock_time resolve_time resolution_text status winning_idx resolved_at meta".split()
    with psycopg.connect(url, prepare_threshold=None, connect_timeout=15) as c:   # one transaction, committed on exit
        n = dict(markets=0, outcomes=0, snapshots=0, prices=0)
        ids = {}
        for m in mapped:
            row = dict(m["market"]); row["meta"] = Jsonb(row["meta"])
            ids[row["ext_id"]] = c.execute(
                f"insert into markets ({', '.join(cols)}) values ({', '.join('%(' + k + ')s' for k in cols)}) "
                "on conflict (source, ext_id) do update set status = excluded.status, strike = excluded.strike, winning_idx = excluded.winning_idx, "
                "resolved_at = excluded.resolved_at, lock_time = excluded.lock_time, resolve_time = excluded.resolve_time, meta = excluded.meta, updated_at = now() "
                "returning id", row).fetchone()[0]
            n["markets"] += 1
            for idx, label in m["outcomes"]:
                c.execute("insert into market_outcomes (market_id, idx, label) values (%s, %s, %s) on conflict (market_id, idx) do nothing", (ids[row["ext_id"]], idx, label)); n["outcomes"] += 1
            for s in m["snapshots"]:
                c.execute("insert into snapshots (market_id, idx, ts, price, volume) values (%s, %s, %s, %s, %s) "
                          "on conflict (market_id, idx, ts) do update set price = excluded.price, volume = excluded.volume", (ids[s["ext_id"]], s["idx"], s["ts"], s["price"], s["volume"])); n["snapshots"] += 1
            for p in m["prices"]:
                c.execute("insert into prices (source, symbol, ts, price, ref) values (%s, %s, %s, %s, %s) on conflict do nothing", (p["source"], p["symbol"], p["ts"], p["price"], p["ref"])); n["prices"] += 1
        return n

def main(argv):
    a = argv[1:]
    arg = lambda k, d=None: a[a.index(k) + 1] if k in a else d
    count = max(1, min(int(arg("--rounds", E("PANCAKE_ROUNDS", "36"))), 1500))
    strict = "--strict" in a
    try:
        now = int(time.time())
        cur, rounds = read_rounds(E("BSC_RPC_URL") or DEFAULT_RPC, count)
        mapped = [m for m in (map_round(r, now) for r in rounds) if m]
        by = {}
        for m in mapped: by[m["market"]["status"]] = by.get(m["market"]["status"], 0) + 1
        summary = dict(contract=CONTRACT, current_epoch=cur, rounds_fetched=len(rounds), markets_mapped=len(mapped), by_status=by,
                       snapshots=sum(len(m["snapshots"]) for m in mapped), prices=sum(len(m["prices"]) for m in mapped), **STATS)
        if arg("--out"): json.dump(dict(summary=summary, mapped=mapped), open(arg("--out"), "w"), indent=1)
        written = None
        if "--db" in a:
            if E("PANCAKE_INGEST_ENABLED") != "1": print("pancake: PANCAKE_INGEST_ENABLED is not 1, not writing (set the repo variable to switch on)"); written = "skipped"
            else:
                url = E("DATABANK_DATABASE_URL") or E("SUPABASE_DATABASE_URL")
                if not url: raise SystemExit("--db needs DATABANK_DATABASE_URL or SUPABASE_DATABASE_URL")
                written = write_db(url, mapped)
        print(json.dumps(dict(summary, db_written=written, out=arg("--out")), indent=1))
        return 0
    except SystemExit: raise
    except Exception as e:
        print(f"pancake ingest failed: {type(e).__name__}: {str(e)[:200]}", file=sys.stderr)
        return 1 if strict else 0   # never fail the hourly job

if __name__ == "__main__":
    sys.exit(main(sys.argv))
