import os, sys, types, unittest, importlib
from unittest import mock
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for m in ("torch", "kronos_paths", "model"):   # no model weights / torch needed for DB-routing tests
    st = types.ModuleType(m); sys.modules.setdefault(m, st)
sys.modules["torch"].set_num_threads = lambda n: None
sys.modules["kronos_paths"].predict_paths = None
for k in ("Kronos", "KronosTokenizer", "KronosPredictor"): setattr(sys.modules["model"], k, mock.MagicMock())

class Cur:
    def __init__(self, v): self.v = v
    def fetchone(self): return self.v[0] if self.v else None
    def fetchall(self): return self.v
class Conn:
    def __init__(self, name, log): self.name, self.log, self.closed = name, log, False
    def execute(self, q, p=None):
        self.log.append((self.name, " ".join(q.split())[:60]))
        if "returning id" in q: return Cur([(7,)])
        return Cur([])
    def close(self): self.closed = True

def load(env):
    with mock.patch.dict(os.environ, env, clear=False):
        import worker; return importlib.reload(worker)

ROW = {"as_of": "t", "factlist": {"direction": "UP"}, "prob_up": 0.6, "runtime_sec": 1}

class Split(unittest.TestCase):
    def run_main(self, env, hot_fails=False):
        W = load({"DATABASE_URL": "core", "SYMBOLS": "BTC-USD", "TIMEFRAMES": "15m", **env})
        log, opened = [], []
        def mk(name):
            def f(*a, **k): c = Conn(name, log); opened.append((name, len(log))); return c
            return f
        events = []
        with mock.patch.object(W, "db", side_effect=mk("core")), \
             mock.patch("psycopg.connect", side_effect=(OSError("down") if hot_fails else mk("hot"))), \
             mock.patch.object(W, "selected_timeframes", return_value=["15m"]), \
             mock.patch.object(W, "forecast", side_effect=lambda *a, **k: (events.append(("forecast", len(opened), k.get("bars_conn").name)), ROW)[1]), \
             mock.patch.object(W, "save", side_effect=lambda c, r: (events.append(("save", c.name)), 1)[1]), \
             mock.patch.object(W, "backfill", side_effect=lambda c, h: (events.append(("backfill", c.name, h.name)), 0)[1]):
            rc = W.main()
        return rc, log, opened, events

    def test_split_core_opened_only_after_inference(self):
        rc, log, opened, events = self.run_main({"SUPABASE_DATABASE_URL": "hot"})
        self.assertEqual(rc, 0)
        self.assertEqual(opened[0][0], "hot")
        f = [e for e in events if e[0] == "forecast"][0]
        self.assertEqual(f[1], 1, "only the always-on DB is open during inference")
        self.assertEqual(f[2], "hot")
        self.assertIn(("save", "core"), events)
        self.assertIn(("backfill", "core", "hot"), events)
        wr = [n for n, q in log if "worker_runs" in q]
        self.assertEqual(set(wr), {"hot"})
        self.assertFalse(any(n == "core" and "worker_runs" in q for n, q in log))

    def test_hot_outage_falls_back_to_core(self):
        rc, log, opened, events = self.run_main({"SUPABASE_DATABASE_URL": "hot"}, hot_fails=True)
        self.assertEqual(rc, 0)
        self.assertIn(("save", "core"), events)
        self.assertFalse(any("worker_runs" in q for n, q in log), "run log skipped when the always-on DB is down")

    def test_unset_falls_back_to_single_db(self):
        os.environ.pop("SUPABASE_DATABASE_URL", None)
        rc, log, opened, events = self.run_main({"SUPABASE_DATABASE_URL": ""})
        self.assertEqual(rc, 0)
        self.assertEqual([o[0] for o in opened], ["core"])
        self.assertEqual({n for n, q in log}, {"core"})

    def test_promote_is_two_queries(self):
        W = load({"DATABASE_URL": "core"})
        log = []; c, h = Conn("core", log), Conn("hot", log)
        h.execute = lambda q, p=None: (log.append(("hot", q)), Cur([("PEPE-USD", 6)]))[1]
        W.promote(c, h)
        self.assertTrue(any(n == "hot" and "symbol_requests" in q for n, q in log))
        self.assertTrue(any(n == "core" and "tracked_symbols" in q for n, q in log))
        self.assertFalse(any(n == "core" and "symbol_requests" in q for n, q in log))

class Outbox(unittest.TestCase):
    def test_outbox_never_opens_core(self):
        import tempfile
        d = tempfile.mkdtemp()
        rc, log, opened, events = Split.run_main(Split(), {"SUPABASE_DATABASE_URL": "hot", "OUTBOX_DIR": d})
        self.assertEqual(rc, 0)
        self.assertNotIn("core", [o[0] for o in opened], "shards never touch the core DB in outbox mode")
        self.assertFalse(any(e[0] in ("save", "backfill") for e in events))
        self.assertTrue(os.path.exists(os.path.join(d, "shard-0.jsonl")))

    def run_flush(self, rows, hot="hot"):
        import tempfile, json
        d = tempfile.mkdtemp(); os.makedirs(os.path.join(d, "outbox-1"))
        with open(os.path.join(d, "outbox-1", "shard-1.jsonl"), "w") as fh:
            for r in rows: fh.write(json.dumps(r) + "\n")
        W = load({"DATABASE_URL": "core", "SUPABASE_DATABASE_URL": hot})
        log, opened = [], []
        def mk(name):
            def f(*a, **k): c = Conn(name, log); opened.append(name); return c
            return f
        with mock.patch.object(W, "db", side_effect=mk("core")), mock.patch("psycopg.connect", side_effect=mk("hot")), \
             mock.patch.object(W, "save", return_value=5), mock.patch.object(W, "backfill", return_value=0), \
             mock.patch.object(sys, "argv", ["worker.py", "flush", d]):
            rc = W.main()
        return rc, log, opened

    def test_flush_one_core_connection_and_marks(self):
        rc, log, opened = self.run_flush([{**ROW, "symbol": "BTC-USD", "timeframe": "15m"}, {**ROW, "symbol": "ETH-USD", "timeframe": "15m"}])
        self.assertEqual(rc, 0)
        self.assertEqual(opened.count("core"), 1)
        self.assertTrue(any(n == "hot" and "forecast_marks" in q for n, q in log))
        self.assertTrue(any(n == "hot" and "worker_runs" in q for n, q in log))

    def test_empty_flush_leaves_core_asleep(self):
        rc, log, opened = self.run_flush([])
        self.assertEqual(rc, 0); self.assertEqual(opened, [])

class Retention(unittest.TestCase):
    def test_noop_when_unset(self):
        with mock.patch.dict(os.environ, {"SUPABASE_DATABASE_URL": ""}):
            import hot_retention as R; R = importlib.reload(R)
            with mock.patch("psycopg.connect") as pc:
                self.assertEqual(R.main(), 0); pc.assert_not_called()
    def test_refuses_core_host(self):
        with mock.patch.dict(os.environ, {"SUPABASE_DATABASE_URL": "postgresql://u:p@ep-x.us-east-2.aws.neon.tech/db"}):
            import hot_retention as R; R = importlib.reload(R)
            with mock.patch("psycopg.connect") as pc:
                self.assertEqual(R.main(), 2); pc.assert_not_called()
    def test_rules_keep_model_lookback(self):
        import hot_retention as R
        rules = dict((w.split(" and ")[0], w) for t, w in R.NORMAL if t == "stock_bars")
        self.assertIn("90 days", rules["timeframe = '15m'"]); self.assertIn("240 days", rules["timeframe = '1h'"])
        self.assertFalse(any("1d" in w for t, w in R.NORMAL + R.TIGHT))

class Live(unittest.TestCase):
    def setUp(self):
        import worker; self.w = worker
    def test_sync_due_hourly(self):
        from datetime import datetime, timezone
        h = mock.MagicMock(); h.execute.return_value.fetchone.return_value = (0,)
        at = lambda m: datetime(2026, 11, 2, 19, m, tzinfo=timezone.utc)
        self.assertTrue(self.w.core_sync_due(h, ["15m"], now=at(11)))     # first quarter of the hour
        self.assertFalse(self.w.core_sync_due(h, ["15m"], now=at(26)))    # other quarters: core stays asleep
        self.assertTrue(self.w.core_sync_due(h, ["1h"], now=at(41)))      # 1h rows always sync
        self.assertTrue(self.w.core_sync_due(h, ["15m"], force=True, now=at(41)))
        h.execute.return_value.fetchone.return_value = (3,)               # rows left unsynced too long
        self.assertTrue(self.w.core_sync_due(h, ["15m"], now=at(41)))
    def test_flush_live_skips_core_off_hour(self):
        h = mock.MagicMock(); h.execute.return_value.fetchone.return_value = (101,)
        with mock.patch.object(self.w, "hot_db", return_value=h), mock.patch.object(self.w, "db") as core, \
             mock.patch.object(self.w, "core_sync_due", return_value=False):
            saved, errs = self.w.flush_live([{"symbol": "BTC-USD", "timeframe": "15m", "as_of": "2026-11-02T19:00:00Z", "model": "Kronos-small"}])
        core.assert_not_called(); self.assertEqual(errs, []); self.assertEqual(saved[0][1], 101)

class NeonThrottle(unittest.TestCase):
    def setUp(self):
        import worker; self.w = worker
    def test_paused_window_and_auto_resume(self):
        from datetime import datetime, timezone
        at = lambda y, m, d: datetime(y, m, d, tzinfo=timezone.utc)
        with mock.patch.dict(os.environ, {}, clear=False):
            for k in ("CORE_SYNC_FORCE", "CORE_SYNC_PAUSED", "CORE_SYNC_PAUSED_UNTIL"): os.environ.pop(k, None)
            self.assertFalse(self.w.core_sync_paused(at(2026, 12, 14)))
            self.assertTrue(self.w.core_sync_paused(at(2026, 12, 15)))
            self.assertTrue(self.w.core_sync_paused(at(2026, 12, 31)))
            self.assertFalse(self.w.core_sync_paused(at(2027, 1, 1)))
    def test_env_overrides(self):
        from datetime import datetime, timezone
        at = datetime(2026, 12, 20, tzinfo=timezone.utc)
        with mock.patch.dict(os.environ, {"CORE_SYNC_FORCE": "1"}):
            self.assertFalse(self.w.core_sync_paused(at))
        with mock.patch.dict(os.environ, {"CORE_SYNC_PAUSED": "1"}):
            self.assertTrue(self.w.core_sync_paused(datetime(2027, 6, 1, tzinfo=timezone.utc)))
    def test_sync_never_due_while_paused(self):
        from datetime import datetime, timezone
        h = mock.MagicMock(); h.execute.return_value.fetchone.return_value = (9,)
        with mock.patch.dict(os.environ, {}, clear=False):
            for k in ("CORE_SYNC_FORCE", "CORE_SYNC_PAUSED", "CORE_SYNC_PAUSED_UNTIL"): os.environ.pop(k, None)
            self.assertFalse(self.w.core_sync_due(h, ["1h"], force=True, now=datetime(2026, 12, 20, 19, 11, tzinfo=timezone.utc)))
    def test_flush_live_paused_scores_hot_never_opens_core(self):
        h = mock.MagicMock(); h.execute.return_value.fetchone.return_value = (101,)
        with mock.patch.object(self.w, "hot_db", return_value=h), mock.patch.object(self.w, "db") as core, \
             mock.patch.object(self.w, "core_sync_paused", return_value=True), \
             mock.patch.object(self.w, "backfill_hot", return_value=2) as bh:
            saved, errs = self.w.flush_live([{"symbol": "BTC-USD", "timeframe": "1h", "as_of": "2026-12-20T19:00:00Z", "model": "Kronos-small"}])
        core.assert_not_called(); bh.assert_called_once(); self.assertEqual(errs, [])

if __name__ == "__main__":
    unittest.main()
