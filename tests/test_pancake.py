import os, re, sys, unittest, io, contextlib
from unittest import mock
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import pancake, pancake_retention

# rounds(539400) as returned by the live contract on Dec 7, 2026 (real call, BNB variant of the Round struct)
HEX = "0x0000000000000000000000000000000000000000000000000000000000083b08000000000000000000000000000000000000000000000000000000006b16c349000000000000000000000000000000000000000000000000000000006b16c475000000000000000000000000000000000000000000000000000000006b16c5a70000000000000000000000000000000000000000000000000000000a697e4fb90000000000000000000000000000000000000000000000000000000a754ac7a0000000000000000000000000000000000000000000000003000000000037c356000000000000000000000000000000000000000000000003000000000037c36100000000000000000000000000000000000000000000000017ef80bdc1d56b1d0000000000000000000000000000000000000000000000000c32773823e6371b0000000000000000000000000000000000000000000000000bbd09859def34020000000000000000000000000000000000000000000000000c32773823e6371b0000000000000000000000000000000000000000000000001737ad84dd4c74b40000000000000000000000000000000000000000000000000000000000000001"

class Ingest(unittest.TestCase):
    def test_decode_and_map(self):
        r = pancake.decode_round(HEX)
        self.assertEqual(r["epoch"], 539400); self.assertTrue(r["oracle_called"]); self.assertGreater(r["close_price"], r["lock_price"])
        m = pancake.map_round(r, r["close"] + 60)
        self.assertEqual((m["market"]["status"], m["market"]["winning_idx"], m["market"]["ext_id"]), ("resolved", 0, "bnb:539400"))
        self.assertAlmostEqual(m["market"]["strike"], 447.19558585)
        self.assertAlmostEqual(sum(s["price"] for s in m["snapshots"]), 1.0)
        self.assertEqual([p["ref"] for p in m["prices"]], ["round:539400:lock", "round:539400:close"])

    def test_status_logic(self):
        b = pancake.decode_round(HEX)
        self.assertEqual(pancake.map_round({**b, "oracle_called": False, "lock_price": 0, "close_price": 0}, b["lock"] - 10)["market"]["status"], "open")
        self.assertEqual(pancake.map_round({**b, "oracle_called": False, "close_price": 0}, b["lock"] + 10)["market"]["status"], "locked")
        self.assertEqual(pancake.map_round({**b, "oracle_called": False, "close_price": 0}, b["close"] + 10)["market"]["status"], "unknown")
        t = pancake.map_round({**b, "close_price": b["lock_price"]}, b["close"] + 10)
        self.assertIsNone(t["market"]["winning_idx"]); self.assertTrue(t["market"]["meta"]["tie"])
        self.assertIsNone(pancake.map_round({**b, "start": 0}, 1))
        with self.assertRaises(ValueError): pancake.decode_round("0x1234")

    def test_contract_constants(self):
        self.assertEqual(pancake.CONTRACT, "0x18B2A687610328590Bc8F2e5fEdDe3b582A49cdA")
        self.assertEqual(pancake.encode_rounds(539400), pancake.SEL_ROUNDS + format(539400, "064x"))

    def test_db_write_needs_flag_and_refuses_core(self):
        with mock.patch.object(pancake, "read_rounds", return_value=(10, [pancake.decode_round(HEX)])), \
             mock.patch.object(pancake, "write_db") as w, mock.patch.dict(os.environ, {"SUPABASE_DATABASE_URL": "postgres://u:p@h.example/db"}, clear=True), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(pancake.main(["pancake.py", "--db"]), 0); w.assert_not_called()          # flag unset: no write
        with self.assertRaises(SystemExit): pancake.check_hot_url("postgres://u:p@ep-x.us-east-1.aws.neon.tech/db")
        with mock.patch.dict(os.environ, {"DATABASE_URL": "postgres://u:p@core.example/db"}):
            with self.assertRaises(SystemExit): pancake.check_hot_url("postgres://u:p@core.example/db")

    def test_rpc_failure_never_fails_job(self):
        with mock.patch.object(pancake, "read_rounds", side_effect=RuntimeError("rpc http 429")), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(pancake.main(["pancake.py"]), 0)
            self.assertEqual(pancake.main(["pancake.py", "--strict"]), 1)

class Retention(unittest.TestCase):
    ALLOWED = {"snapshots", "market_outcomes", "markets", "prices"}
    def test_deletes_are_scoped_to_pancake_rows_only(self):
        self.assertEqual({t for t, _ in pancake_retention.DELETES}, self.ALLOWED)
        for t, q in pancake_retention.DELETES:
            self.assertEqual(len(re.findall(r"\bdelete\s+from\b", q)), 1, t)
            self.assertIn("pancake_prediction" if t != "prices" else "pancake_oracle", q, t)
            self.assertIn("date_trunc('day', now() - make_interval(days => %(keep)s), 'UTC')", q, t)   # whole UTC days older than the window
            self.assertIn("pancake_daily_rollup", q, t)                                              # only rows whose day is already rolled up
            self.assertNotRegex(q, r"\b(drop|truncate|alter)\b", t)
        for q in (pancake_retention.ROLLUP, *[q for _, q in pancake_retention.COUNTS]):
            self.assertNotRegex(q, r"\b(delete|drop|truncate|alter|update)\b")
        self.assertTrue(pancake_retention.ROLLUP.strip().endswith("on conflict (source, asset_symbol, day) do nothing"))

    def test_keep_window_never_below_7_days(self):
        with mock.patch.dict(os.environ, {"PANCAKE_KEEP_DAYS": "1"}):
            import importlib; self.assertEqual(importlib.reload(pancake_retention).KEEP_DAYS, 7)
        import importlib; importlib.reload(pancake_retention)

    def test_gated_and_refuses_core_db(self):
        out = io.StringIO()
        with mock.patch.dict(os.environ, {"SUPABASE_DATABASE_URL": "postgres://u:p@h.example/db"}, clear=True), contextlib.redirect_stdout(out):
            self.assertEqual(pancake_retention.main(), 0)
        self.assertIn("not 1", out.getvalue())
        with mock.patch.dict(os.environ, {"PANCAKE_INGEST_ENABLED": "1", "SUPABASE_DATABASE_URL": "postgres://u:p@ep-x.aws.neon.tech/db"}, clear=True), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(pancake_retention.main(), 2)

class Workflows(unittest.TestCase):
    def test_gated_by_repo_variable_and_secrets_by_name_only(self):
        for f in ("pancake.yml", "pancake-retention.yml"):
            s = open(os.path.join(ROOT, ".github", "workflows", f)).read()
            self.assertIn("if: ${{ vars.PANCAKE_INGEST_ENABLED == '1' }}", s, f)
            self.assertIn("secrets.SUPABASE_DATABASE_URL", s, f)
            self.assertNotIn("secrets.DATABASE_URL", s, f)        # never the core DB secret
            self.assertNotRegex(s, r"postgres(ql)?://", f)
    def test_hourly_schedule(self):
        self.assertRegex(open(os.path.join(ROOT, ".github", "workflows", "pancake.yml")).read(), r'cron: "\d+ \* \* \* \*"')

if __name__ == "__main__": unittest.main()
