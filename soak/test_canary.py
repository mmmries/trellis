"""Unit tests for the canary's pure parts.

Run: PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s soak -p 'test_*.py'
"""

import argparse
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import canary  # noqa: E402
import loadgen  # noqa: E402

DAY = 86400


class Rounds(unittest.TestCase):
    def test_every_round_parses_with_an_idle_and_a_steady(self):
        for r in canary.ROUNDS:
            profiles = [p for p, _, _ in loadgen.parse_schedule(r, canary.TPS)]
            self.assertIn("idle", profiles, r)
            self.assertIn("steady", profiles, r)

    def test_weighted_to_idle_and_trickle(self):
        quiet = total = 0
        for r in canary.ROUNDS:
            for profile, secs, _ in loadgen.parse_schedule(r, canary.TPS):
                total += secs
                quiet += secs if profile in ("idle", "trickle") else 0
        self.assertGreater(quiet / total, 0.8)

    def test_rotation(self):
        self.assertEqual(canary.pick_round(0), canary.ROUNDS[0])
        self.assertEqual(canary.pick_round(len(canary.ROUNDS) + 1), canary.ROUNDS[1])


class Trim(unittest.TestCase):
    def test_sql_keeps_the_newest_ids_and_counts_the_deletes(self):
        sql = canary.trim_sql(200000, 10000)
        self.assertIn("id <= (select max(id) from orders) - 200000", sql)
        self.assertIn("order by id limit 10000", sql)
        self.assertTrue(sql.endswith("select count(*) from d"))

    def test_trims_batches_until_a_short_one_or_the_cap(self):
        h = mock.Mock()
        h.psql.side_effect = ["10", "10", "4"]
        self.assertEqual(canary.trim_orders(h, 100, 10, 5), 24)
        self.assertEqual(h.psql.call_count, 3)
        h.psql.reset_mock(side_effect=True)
        h.psql.return_value = "10"
        self.assertEqual(canary.trim_orders(h, 100, 10, 3), 30)  # a backlog drains over rounds
        self.assertEqual(canary.trim_orders(mock.Mock(psql=mock.Mock(return_value="0")), 100, 10, 3), 0)

    def test_keeps_the_seeds_order_count_by_default(self):
        """The load aims at the seed's count of newest ids (chaos.start_loadgen), so the trim keeps as many."""
        h = mock.Mock(cfg={"orders": 1234})
        h.psql.return_value = "0"
        canary.trim_orders(h)
        self.assertIn("max(id) from orders) - 1234 ", h.psql.call_args.args[0])

    def test_a_round_trims_before_its_quiet_point(self):
        """The trim's deletes must reach the targets before the oracle looks."""
        order = []
        with tempfile.TemporaryDirectory() as d:
            c = canary.Canary(d)
            h = mock.Mock(run_dir=d)
            h.worker_names.return_value = []
            lg = mock.Mock()
            with (
                mock.patch.object(canary.chaos, "start_loadgen", return_value=lg) as start,
                mock.patch.object(canary.chaos, "load_totals", return_value={"rows": 7, "segments": []}),
                mock.patch.object(canary.chaos, "monitor"),
                mock.patch.object(canary.chaos, "prober"),
                mock.patch.object(canary, "bench_active", return_value=False),
                mock.patch.object(canary.Canary, "beat"),
                mock.patch.object(canary, "trim_orders", side_effect=lambda h: order.append("trim") or 5),
                mock.patch.object(canary, "quiet_point", side_effect=lambda *a, **k: order.append(a[4])),
            ):
                canary.run_round(c, h, 0, "idle:1")
            self.assertTrue(start.call_args.kwargs["track_orders"])
        self.assertEqual(order, ["trim", 12])


class OrderWindow(unittest.TestCase):
    def test_default_ids_are_the_seed_and_20_percent_past(self):
        ids = {loadgen.params(10, 100)["oid"] for _ in range(2000)}
        self.assertEqual((min(ids), max(ids)), (1, 120))

    def test_tracked_ids_follow_the_newest_order(self):
        ids = {loadgen.params(10, 100, hi=5000)["oid"] for _ in range(4000)}
        self.assertEqual((min(ids), max(ids)), (4901, 5020))
        self.assertEqual(min(loadgen.params(10, 100, hi=30)["oid"] for _ in range(2000)), 1)

    def test_newest_order_is_read_at_most_every_interval(self):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (42,)
        w = loadgen.NewestOrder()
        self.assertEqual(w.get(conn), 42)
        cur.fetchone.return_value = (43,)
        self.assertEqual(w.get(conn), 42)  # fresh
        w.at -= loadgen.NEWEST_ORDER_SECS + 1
        self.assertEqual(w.get(conn), 43)
        cur.execute.side_effect = RuntimeError("gone")
        w.at -= loadgen.NEWEST_ORDER_SECS + 1
        self.assertEqual(w.get(conn), 43)  # keeps the last id


class Churn(unittest.TestCase):
    def test_pause_and_redefine_differ_and_exist(self):
        for targets in (list(canary.all_defs()), ["acct_names", "region_totals", "order_view", "region_order_totals"]):
            seen = set()
            for n in range(20):
                plan = canary.churn_plan(n, targets)
                self.assertNotEqual(plan["pause"], plan["redefine"])
                self.assertIn(plan["pause"], targets)
                self.assertIn(plan["redefine"], targets)
                seen |= {plan["pause"], plan["redefine"]}
            self.assertEqual(seen, {t for t in targets if t in canary.CHURNABLE})

    def test_nothing_reads_a_churned_target(self):
        defs = canary.all_defs()
        for target in canary.CHURNABLE:
            readers = [t for t, d in defs.items() if t != target and f" {target} " in f" {d} "]
            self.assertEqual(readers, [], target)

    def test_migrations_cycle(self):
        names = [canary.churn_plan(n, canary.CHURNABLE)["migration"][0] for n in range(len(canary.MIGRATIONS) * 2)]
        self.assertEqual(names[: len(canary.MIGRATIONS)], names[len(canary.MIGRATIONS) :])
        self.assertEqual(len(set(names)), len(canary.MIGRATIONS))

    def test_due(self):
        self.assertTrue(canary.due(None, DAY, 5))
        self.assertFalse(canary.due(100, DAY, 100 + DAY - 1))
        self.assertTrue(canary.due(100, DAY, 100 + DAY))


class Oracle(unittest.TestCase):
    def test_parts_cover_every_definition(self):
        targets = list(canary.all_defs())
        parts = canary.oracle_parts(targets)
        self.assertEqual([p.split("'")[1] for p in parts], targets)
        self.assertTrue(all(p.startswith("select '") and not p.endswith(";") for p in parts))
        self.assertEqual(targets[0], canary.PROBE_TARGET)


class Home(unittest.TestCase):
    def test_refuses_paths_cleanups_delete(self):
        self.assertIn("/tmp", canary.check_home("/tmp/canary", 10**12))
        self.assertIn("target/", canary.check_home("/home/x/code/trellis/target/canary", 10**12))

    def test_refuses_a_full_disk(self):
        self.assertIn("GB free", canary.check_home(os.path.expanduser("~/canary"), 2**30))

    def test_accepts(self):
        self.assertIsNone(canary.check_home(os.path.expanduser("~/canary"), 10**12))


class Status(unittest.TestCase):
    def test_contract(self):
        doc = canary.status_doc("ok", "running", "2026-11-25T00:00:00+00:00", "s", None, "0.3.1", now=0)
        self.assertEqual(
            set(doc), {"state", "phase", "heartbeat_at", "checked_at", "summary", "report", "version", "weekly"}
        )
        self.assertEqual(doc["heartbeat_at"], "1970-01-01T00:00:00+00:00")

    def test_beat_keeps_fields_and_writes_atomically(self):
        with tempfile.TemporaryDirectory() as d:
            c = canary.Canary(d)
            c.beat("running", state="failed", summary="boom", report="/r.md", checked_at="t", version="0.3.1")
            c.beat("held")
            with open(os.path.join(d, "status.json")) as f:
                st = json.load(f)
            self.assertEqual(
                (st["state"], st["phase"], st["summary"], st["report"]), ("failed", "held", "boom", "/r.md")
            )
            self.assertFalse(os.path.exists(os.path.join(d, "status.json.tmp")))
            self.assertEqual(canary.Canary(d).status["state"], "failed")

    def test_clear_wins_over_a_holding_daemon(self):
        with tempfile.TemporaryDirectory() as d:
            daemon = canary.Canary(d)
            daemon.beat("held", state="failed", summary="boom", report="/r.md")
            with contextlib.redirect_stdout(io.StringIO()):
                canary.cmd_clear(argparse.Namespace(home=d, port=canary.PORT))
            h = mock.Mock()
            with (
                mock.patch.object(canary.time, "sleep", side_effect=AssertionError("still holding")),
                self.assertRaises(canary.Cleared),
            ):
                canary.hold(daemon, h)
            daemon.beat("stopped")  # cmd_run's teardown
            st = canary.Canary(d).status
            self.assertEqual((st["state"], st["phase"], st["report"]), ("ok", "stopped", None))


class Daemon(unittest.TestCase):
    def test_a_harness_error_fails_and_holds(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "cluster"))
            open(os.path.join(d, "cluster", "setup.json"), "w").close()
            h = mock.Mock()
            h.pg_start.side_effect = RuntimeError("no postgres")
            failed = []

            def fail(c, h, kind, detail, failures, metric_lines=()):
                failed.append((kind, failures))
                raise KeyboardInterrupt  # fail() holds forever; stop it as SIGTERM would

            args = argparse.Namespace(home=d, port=canary.PORT, converge_secs=1, rounds=1, round=None)
            with (
                mock.patch.object(canary.Canary, "harness", return_value=h),
                mock.patch.object(canary, "fail", fail),
                mock.patch.object(canary.chaos, "no_interrupts"),
                self.assertRaises(KeyboardInterrupt),
            ):
                canary.cmd_run(args)
            self.assertEqual(failed, [("error", ["harness error: RuntimeError: no postgres"])])

    def test_start_adopts_what_a_failed_upgrade_left_undefined(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "cluster"))
            open(os.path.join(d, "cluster", "setup.json"), "w").close()
            h = mock.Mock()
            order = []
            args = argparse.Namespace(
                home=d,
                port=canary.PORT,
                converge_secs=1,
                rounds=1,
                round="idle:1",
            )
            with (
                mock.patch.object(canary.Canary, "harness", return_value=h),
                mock.patch.object(canary.Canary, "version", return_value="0.4.0"),
                mock.patch.object(canary.Canary, "reserve"),
                mock.patch.object(canary, "due", return_value=False),
                # A bench reservation on the box would yield forever under the mocked sleep.
                mock.patch.object(canary, "bench_active", return_value=False),
                mock.patch.object(canary, "quiet_point", lambda *a, **k: order.append("quiet_point")),
                mock.patch.object(canary, "adopt", lambda *a, **k: order.append("adopt")),
                mock.patch.object(canary, "run_round", lambda *a, **k: order.append("round")),
                mock.patch.object(canary.time, "sleep"),
                mock.patch.object(canary.chaos, "no_interrupts"),
            ):
                canary.cmd_run(args)
            self.assertEqual(order, ["quiet_point", "adopt", "round"])

    def test_cap_wal_sets_and_reloads_as_the_admin_role(self):
        h = mock.Mock()
        canary.cap_wal(h)
        self.assertEqual(
            [c.args[0] for c in h.psql.call_args_list],
            [
                "alter system set min_wal_size = '32MB'",
                "alter system set max_wal_size = '256MB'",
                "select pg_reload_conf()",
            ],
        )

    def test_upgrade_sees_a_040_claim(self):
        """0.4.0 logs "claimed the instance", not "taking over"; the upgrade must still see it."""
        with tempfile.TemporaryDirectory() as d:
            bins = {}
            for v in ("0.3.1", "0.4.0"):
                bins[v] = os.path.join(d, v)
                with open(bins[v], "w") as f:
                    f.write(f"#!/bin/sh\necho trellis {v}\n")
                os.chmod(bins[v], 0o755)
            c = canary.Canary(d)
            with open(c.upgrade_path, "w") as f:
                json.dump({"bin": bins["0.4.0"]}, f)
            h = mock.Mock(bin=bins["0.3.1"], cfg={}, cfg_path=os.path.join(d, "cfg.json"), run_dir=d)
            h.workers = {"w1": {"proc": mock.Mock(poll=lambda: None)}, "w2": {"proc": mock.Mock(poll=lambda: None)}}
            h.worker_names.return_value = ["w1", "w2"]
            h.psql.return_value = "0.4.0"  # the catalog's owner

            def start_worker(name, path):
                with open(os.path.join(d, f"{name}.log"), "w") as f:
                    f.write(
                        "claimed the instance: this version is newer than the owner (rule 5); ran its takeover work\n"
                    )

            h.start_worker.side_effect = start_worker
            points = []
            clock = iter(range(0, 10**6, 100))
            with (
                mock.patch.object(canary.time, "sleep"),
                mock.patch.object(canary.time, "time", lambda: next(clock)),
                mock.patch.object(canary.Canary, "finish"),
                mock.patch.object(canary.Canary, "reserve"),
                mock.patch.object(canary, "quiet_point", lambda c, h, kind, detail, rows, extra: points.append(extra)),
                mock.patch.object(canary, "adopt"),
            ):
                canary.upgrade(c, h)
            self.assertEqual((points, h.bin), ([[]], bins["0.4.0"]))

    def test_provision_never_touches_an_existing_cluster(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "cluster", "data"))  # a provision that never wrote setup.json
            args = argparse.Namespace(home=d, port=canary.PORT, bin="/bin/true", without="", accounts=1, orders=1)
            with self.assertRaisesRegex(canary.UsageError, "never reset"):
                canary.cmd_provision(args)
            self.assertTrue(os.path.isdir(os.path.join(d, "cluster", "data")))


class Weekly(unittest.TestCase):
    def rows(self, now):
        out = []
        for i in range(10):
            at = now - (9 - i) * DAY - 60  # i = 3..9 fall in the last week
            out.append(
                {
                    "at": str(at),
                    "kind": "churn" if i == 5 else "round",
                    "detail": f"{i}",
                    "version": "0.3.1",
                    "rows": "100",
                    "peak_rss_mb": str(50 + i),
                    "schema_mb": "12",
                    "target_mb": "40",
                    "ring_seq": str(1 + 40 * i),
                    "converge_s": "3",
                    "outcome": "fail" if i == 9 else "ok",
                }
            )
        return out

    def test_summary(self):
        now = 1_800_000_000
        text = canary.weekly_summary(self.rows(now), now, now - 30 * DAY, now - 3600, "0.3.1")
        self.assertIn("7 quiet points, 1 flagged, 700 rows", text)
        self.assertIn("Ring laps: 60 this week, 90 since provisioning.", text)
        self.assertIn("churn x1", text)
        self.assertIn("provisioned 30.0 days ago", text)
        self.assertIn("Flagged:", text)
        self.assertEqual(text.count("\n| 20"), 7)

    def test_history_round_trip(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "history.tsv")
            with open(path, "w") as f:
                f.write("\t".join(canary.HISTORY_COLUMNS) + "\n")
                f.write("\t".join(str(i) for i in range(len(canary.HISTORY_COLUMNS))) + "\n")
            rows = canary.read_history(path)
            self.assertEqual(rows[0]["outcome"], str(len(canary.HISTORY_COLUMNS) - 1))
            self.assertEqual(canary.read_history(os.path.join(d, "missing")), [])


def metrics(after_idle=(0.1,), holds=(0.0,), steady=0.02, warn=None, error=None, spans=None, probe_error=None):
    """A round's metrics dict: an idle segment per `holds` value, and the first writes after idle."""
    segs = [
        {
            "segment": i + 1,
            "profile": "idle",
            "steps": [],
            "xmin_hold_s_settled_max": h,
            "warn": warn or {},
            "warn_span_s": spans or {},
            "error": error or {},
        }
        for i, h in enumerate(holds)
    ]
    return {
        "segments": segs,
        "steady_latency_p50": steady,
        "steady_latency_p95": steady * 2,
        "after_idle": [
            {
                "segment": i + 1,
                "latency": lat,
                "ratio": lat / steady if lat else None,
                "error": probe_error or "TimeoutError: not in acct_view after 300s",
            }
            for i, lat in enumerate(after_idle)
        ],
    }


class Gates(unittest.TestCase):
    """Quiet points hold on correctness and non-recovery; performance is a metric."""

    def test_a_latency_spike_and_a_short_xmin_hold_dont_hold(self):
        m = metrics(after_idle=(9.0,), holds=(3.0, 59.0), steady=0.02)  # 450x steady, 3s and 59s holds
        self.assertEqual(canary.round_breaches(m, 0), ([], 0))

    def test_a_write_that_never_arrives_holds(self):
        out, _ = canary.round_breaches(metrics(after_idle=(None,)), 0)
        self.assertEqual(len(out), 1)
        self.assertIn("never reached its target", out[0])

    def test_one_very_long_xmin_hold_holds(self):
        out, streak = canary.round_breaches(metrics(holds=(canary.XMIN_MAX_SECS + 1,)), 0)
        self.assertIn("backend_xmin held", out[0])
        self.assertEqual(streak, 0)

    def test_a_persistent_xmin_hold_holds_across_rounds(self):
        m = metrics(holds=(canary.XMIN_PERSIST_SECS + 1,))
        streak = 0
        for _ in range(canary.XMIN_PERSIST_ROUNDS - 1):
            out, streak = canary.round_breaches(m, streak)
            self.assertEqual(out, [])
        out, streak = canary.round_breaches(m, streak)
        self.assertIn("rounds running", out[0])
        self.assertEqual(streak, 0)

    def test_a_clean_round_resets_the_streak(self):
        self.assertEqual(canary.round_breaches(metrics(holds=(1.0,)), 2), ([], 0))

    def test_a_probe_that_couldnt_write_doesnt_hold(self):
        m = metrics(after_idle=(None,), probe_error="OperationalError: timeout expired")
        self.assertEqual(canary.round_breaches(m, 0), ([], 0))

    def test_warn_in_a_quiet_idle_holds(self):
        out, _ = canary.round_breaches(metrics(warn={"deadpool.postgres: Connection error: connection closed": 2}), 0)
        self.assertIn("WARN in a quiet idle", out[0])

    def test_a_retrying_warn_that_stops_doesnt_hold(self):
        retry = {
            "trellis::client: maintenance step failed; retrying step=… error=T0224: failed to acquire a connection": 3,
            "trellis::client: LISTEN closed trellis_instance=… retry_in=…": 2,
        }
        spans = dict.fromkeys(retry, canary.RETRY_WARN_SPAN_S - 1)
        self.assertEqual(canary.round_breaches(metrics(warn=retry, spans=spans), 0), ([], 0))

    def test_a_retrying_warn_that_keeps_on_holds(self):
        tpl = "trellis::client: maintenance step failed; retrying step=… error=T0224: boom"
        out, _ = canary.round_breaches(metrics(warn={tpl: 11}, spans={tpl: canary.RETRY_WARN_SPAN_S}), 0)
        self.assertIn("WARN in a quiet idle", out[0])

    def test_retries_exhausted_and_errors_hold(self):
        tpl = "trellis: transient failure retries exhausted; surfacing the failure"
        self.assertTrue(canary.round_breaches(metrics(warn={tpl: 1}), 0)[0])
        self.assertTrue(canary.round_breaches(metrics(error={"trellis: x; retrying": 1}), 0)[0])


class Growth(unittest.TestCase):
    def rows(self, values, version="0.4.0", key="schema_mb"):
        now = 1_800_000_000
        n = len(values)
        return now, [
            {"at": str(now - (n - 1 - i) * 3600), "version": version, key: str(v)} for i, v in enumerate(values)
        ]

    def test_steady_or_returning_sizes_dont_hold(self):
        now, rows = self.rows([300, 310, 305, 900, 310, 300, 305, 310, 300, 305, 310, 300, 305])
        self.assertEqual(canary.growth_breaches(rows, now), [])

    def test_a_day_of_growth_holds(self):
        now, rows = self.rows([300 + 60 * i for i in range(24)])
        out = canary.growth_breaches(rows, now)
        self.assertEqual(len(out), 1)
        self.assertIn("trellis schema size", out[0])

    def test_one_step_up_then_flat_doesnt_hold(self):
        now, rows = self.rows([100] * 10 + [900] * 14)
        self.assertEqual(canary.growth_breaches(rows, now), [])

    def test_growth_across_a_release_change_is_ignored(self):
        now, rows = self.rows([300 + 60 * i for i in range(24)])
        rows[-1]["version"] = "0.4.1"
        self.assertEqual(canary.growth_breaches(rows, now), [])

    def test_too_few_points_never_hold(self):
        now, rows = self.rows([100, 900, 2000])
        self.assertEqual(canary.growth_breaches(rows, now), [])


def rec(i, lat, secs=3600, version="0.4.0"):
    return {"at": i * 3600.0, "round": i, "version": version, "secs": secs, "lat": lat}


class Perf(unittest.TestCase):
    def test_hourly_p50_pools_rounds_until_an_hour(self):
        records = [rec(0, [0.1, 0.3], secs=1800), rec(1, [0.2], secs=1800), rec(2, [0.5], secs=3600), rec(3, [9], 900)]
        windows, used = canary.complete_windows(records)
        self.assertEqual(used, 3)  # the trailing 900 s round waits
        self.assertEqual([(w["rounds"], w["samples"], w["p50"]) for w in windows], [(2, 3, 0.2), (1, 1, 0.5)])

    def test_record_perf_appends_windows_once(self):
        with tempfile.TemporaryDirectory() as d:
            c = canary.Canary(d)
            for r in (rec(1, [0.1], secs=1800), rec(2, [0.3], secs=1800), rec(3, [0.2], secs=1800)):
                c.record_perf(r)
            self.assertEqual(len(canary.read_jsonl(c.perf_path)), 3)
            self.assertEqual([w["p50"] for w in canary.read_jsonl(c.windows_path)], [0.3])
            self.assertEqual(canary.Canary(d).state["perf_window_from"], 7200.0)

    def test_a_torn_line_or_a_bad_state_file_isnt_fatal(self):
        with tempfile.TemporaryDirectory() as d:
            c = canary.Canary(d)
            c.record_perf(rec(1, [0.1], secs=1800))
            with open(c.perf_path, "a") as f:
                f.write('{"at": 72')  # killed mid-write
            c.record_perf(rec(2, [0.3], secs=1800))
            self.assertEqual([w["p50"] for w in canary.read_jsonl(c.windows_path)], [0.3])
            with open(c.state_path, "w") as f:
                f.write("[]")
            self.assertEqual(canary.Canary(d).state, {})

    def windows(self, p50s):
        return [{"end": i * 3600.0, "p50": p} for i, p in enumerate(p50s)]

    def test_a_sustained_regression_is_flagged(self):
        w = self.windows([0.02] * 10 + [0.08, 0.09, 0.1])
        self.assertIn("regressed", canary.regression(w))
        self.assertIn("FLAG", canary.perf_line(w))

    def test_one_spike_or_a_short_history_isnt(self):
        self.assertIsNone(canary.regression(self.windows([0.02] * 10 + [0.5, 0.02, 0.5])))
        self.assertIsNone(canary.regression(self.windows([0.02, 0.5, 0.5, 0.5])))
        self.assertIn("no regression", canary.perf_line(self.windows([0.02] * 10)))

    def test_small_absolute_changes_arent(self):
        self.assertIsNone(canary.regression(self.windows([0.01] * 10 + [0.02, 0.02, 0.02])))

    def test_weekly_summary_shows_the_trend(self):
        now = 1_800_000_000
        w = [{"end": now - 3600 * i, "p50": 0.02} for i in range(5)]
        text = canary.weekly_summary([], now, now - 30 * DAY, now - 3600, "0.4.0", w)
        self.assertIn("hourly windows", text)
        self.assertIn("perf: write-to-target p50", text)


class FakeHarness:
    """Just enough of chaos.Harness for self_check and residue_failures."""

    bin = "/x/trellis"

    def __init__(self, help_rc=0, check_rcs=(0,), tables=("trellis.a",), dead=(0,), stdout="t: out", gone=()):
        self.help_rc, self.check_rcs, self.tables = help_rc, list(check_rcs), tables
        self.dead, self.stdout, self.gone = list(dead), stdout, gone
        self.events, self.runs, self.sql = [], [], []

    def dsn(self):
        return "dsn"

    def event(self, msg):
        self.events.append(msg)

    def sh(self, cmd, check=True, **kw):
        self.runs.append(cmd)
        if "--help" in cmd:
            return mock.Mock(returncode=self.help_rc, stdout="Usage: trellis self-check [..]", stderr="")
        rc = self.check_rcs.pop(0) if len(self.check_rcs) > 1 else self.check_rcs[0]
        return mock.Mock(returncode=rc, stdout=self.stdout, stderr="")

    def psql(self, sql):
        self.sql.append(sql)
        if sql.startswith("select format"):
            return "\n".join(self.tables)
        if sql.startswith("vacuum"):
            table = sql.split()[1]
            if table in self.gone:
                raise subprocess.CalledProcessError(1, "psql", stderr=f'ERROR:  relation "{table}" does not exist')
            return ""
        return str(self.dead.pop(0) if len(self.dead) > 1 else self.dead[0])


class SelfCheck(unittest.TestCase):
    def run_check(self, **kw):
        h = FakeHarness(**kw)
        return h, canary.self_check(h, sleep=lambda s: None)

    def test_older_release_is_skipped_and_says_so(self):
        h, (failures, note, inconclusive) = self.run_check(help_rc=2)
        self.assertFalse(inconclusive)
        self.assertEqual(failures, [])
        self.assertIn("skipped", note)
        self.assertEqual(len(h.runs), 1)  # only the probe

    def test_converged_passes(self):
        self.assertEqual(self.run_check(check_rcs=[0])[1], ([], "self-check converged", False))

    def test_divergence_and_failure_hold(self):
        for rc in (1, 2):
            failures = self.run_check(check_rcs=[rc])[1][0]
            self.assertEqual(len(failures), 1, rc)
            self.assertIn(f"exit {rc}", failures[0])

    def test_inconclusive_retries_then_passes(self):
        h, result = self.run_check(check_rcs=[3, 3, 0])
        self.assertEqual(result, ([], "self-check converged", False))
        self.assertEqual(len(h.events), 2)

    def test_inconclusive_throughout_is_logged_not_held(self):
        h, (failures, note, inconclusive) = self.run_check(check_rcs=[3])
        self.assertEqual(failures, [])
        self.assertIn("inconclusive", note)
        self.assertTrue(inconclusive)
        self.assertEqual(len(h.events), canary.SELF_CHECK_TRIES)

    def test_divergence_after_an_inconclusive_try_holds(self):
        self.assertEqual(len(self.run_check(check_rcs=[3, 2])[1][0]), 1)

    def test_unknown_exit_status_holds(self):
        self.assertEqual(len(self.run_check(check_rcs=[7])[1][0]), 1)

    def test_a_cancelled_job_is_inconclusive_whatever_its_exit_status(self):
        """A worker that shuts down under a job cancels it: 0.5.0 may exit 1 or 3 for that."""
        cancelled = "a: converged (3 keys compared)\nb: failed (cancelled)\n  cancelled: the worker shut down\n"
        for rc in (1, 3):
            h, (failures, _, inconclusive) = self.run_check(check_rcs=[rc], stdout=cancelled)
            self.assertEqual((failures, inconclusive), ([], True), rc)
            self.assertEqual(len(h.events), canary.SELF_CHECK_TRIES, rc)

    def test_a_cancelled_job_beside_a_failure_or_divergence_still_holds(self):
        failed = "a: failed (failed)\n  boom\nb: failed (cancelled)\n  cancelled\n"
        diverged = "a: diverged (3 keys compared)\n  k: 1\nb: failed (cancelled)\n  cancelled\n"
        self.assertIn("exit 1", self.run_check(check_rcs=[1], stdout=failed)[1][0][0])
        self.assertIn("diverged", self.run_check(check_rcs=[1], stdout=diverged)[1][0][0])
        gone = "a: failed\n  the job is gone\n"
        self.assertIn("exit 1", self.run_check(check_rcs=[1], stdout=gone)[1][0][0])


class Residue(unittest.TestCase):
    def test_clean_after_one_vacuum(self):
        self.assertEqual(canary.residue_failures(FakeHarness(dead=[0]), sleep=lambda s: None), [])

    def test_dead_tuples_that_clear_on_retry_pass(self):
        h = FakeHarness(dead=[5, 2, 0])
        self.assertEqual(canary.residue_failures(h, sleep=lambda s: None), [])
        self.assertEqual(sum(q.startswith("vacuum") for q in h.sql), 3)

    def test_a_table_dropped_since_the_listing_is_skipped(self):
        h = FakeHarness(tables=("trellis.gone", "trellis.a"), gone=("trellis.gone",))
        self.assertEqual(canary.residue_failures(h, sleep=lambda s: None), [])

    def test_persistent_dead_tuples_fail(self):
        h = FakeHarness(dead=[4])
        out = canary.residue_failures(h, sleep=lambda s: None)
        self.assertEqual(len(out), 1)
        self.assertIn("trellis.a has 4 dead tuples", out[0])
        self.assertEqual(sum(q.startswith("vacuum") for q in h.sql), canary.VACUUM_TRIES)


class Converge(unittest.TestCase):
    def converge(self, undrained):
        c = mock.Mock(targets=lambda: ["acct_view"], status={"phase": "p"})
        h = mock.Mock()
        now = [0.0]
        with (
            mock.patch.object(canary.chaos, "definition_states", return_value={"public.acct_view": "live"}),
            mock.patch.object(canary.chaos, "wait_drained", return_value=undrained),
            mock.patch.object(canary.chaos, "oracle", return_value={"acct_view": 0}) as oracle,
            mock.patch.object(canary.time, "time", lambda: now[0]),
            mock.patch.object(canary.time, "sleep", lambda s: now.__setitem__(0, now[0] + s)),
        ):
            return canary.converge(c, h, secs=5)[0], oracle.called

    def test_drained_runs_the_oracle(self):
        self.assertEqual(self.converge(None), ([], True))

    def test_pending_work_fails_as_not_converged_without_an_oracle_diff(self):
        pending = "not converged after 0s: 2 fan-out markers pending, 0 undrained ring bytes"
        self.assertEqual(
            self.converge(pending),
            (["not converged after 5s: 2 fan-out markers pending, 0 undrained ring bytes"], False),
        )


class QuietPointWiring(unittest.TestCase):
    def point(self, converged, check, residue, c=None):
        with tempfile.TemporaryDirectory() as d:
            c = c or canary.Canary(d)
            h = mock.Mock(bin="/x/trellis", failures=[], peak_rss_kb=0)
            failed = []
            with (
                mock.patch.object(canary, "converge", return_value=(converged, 1.0)),
                mock.patch.object(canary, "self_check", return_value=check) as sc,
                mock.patch.object(canary, "residue_failures", return_value=residue),
                mock.patch.object(canary, "sizes", return_value=["1", "1", "1"]),
                mock.patch.object(canary, "rss_mb", return_value=1),
                mock.patch.object(canary.Canary, "version", return_value="0.5.0"),
                mock.patch.object(canary.Canary, "history"),
                mock.patch.object(canary.Canary, "beat"),
                mock.patch.object(canary, "fail", lambda c, h, k, d, f, m=(): failed.append(f)),
            ):
                canary.quiet_point(c, h, "round", "n", 0)
            return failed, sc.called

    def test_a_divergence_or_residue_fails_the_point(self):
        self.assertEqual(self.point([], (["self-check diverged"], "", False), [])[0], [["self-check diverged"]])
        self.assertEqual(self.point([], ([], "ok", False), ["residue: x"])[0], [["residue: x"]])

    def test_clean_point_passes_and_unconverged_skips_self_check(self):
        self.assertEqual(self.point([], ([], "ok", False), []), ([], True))
        failed, called = self.point(["oracle differs"], ([], "ok", False), [])
        self.assertEqual((failed, called), ([["oracle differs"]], False))

    def test_inconclusive_quiet_points_running_hold(self):
        """A target stuck not_caught_up behind a page the oracle can't see must not hide forever."""
        with tempfile.TemporaryDirectory() as d:
            c = canary.Canary(d)
            inconclusive = ([], "self-check inconclusive", True)
            for _ in range(canary.SELF_CHECK_INCONCLUSIVE_POINTS - 1):
                self.assertEqual(self.point([], inconclusive, [], c)[0], [])
            self.assertEqual(self.point([], ([], "self-check converged", False), [], c)[0], [])  # resets
            for _ in range(canary.SELF_CHECK_INCONCLUSIVE_POINTS - 1):
                self.assertEqual(self.point([], inconclusive, [], c)[0], [])
            failed = self.point([], inconclusive, [], c)[0]
            self.assertEqual(len(failed), 1)
            self.assertIn("inconclusive at 3 quiet points running", failed[0][0])
            self.assertEqual(c.state["self_check_inconclusive"], 0)  # a hold, once cleared, starts over


if __name__ == "__main__":
    unittest.main()
