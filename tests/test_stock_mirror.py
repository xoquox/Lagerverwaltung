"""One-way stock handover; database tests use disposable databases only."""

import dataclasses
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "woocommerce-sync"))
from woo_sync.config import Config
from woo_sync.mirror import Mirror, plan_stock, read_source
from woo_sync.warehouse import Warehouse, migrate
from tests.test_woocommerce_sync import product
from tests import test_shop_database_integration as fixture


def source_row(sku="SKU42", **changes):
    row = dict(
        sku="source-internal",
        display_sku=sku,
        menge=12,
        committed=3,
        unavailable=2,
        external_fulfillment=False,
    )
    row.update(changes)
    return row


def target_row(sku="SKU42", **changes):
    remote = product(stock=0, held=0)["payload"]
    remote.update(sku=sku, **changes)
    return dict(sku="wc:variant:42", remote=remote, committed=0, manual=0)


class StockMirrorTests(unittest.TestCase):
    def test_status_line_identifies_mirror_and_mapping_errors(self):
        from tests.test_release_suite import load_lager_mc

        app = load_lager_mc()
        with patch.dict(app.SETTINGS, {"language": "de"}):
            label = app.format_shop_sync_status_label({"status": "stock-mirror"})
            self.assertIn("Bestandsspiegel", label)
            self.assertNotIn("ERR", label)
            label = app.format_shop_sync_status_label({"status": "mirror-blocked"})
            self.assertIn("Bestandsspiegel", label)
            self.assertIn("ERR", label)

    def test_sellable_quantities_and_exact_sku_identity(self):
        changes, errors = plan_stock([source_row()], [target_row()])
        self.assertFalse(errors)
        self.assertEqual(changes[0]["payload"]["stock"], 7)
        self.assertEqual(changes[0]["entity_id"], "wc:variant:42")
        self.assertEqual(plan_stock([source_row()], [target_row(stock=7)]), ([], []))
        self.assertEqual(plan_stock([source_row(menge=1)], [target_row()]), ([], []))

    def test_ambiguous_missing_and_external_skus_never_overwrite_stock(self):
        cases = [
            ([], [target_row()]),
            ([source_row(), source_row()], [target_row()]),
            ([source_row()], [target_row(), target_row()]),
            ([source_row(external_fulfillment=True)], [target_row()]),
            ([source_row(menge=None)], [target_row()]),
            ([source_row()], [target_row(sku="sku42")]),
            ([source_row("")], [target_row(sku="")]),
            ([source_row()], [target_row(inventory_supported=False)]),
        ]
        for sources, targets in cases:
            with self.subTest(sources=sources, targets=targets):
                changes, issues = plan_stock(sources, targets)
                self.assertFalse(changes)
                self.assertTrue(issues)

    def test_woo_reservations_block_overwriting_available_stock(self):
        for field in ("held", "committed", "manual"):
            target = target_row()
            (target["remote"] if field == "held" else target)[field] = 1
            changes, issues = plan_stock([source_row()], [target])
            self.assertFalse(changes)
            self.assertTrue(issues)

    def test_invalid_quantities_are_rejected_instead_of_truncated(self):
        for field, value in [
            ("menge", "1.2"),
            ("committed", -1),
            ("unavailable", None),
        ]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                plan_stock([source_row(**{field: value})], [target_row()])

    def test_configuration_requires_explicit_source_and_location(self):
        env = dict(
            WOO_SYNC_MODE="stock-mirror",
            WOO_DB_HOST="target",
            WOO_DB_NAME="wp",
            WOO_DB_USER="sync",
        )
        with self.assertRaises(ValueError):
            Config.from_env(env)
        env.update(
            STOCK_SOURCE_DB_HOST="source",
            STOCK_SOURCE_DB_NAME="source",
            STOCK_SOURCE_DB_USER="reader",
            STOCK_SOURCE_LOCATION_ID="loc",
        )
        config = Config.from_env(env)
        self.assertIn(
            "default_transaction_read_only=on", config.stock_source["options"]
        )
        self.assertEqual(config.source_location, "loc")
        self.assertIsNone(
            Config.from_env(dict(env, WOO_SYNC_MODE="read-write")).stock_source
        )

    def test_worker_sends_only_mirror_inventory_after_draining_events(self):
        from woo_sync.worker import cycle

        for backlog in (0, 1):
            warehouse, bridge, mirror = Mock(), Mock(), Mock()
            warehouse.commands.return_value = []
            bridge.info.return_value = dict(
                store_id="target",
                capabilities=dict(ready=True, writes_enabled=True, stock_mirror=True),
            )
            bridge.events.return_value = []
            bridge.backlog.return_value = backlog
            mirror.enqueue.return_value = dict(issues=[], differences=0)
            with patch("woo_sync.worker.Warehouse", return_value=warehouse), patch(
                "woo_sync.worker.Bridge", return_value=bridge
            ), patch("woo_sync.worker.Mirror", return_value=mirror), patch(
                "woo_sync.worker.read_source"
            ) as read, patch(
                "woo_sync.worker.assert_shop_system"
            ):
                cycle(Config({}, {}, mode="stock-mirror"), MagicMock(), Mock())
            warehouse.enqueue_changes.assert_not_called()
            if backlog:
                read.assert_not_called()
            else:
                read.assert_called_once()
                mirror.enqueue.assert_called_once()


@unittest.skipUnless(
    os.environ.get("LAGER_MC_TEST_DSN"), "LAGER_MC_TEST_DSN not configured"
)
class StockMirrorDatabaseTests(unittest.TestCase):
    def setUp(self):
        from psycopg2.extras import RealDictCursor

        self.source = fixture.ShopDatabaseIntegrationTests()
        self.source.setUp()
        self.addCleanup(self.source.tearDown)
        self.source.migrate("shopify")
        self.target = fixture.ShopDatabaseIntegrationTests()
        self.target.setUp()
        self.addCleanup(self.target.tearDown)
        self.target.migrate("woocommerce")
        self.source.con.cursor_factory = RealDictCursor
        self.target.con.cursor_factory = RealDictCursor
        with self.target.con.cursor() as cur:
            migrate(cur)
        self.target.con.commit()
        self.w = Warehouse(self.target.con)
        self.m = Mirror(self.w)
        self.w.import_events([product(stock=0, held=0)])
        self.cfg = Config(
            {},
            {},
            mode="stock-mirror",
            stock_source=self.source.con.get_dsn_parameters(),
            source_location="loc",
        )
        self.edit(
            self.source.con,
            "INSERT INTO shop_locations(location_id,name) VALUES('loc','Source')",
        )
        self.edit(
            self.source.con,
            "INSERT INTO items(sku,display_sku,name,shop_variant_id) VALUES('internal','SKU42','Source','gid://shopify/ProductVariant/42')",
        )
        self.edit(
            self.source.con,
            "INSERT INTO item_location_inventory(sku,location_id,menge,committed,unavailable) VALUES('internal','loc',12,3,2)",
        )
        self.edit(
            self.source.con,
            "INSERT INTO service_runtime_state(service,status,last_pull_at) VALUES('shopify-sync','ok',now())",
        )

    def edit(self, con, sql, args=()):
        with con.cursor() as cur:
            cur.execute(sql, args)
        con.commit()

    def row(self, con, sql):
        with con.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()

    def enqueue(self):
        return self.m.enqueue(self.cfg, read_source(self.cfg))

    def acknowledge(self, stock=7, seq=2):
        command = self.w.commands()[0]
        self.w.import_events([product(seq=seq, stock=stock, held=0)])
        self.w.complete(command, dict(status="done", result=dict(event_seq=seq)))

    def test_exact_stock_no_orders_and_idempotent_queue(self):
        self.edit(
            self.source.con,
            "INSERT INTO shop_orders(order_id,order_name,source) VALUES('old-order','#old','shopify')",
        )
        before = self.row(
            self.source.con,
            "SELECT menge,committed,unavailable FROM item_location_inventory",
        )
        self.assertEqual(self.enqueue()["differences"], 1)
        command = self.w.commands()[0]
        self.assertEqual(command["payload"]["stock"], 7)
        self.assertTrue(command["payload"]["mirror"])
        self.assertEqual(command["origin"], "mirror")
        self.enqueue()
        self.assertEqual(len(self.w.commands()), 1)
        self.assertEqual(
            self.row(self.target.con, "SELECT count(*) n FROM shop_orders")["n"], 0
        )
        self.assertEqual(
            self.row(
                self.source.con,
                "SELECT menge,committed,unavailable FROM item_location_inventory",
            ),
            before,
        )
        self.acknowledge()
        self.assertEqual(self.enqueue()["differences"], 0)
        self.assertFalse(self.w.commands())

    def test_stale_source_and_wrong_location_stop_transfers(self):
        for sql in [
            "UPDATE service_runtime_state SET last_pull_at=now()-interval '1 hour'",
            "UPDATE service_runtime_state SET last_pull_at=now(),status='error'",
            "UPDATE service_runtime_state SET last_pull_at=now(),status='running'",
        ]:
            self.edit(self.source.con, sql)
            with self.assertRaises(RuntimeError):
                read_source(self.cfg)
        self.edit(self.source.con, "UPDATE service_runtime_state SET status='ok'")
        with self.assertRaisesRegex(RuntimeError, "Quellstandort"):
            read_source(dataclasses.replace(self.cfg, source_location="missing"))
        self.assertFalse(self.w.commands())

    def test_source_transaction_is_read_only(self):
        import psycopg2

        real_connect = psycopg2.connect
        connections = []

        def connect(**kwargs):
            con = real_connect(**kwargs)
            connections.append(con)
            return con

        with patch("psycopg2.connect", side_effect=connect):
            read_source(self.cfg)
        self.assertTrue(connections[0].readonly)
        self.assertTrue(connections[0].closed)

    def test_guard_and_explicit_promotion(self):
        import psycopg2

        self.enqueue()
        for sql in [
            "UPDATE items SET menge=999,dirty=true",
            "UPDATE item_location_inventory SET menge=999,dirty=true",
            "UPDATE items SET shop_product_dirty=true",
        ]:
            with self.assertRaisesRegex(psycopg2.Error, "Bestandsspiegel"):
                self.edit(self.target.con, sql)
            self.target.con.rollback()
        with self.assertRaises(RuntimeError):
            self.m.check_mode("read-write")
        self.target.con.rollback()
        with self.assertRaises(RuntimeError):
            self.m.promote(300)
        self.target.con.rollback()
        self.acknowledge()
        self.enqueue()
        self.edit(self.target.con, "UPDATE woocommerce_stock_mirror SET source_pull_at=now()-interval '1 hour'")
        with self.assertRaises(RuntimeError):
            self.m.promote(300)
        self.target.con.rollback()
        self.enqueue()
        self.m.promote(300)
        self.assertFalse(self.m.state()["enabled"])
        self.edit(
            self.target.con, "UPDATE item_location_inventory SET menge=9,dirty=true"
        )
        with self.assertRaisesRegex(RuntimeError, "freigegeben"):
            self.enqueue()
        self.target.con.rollback()

    def test_missing_sku_does_not_zero_the_target_or_allow_promotion(self):
        self.edit(self.source.con, "UPDATE items SET display_sku='UNRELATED'")
        self.assertTrue(self.enqueue()["issues"])
        self.assertFalse(self.w.commands())
        with self.assertRaises(RuntimeError):
            self.m.promote(300)
        self.target.con.rollback()

    def test_conflicts_retry_using_fresh_stock_and_source(self):
        self.enqueue()
        self.w.complete(
            self.w.commands()[0], dict(status="failed", error="Stock conflict")
        )
        self.w.import_events([product(seq=2, stock=4, held=0)])
        self.edit(self.source.con, "UPDATE item_location_inventory SET menge=10")
        self.enqueue()
        payload = self.w.commands()[0]["payload"]
        self.assertEqual((payload["expected_stock"], payload["stock"]), (4, 5))
        self.acknowledge(stock=5, seq=3)
        self.assertEqual(self.enqueue()["differences"], 0)

    def test_source_binding_and_existing_changes_are_protected(self):
        self.edit(self.target.con, "UPDATE item_location_inventory SET dirty=true")
        with self.assertRaisesRegex(RuntimeError, "lokale Aenderungen"):
            self.enqueue()
        self.target.con.rollback()
        self.assertFalse(self.m.state()["enabled"])
        self.edit(self.target.con, "UPDATE item_location_inventory SET dirty=false")
        self.enqueue()
        snapshot = read_source(self.cfg)
        snapshot["identity"] = "another database"
        with self.assertRaisesRegex(RuntimeError, "gebunden"):
            self.m.enqueue(self.cfg, snapshot)
        self.target.con.rollback()
