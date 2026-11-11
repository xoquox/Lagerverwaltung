"""Both syncs use one disposable warehouse database; all shop calls are stubbed."""

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "woocommerce-sync"))
from woo_sync.config import Config
from woo_sync.mirror import Mirror, read_source
from woo_sync.warehouse import Warehouse, migrate
from tests.test_woocommerce_sync import product, order
from tests import test_shopify_database_integration as shopify_fixture


class SharedShopTests(unittest.TestCase):
    def test_mirror_configuration_uses_the_main_database_by_default(self):
        config = Config.from_env(
            dict(
                WOO_SYNC_MODE="stock-mirror",
                WOO_DB_HOST="woo",
                WOO_DB_NAME="wp",
                WOO_DB_USER="sync",
                STOCK_SOURCE_LOCATION_ID="gid://shopify/Location/123",
            )
        )
        self.assertIsNone(config.stock_source)
        self.assertEqual(config.source_location, "gid://shopify/Location/123")

    def test_test_orders_cannot_buy_a_real_shipping_label(self):
        from tests.test_release_suite import load_lager_mc

        with patch.dict(sys.modules):
            app = load_lager_mc()
        with patch.object(app, "_shipping_carrier_runtime") as runtime:
            with self.assertRaises(RuntimeError):
                app.create_shipping_label(dict(is_test=True), carrier="gls")
        runtime.assert_not_called()
        self.assertFalse(app._order_allows_shop_fulfillment(dict(is_test=True)))


@unittest.skipUnless(
    os.environ.get("LAGER_MC_TEST_DSN"), "LAGER_MC_TEST_DSN not configured"
)
class SharedShopDatabaseTests(unittest.TestCase):
    def setUp(self):
        from psycopg2.extras import RealDictCursor

        self.base = shopify_fixture.ShopifyDatabaseTests()
        self.base.setUp()
        self.addCleanup(self.base.tearDown)
        self.con = self.base.con
        self.sync = self.base.sync
        self.location = self.base.location
        self.con.cursor_factory = RealDictCursor
        with self.con.cursor() as cur:
            migrate(cur, shared=True)
        self.con.commit()
        self.w = Warehouse(self.con, shared=True)
        self.m = Mirror(self.w)
        self.cfg = Config({}, {}, mode="stock-mirror", source_location=self.location)
        self.edit(
            "UPDATE items SET display_sku='SKU42',shop_product_id='9',shop_inventory_item_id='77'"
        )
        self.edit(
            "UPDATE item_location_inventory SET menge=12,committed=3,unavailable=2,available=7,dirty=false,regal='A',fach='1',platz='2'"
        )
        self.edit(
            "INSERT INTO service_runtime_state(service,status,last_pull_at) VALUES('shopify-sync','ok',NOW())"
        )

    def edit(self, sql, args=()):
        with self.con.cursor() as cur:
            cur.execute(sql, args)
        self.con.commit()

    def row(self, sql, args=()):
        with self.con.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchone()

    def enqueue(self):
        return self.m.enqueue(self.cfg, read_source(self.cfg, self.con))

    def acknowledge(self, stock=7, seq=4):
        command = self.w.commands()[0]
        self.w.import_events([product(seq=seq, stock=stock, held=0)])
        self.w.complete(command, dict(status="done", result=dict(event_seq=seq)))

    def catalogue(self, count=45):
        events = [product(stock=0, held=0)]
        with self.con.cursor() as cur:
            for index in range(1, count):
                sku, remote = f"queue-{index:03d}", 10000 + index
                cur.execute(
                    "INSERT INTO items(sku,display_sku,name,shop_variant_id) VALUES(%s,%s,'Queue fixture',%s)",
                    (sku, sku, f"source-{index}"),
                )
                cur.execute(
                    "INSERT INTO item_location_inventory(sku,location_id,menge,committed,unavailable) VALUES(%s,%s,12,3,2)",
                    (sku, self.location),
                )
                event = product(seq=index + 1, id=remote, sku=sku, stock=0, held=0)
                event["entity_id"] = remote
                events.append(event)
        self.con.commit()
        self.w.import_events(events)

    def test_mirror_only_queues_one_wordpress_batch_at_a_time(self):
        self.catalogue()
        report = self.enqueue()
        self.assertEqual(report["differences"], 45)
        self.assertEqual(report["pending"], 20)
        self.enqueue()
        self.assertEqual(len(self.w.commands()), 20)

    def test_large_catalogue_finishes_in_batches_without_duplicate_updates(self):
        self.catalogue()
        self.enqueue()
        seq = 100
        for remaining in (25, 5, 0):
            commands = self.w.commands()
            events = []
            for command in commands:
                seq += 1
                remote = command["payload"]["product_id"]
                sku = "SKU42" if remote == 42 else f"queue-{remote - 10000:03d}"
                event = product(seq=seq, id=remote, sku=sku, stock=7, held=0)
                event["entity_id"] = remote
                events.append(event)
            self.w.import_events(events)
            for command, event in zip(commands, events):
                self.w.complete(
                    command, dict(status="done", result=dict(event_seq=event["seq"]))
                )
            report = self.enqueue()
            self.assertEqual(report["differences"], remaining)
            self.assertEqual(report["pending"], min(20, remaining))
        self.assertEqual(
            self.row(
                "SELECT count(*) n FROM woocommerce_sync_commands WHERE status='done'"
            )["n"],
            45,
        )

    def test_nearly_expired_snapshot_waits_for_fresh_pull(self):
        self.catalogue()
        self.edit(
            "UPDATE service_runtime_state SET last_pull_at=NOW()-INTERVAL '240 seconds'"
        )
        report = self.enqueue()
        self.assertEqual(report["differences"], 45)
        self.assertEqual(report["pending"], 0)
        self.edit("UPDATE service_runtime_state SET last_pull_at=NOW()")
        self.assertEqual(self.enqueue()["pending"], 20)

    def test_expired_legacy_backlog_drains_before_new_batches(self):
        self.catalogue()
        # Simulate the already submitted, oversized outbox from an older worker.
        with self.con.cursor() as cur:
            for index in range(45):
                sku = "stable" if index == 0 else f"queue-{index:03d}"
                remote = 42 if index == 0 else 10000 + index
                key = self.w._enqueue(
                    cur,
                    "inventory",
                    sku,
                    None,
                    dict(
                        product_id=remote,
                        stock=7,
                        expected_stock=0,
                        mirror=True,
                        expires_at=1,
                    ),
                )
                cur.execute(
                    "UPDATE woocommerce_sync_commands SET origin='mirror',status='submitted' WHERE command_id=%s",
                    (key,),
                )
        self.con.commit()
        old = self.w.commands()
        self.assertEqual(self.enqueue()["pending"], 45)
        self.assertEqual(
            {c["command_id"] for c in self.w.commands()}, {c["command_id"] for c in old}
        )
        self.assertTrue(all(c["payload"]["expires_at"] == 1 for c in self.w.commands()))
        for command in old:
            self.w.complete(
                command,
                dict(
                    status="failed",
                    error="Stock mirror snapshot expired; wait for a fresh source sync",
                ),
            )
        self.assertEqual(self.enqueue()["pending"], 20)
        self.assertTrue(all(c["payload"]["expires_at"] > 1 for c in self.w.commands()))

    def test_repeated_failure_does_not_starve_other_items(self):
        self.catalogue()
        self.enqueue()
        failed = self.w.commands()
        for command in failed:
            self.w.complete(command, dict(status="failed", error="Stock conflict"))
        self.enqueue()
        self.assertFalse(
            {c["entity_id"] for c in failed}
            & {c["entity_id"] for c in self.w.commands()}
        )

    def test_pending_command_expiry_is_not_extended(self):
        self.w.import_events([product(stock=0, held=0)])
        self.enqueue()
        self.edit(
            "UPDATE woocommerce_sync_commands SET payload=jsonb_set(payload,'{expires_at}','1'::jsonb)"
        )
        self.enqueue()
        self.assertEqual(len(self.w.commands()), 1)
        self.assertEqual(self.w.commands()[0]["payload"]["expires_at"], 1)

    def test_woo_catalogue_does_not_duplicate_or_overwrite_primary_products_or_stock(
        self,
    ):
        before = self.row("SELECT * FROM items")
        inventory = self.row("SELECT * FROM item_location_inventory")
        self.w.import_events([product(name="Woo name", stock=999, held=0)])
        self.assertEqual(self.row("SELECT * FROM items"), before)
        self.assertEqual(self.row("SELECT * FROM item_location_inventory"), inventory)
        self.assertEqual(self.row("SELECT count(*) n FROM items")["n"], 1)
        self.assertEqual(
            self.row("SELECT sku FROM shop_item_links WHERE shop_system='woocommerce'")[
                "sku"
            ],
            "stable",
        )
        self.assertEqual(self.enqueue()["differences"], 1)
        self.assertEqual(self.w.commands()[0]["payload"]["stock"], 7)
        self.acknowledge()
        self.assertEqual(self.row("SELECT * FROM items"), before)
        self.assertEqual(self.row("SELECT * FROM item_location_inventory"), inventory)
        self.assertFalse(self.enqueue()["differences"])
        # Normal warehouse edits and Shopify export remain available during mirroring.
        self.edit("UPDATE items SET dirty=true")
        self.edit("UPDATE item_location_inventory SET menge=14,dirty=true")
        self.assertEqual(self.enqueue()["differences"], 1)

    def test_test_order_is_visible_with_same_product_but_never_changes_inventory(self):
        before = self.row("SELECT * FROM item_location_inventory")
        self.edit(
            "INSERT INTO shop_orders(order_id,order_name,source) VALUES('gid://shopify/Order/123','#123','shopify')"
        )
        # Orders may arrive before their product snapshot in the same event batch.
        self.w.import_events([order(seq=1), product(seq=2, held=0)])
        self.assertEqual(self.row("SELECT count(*) n FROM shop_orders")["n"], 2)
        self.assertEqual(
            self.row(
                "SELECT source,is_test FROM shop_orders WHERE order_id='wc:order:123'"
            ),
            dict(source="woocommerce", is_test=True),
        )
        self.assertEqual(
            self.row("SELECT sku FROM shop_order_items WHERE order_id='wc:order:123'")[
                "sku"
            ],
            "stable",
        )
        self.assertEqual(self.row("SELECT * FROM item_location_inventory"), before)
        self.assertTrue(self.enqueue()["issues"])
        self.assertFalse(self.w.commands())
        import psycopg2

        with self.assertRaisesRegex(psycopg2.Error, "Test"):
            self.edit(
                "INSERT INTO shop_fulfillment_jobs(order_id,tracking_number,carrier) VALUES('wc:order:123','TEST','GLS')"
            )
        self.con.rollback()
        self.w.import_events([order(seq=3, fulfillment_status="cancelled")])
        self.assertFalse(self.enqueue()["issues"])

    def test_woo_removal_and_catalogue_reconciliation_keep_shopify_items_local_data(
        self,
    ):
        before = self.row("SELECT * FROM items")
        self.w.import_events([product(held=0)])
        self.w.reconcile_products([])
        self.assertEqual(self.row("SELECT * FROM items"), before)
        self.assertEqual(
            self.row(
                "SELECT count(*) n FROM shop_item_links WHERE shop_system='woocommerce'"
            )["n"],
            0,
        )
        self.w.import_events([product(seq=2, held=0)])
        self.w.import_events([dict(seq=3, kind="product", entity_id=42, deleted=1)])
        self.assertEqual(self.row("SELECT * FROM items"), before)
        self.assertEqual(
            self.row("SELECT count(*) n FROM shop_removed_products")["n"], 0
        )

    def test_ambiguous_skus_remain_unmapped_and_never_change_real_stock(self):
        self.edit(
            "INSERT INTO items(sku,display_sku,name,shop_variant_id) VALUES('duplicate','SKU42','Duplicate','other')"
        )
        self.w.import_events([product(held=0)])
        self.assertIsNone(
            self.row("SELECT sku FROM shop_item_links WHERE shop_system='woocommerce'")[
                "sku"
            ]
        )
        self.assertTrue(self.enqueue()["issues"])
        self.assertFalse(self.w.commands())

    def test_late_product_snapshot_maps_already_imported_order(self):
        self.w.import_events([order(seq=1)])
        self.assertEqual(
            self.row("SELECT sku FROM shop_order_items")["sku"], "wc:variant:42"
        )
        self.w.import_events([product(seq=2, held=0)])
        self.assertEqual(self.row("SELECT sku FROM shop_order_items")["sku"], "stable")

    def test_shopify_customer_and_order_refresh_preserves_woo_data(self):
        self.w.import_events([product(held=0), order()])
        customer_before = self.row(
            "SELECT * FROM shop_customers WHERE customer_id='wc:guest:123'"
        )
        source_order = dict(
            id="gid://shopify/Order/123",
            name="#123",
            createdAt="2026-10-19T10:00:00Z",
            displayFulfillmentStatus="UNFULFILLED",
            lineItems=dict(nodes=[]),
        )
        with patch.object(
            self.sync, "db", side_effect=self.base.worker_connection
        ), patch.object(self.sync, "get_all_customers", return_value=[]), patch.object(
            self.sync, "get_all_orders", return_value=[source_order]
        ):
            self.sync.sync_customers()
            self.sync.sync_orders()
        self.assertEqual(
            self.row("SELECT * FROM shop_customers WHERE customer_id='wc:guest:123'"),
            customer_before,
        )
        self.assertEqual(self.row("SELECT count(*) n FROM shop_orders")["n"], 2)
        self.assertTrue(
            self.row("SELECT is_test FROM shop_orders WHERE source='woocommerce'")[
                "is_test"
            ]
        )

    def test_same_tui_shows_both_origins_and_woo_test_positions_at_the_primary_location(
        self,
    ):
        import psycopg2
        from psycopg2.extras import RealDictCursor
        from tests.test_release_suite import load_lager_mc

        with patch.dict(sys.modules):
            app = load_lager_mc()
        self.w.import_events([product(held=0), order()])
        self.edit(
            "INSERT INTO shop_orders(order_id,order_name,source) VALUES('gid://shopify/Order/123','#123','shopify')"
        )

        def connect():
            return psycopg2.connect(
                **self.con.get_dsn_parameters(), cursor_factory=RealDictCursor
            )

        app._set_active_shop_location(self.location, "Primary")
        with patch.object(app, "db", side_effect=connect):
            orders = app.get_orders()
            lines = app.get_order_items("wc:order:123")
        self.assertEqual({r["source"] for r in orders}, {"shopify", "woocommerce"})
        self.assertTrue(
            next(r for r in orders if r["source"] == "woocommerce")["is_test"]
        )
        self.assertEqual(len(lines), 1)
        self.assertEqual((lines[0]["sku"], lines[0]["regal"]), ("stable", "A"))

    def test_primary_shopify_worker_claims_only_its_own_jobs(self):
        from shipping.history import claim_shop_fulfillment_jobs

        self.edit(
            "INSERT INTO shop_orders(order_id,order_name,source) VALUES('gid://shopify/Order/1','#1','shopify')"
        )
        self.edit(
            "INSERT INTO shop_fulfillment_jobs(order_id,tracking_number,carrier) VALUES('gid://shopify/Order/1','REAL','GLS')"
        )
        self.w.import_events([product(held=0), order()])
        from psycopg2.extras import RealDictCursor

        jobs = claim_shop_fulfillment_jobs(
            self.base.worker_connection, cursor_factory=RealDictCursor, source="shopify"
        )
        self.assertEqual([j["order_id"] for j in jobs], ["gid://shopify/Order/1"])

    def prepare_promotion(self):
        self.edit(
            "UPDATE item_location_inventory SET menge=7,committed=0,unavailable=0,reserved=0,available=7"
        )
        self.w.import_events([product(stock=0, held=0)])
        self.enqueue()
        self.acknowledge()
        self.enqueue()

    def test_promotion_preserves_product_keys_stock_locations_and_order_history(self):
        self.edit(
            "INSERT INTO shop_orders(order_id,order_name,source,fulfillment_status) VALUES('gid://shopify/Order/1','#1','shopify','fulfilled')"
        )
        self.prepare_promotion()
        self.m.promote(300)
        self.assertEqual(
            self.row("SELECT shop_system FROM shop_configuration")["shop_system"],
            "woocommerce",
        )
        self.assertEqual(
            self.row("SELECT sku,shop_variant_id FROM items"),
            dict(sku="stable", shop_variant_id="wc:variant:42"),
        )
        self.assertEqual(
            self.row(
                "SELECT menge,regal,fach,platz,location_id FROM item_location_inventory"
            ),
            dict(
                menge=7, regal="A", fach="1", platz="2", location_id="wc:location:main"
            ),
        )
        self.assertEqual(
            self.row("SELECT source FROM shop_orders")["source"], "shopify"
        )
        self.assertEqual(
            self.row(
                "SELECT variant_id FROM shop_item_links WHERE shop_system='shopify'"
            )["variant_id"],
            "11",
        )
        # New Woo orders after promotion participate in normal inventory accounting.
        live = Warehouse(self.con)
        live.import_events([order(seq=5), product(seq=6, stock=5, held=0)])
        self.assertFalse(
            self.row("SELECT is_test FROM shop_orders WHERE source='woocommerce'")[
                "is_test"
            ]
        )
        self.assertEqual(
            self.row("SELECT menge,committed FROM item_location_inventory"),
            dict(menge=7, committed=2),
        )
        from shipping.shop import assert_shop_system

        with self.con.cursor() as cur, self.assertRaises(RuntimeError):
            assert_shop_system(cur, "shopify")
        self.con.rollback()

    def test_promotion_blocks_outstanding_primary_work(self):
        self.prepare_promotion()
        self.edit("UPDATE item_location_inventory SET committed=1")
        with self.assertRaisesRegex(RuntimeError, "Reservierungen"):
            self.m.promote(300)
        self.con.rollback()
        self.assertEqual(
            self.row("SELECT shop_system FROM shop_configuration")["shop_system"],
            "shopify",
        )

    def test_test_orders_retain_their_flag_after_cutover_and_redelivery(self):
        self.w.import_events([order(seq=1, fulfillment_status="cancelled")])
        self.prepare_promotion()
        self.m.promote(300)
        live = Warehouse(self.con)
        live.import_events([order(seq=5, fulfillment_status="cancelled")])
        self.assertTrue(
            self.row("SELECT is_test FROM shop_orders WHERE order_id='wc:order:123'")[
                "is_test"
            ]
        )
        self.assertEqual(
            self.row("SELECT menge,committed FROM item_location_inventory"),
            dict(menge=7, committed=0),
        )

    def test_shared_worker_imports_orders_and_sends_only_stock_to_woo(self):
        from woo_sync.worker import cycle

        bridge = Mock()
        bridge.info.return_value = dict(
            store_id="test-shop",
            capabilities=dict(ready=True, writes_enabled=True, stock_mirror=True),
        )
        bridge.events.return_value = [product(held=0)]
        bridge.backlog.return_value = 0
        bridge.result.return_value = None
        with patch("woo_sync.worker.Bridge", return_value=bridge):
            report = cycle(self.cfg, self.con, Mock())
        self.assertFalse(report["issues"])
        self.assertEqual(self.w.commands()[0]["kind"], "inventory")
        self.assertEqual(self.row("SELECT count(*) n FROM items")["n"], 1)
        bridge.submit.assert_called_once()
