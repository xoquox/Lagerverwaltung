"""Shop removal review uses disposable PostgreSQL databases and fake shop calls."""

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
import curses

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "woocommerce-sync"))
from tests import test_shop_database_integration as fixture
from tests.test_woocommerce_sync import product
from woo_sync.warehouse import Warehouse, migrate


@unittest.skipUnless(
    os.environ.get("LAGER_MC_TEST_DSN"), "LAGER_MC_TEST_DSN not configured"
)
class RemovedProductDatabaseTests(unittest.TestCase):
    def setUp(self):
        from psycopg2.extras import RealDictCursor

        self.base = fixture.ShopDatabaseIntegrationTests()
        self.base.setUp()
        self.addCleanup(self.base.tearDown)
        self.base.migrate("woocommerce")
        self.con = self.base.con
        self.con.cursor_factory = RealDictCursor
        with self.con.cursor() as cur:
            migrate(cur)
        self.con.commit()
        self.w = Warehouse(self.con)
        self.w.import_events([product(stock=8, held=0)])

    def row(self, query):
        with self.con.cursor() as cur:
            cur.execute(query)
            return cur.fetchone()

    def edit(self, query, params=()):
        with self.con.cursor() as cur:
            cur.execute(query, params)
        self.con.commit()

    def remove(self):
        self.w.import_events([dict(seq=2, kind="product", entity_id=42, deleted=1)])

    def resolve(self, decision):
        from shipping.removed_products import resolve_products

        with self.con.cursor() as cur:
            result = resolve_products(cur, [("woocommerce", "wc:variant:42")], decision)
        self.con.commit()
        return result

    def test_shop_deletion_becomes_local_and_preserves_quantity(self):
        self.w.import_events([dict(seq=2, kind="product", entity_id=42, deleted=1)])
        item = self.row("SELECT * FROM items")
        self.assertEqual(item["sync_status"], "local")
        self.assertIsNone(item["shop_variant_id"])
        self.assertIsNone(item["shop_inventory_item_id"])
        self.assertEqual(item["menge"], 8)

    def test_permanent_local_retention_ignores_late_events_and_allows_local_stock_edits(
        self,
    ):
        self.remove()
        self.assertEqual(self.resolve("local")["changed"], 1)
        self.edit("UPDATE item_location_inventory SET menge=19,available=19,dirty=true")
        self.w.import_events([product(seq=3, stock=99, held=0)])
        item = self.row("SELECT * FROM items")
        self.assertEqual(item["menge"], 19)
        self.assertEqual(item["sync_status"], "local")
        self.w.enqueue_changes({})
        self.assertFalse(self.w.commands())
        self.assertEqual(
            self.row("SELECT decision FROM shop_removed_products")["decision"], "local"
        )

    def test_permanent_delete_preserves_history_and_prevents_reimport(self):
        self.edit(
            "INSERT INTO shop_orders(order_id,order_name,fulfillment_status,source) VALUES('old','#old','fulfilled','woocommerce')"
        )
        self.edit(
            "INSERT INTO shop_order_items(order_id,line_index,sku,title,quantity,fulfilled_quantity) VALUES('old',1,'wc:variant:42','Historical title',1,1)"
        )
        self.remove()
        self.assertEqual(self.resolve("deleted")["changed"], 1)
        self.assertEqual(self.row("SELECT count(*) n FROM items")["n"], 0)
        self.assertEqual(
            self.row("SELECT count(*) n FROM item_location_inventory")["n"], 0
        )
        self.assertEqual(
            self.row("SELECT title FROM shop_order_items")["title"], "Historical title"
        )
        self.assertIsNone(self.row("SELECT sku FROM shop_removed_products")["sku"])
        self.w.import_events([product(seq=3, stock=99, held=0)])
        self.assertEqual(self.row("SELECT count(*) n FROM items")["n"], 0)

    def test_open_orders_block_deletion_but_not_local_retention(self):
        self.edit(
            "INSERT INTO shop_orders(order_id,order_name,fulfillment_status,source) VALUES('open','#open','unfulfilled','woocommerce')"
        )
        self.edit(
            "INSERT INTO shop_order_items(order_id,line_index,sku,title,quantity) VALUES('open',1,'wc:variant:42','Open',1)"
        )
        self.remove()
        self.assertEqual(self.resolve("deleted")["blocked"], ["SKU42"])
        self.assertEqual(self.resolve("local")["changed"], 1)
        self.assertEqual(self.row("SELECT count(*) n FROM shop_order_items")["n"], 1)

    def test_missing_from_authoritative_woo_catalogue_detaches_old_items(self):
        self.w.reconcile_products([])
        self.assertEqual(
            self.row("SELECT sync_status FROM items")["sync_status"], "local"
        )
        self.assertEqual(
            self.row("SELECT count(*) n FROM shop_removed_products")["n"], 1
        )

    def test_bulk_decision_keeps_bound_item_and_deletes_other_item(self):
        from shipping.removed_products import resolve_products

        other = product(seq=2, id=43, sku="OTHER", held=0)
        other["entity_id"] = 43
        self.w.import_events([other])
        self.edit(
            "UPDATE item_location_inventory SET committed=1 WHERE sku='wc:variant:42'"
        )
        self.w.import_events(
            [
                dict(seq=3, kind="product", entity_id=42, deleted=1),
                dict(seq=4, kind="product", entity_id=43, deleted=1),
            ]
        )
        with self.con.cursor() as cur:
            result = resolve_products(
                cur,
                [("woocommerce", "wc:variant:42"), ("woocommerce", "wc:variant:43")],
                "deleted",
            )
        self.con.commit()
        self.assertEqual(result, {"changed": 1, "blocked": ["SKU42"]})
        self.assertEqual(self.row("SELECT count(*) n FROM items")["n"], 1)

    def test_local_edits_of_removed_items_are_allowed_in_stock_mirror_mode(self):
        self.remove()
        self.edit("UPDATE woocommerce_stock_mirror SET enabled=true WHERE id=1")
        self.edit("UPDATE item_location_inventory SET menge=17,dirty=true")
        self.w._inventory(self.con.cursor())
        self.assertEqual(self.row("SELECT menge FROM items")["menge"], 17)


@unittest.skipUnless(
    os.environ.get("LAGER_MC_TEST_DSN"), "LAGER_MC_TEST_DSN not configured"
)
class ShopifyRemovalDatabaseTests(unittest.TestCase):
    def setUp(self):
        from tests import test_shopify_database_integration as source_fixture

        self.base = source_fixture.ShopifyDatabaseTests()
        self.base.setUp()
        self.addCleanup(self.base.tearDown)
        self.con = self.base.con
        self.sync = self.base.sync
        import psycopg2

        self.connection = lambda: psycopg2.connect(**self.con.get_dsn_parameters())

    def row(self, query):
        with self.con.cursor() as cur:
            cur.execute(query)
            return cur.fetchone()

    def sync_catalogue(self, variants):
        with patch.object(self.sync, "db", side_effect=self.connection), patch.object(
            self.sync, "get_all_product_variants", return_value=variants
        ):
            self.sync.sync_products()

    def test_complete_empty_catalogue_marks_deleted_and_keeps_stock(self):
        self.sync_catalogue([])
        self.assertEqual(
            self.row("SELECT sync_status,menge,shop_variant_id FROM items"),
            ("local", 10, None),
        )
        self.assertEqual(
            self.row("SELECT decision FROM shop_removed_products"), ("pending",)
        )

    def test_failed_or_invalid_catalogue_does_not_mark_any_products(self):
        with patch.object(
            self.sync,
            "get_all_product_variants",
            side_effect=RuntimeError("page failed"),
        ):
            with self.assertRaises(RuntimeError):
                self.sync.sync_products()
        for variants in [[{}], [{"id": "same"}, {"id": "same"}]]:
            with self.assertRaises(RuntimeError):
                self.sync_catalogue(variants)
        self.assertEqual(self.row("SELECT shop_variant_id FROM items"), ("11",))
        self.assertEqual(self.row("SELECT count(*) FROM shop_removed_products"), (0,))

    def test_incomplete_pagination_is_rejected(self):
        page = {
            "productVariants": {
                "nodes": [{"id": "one"}],
                "pageInfo": {"hasNextPage": True, "endCursor": None},
            }
        }
        with patch.object(
            self.sync, "graphql_request", return_value=page
        ), patch.object(self.sync, "db") as connect:
            with self.assertRaises(RuntimeError):
                self.sync.get_all_product_variants()
            connect.assert_not_called()
        page['productVariants']['pageInfo']['endCursor']='loop'
        with patch.object(self.sync,'graphql_request',return_value=page),patch.object(self.sync.time,'sleep'):
            with self.assertRaises(RuntimeError):
                self.sync.get_all_product_variants()

    def test_local_retention_survives_same_id_and_different_product_with_same_storage_sku(
        self,
    ):
        from shipping.removed_products import resolve_products

        self.sync_catalogue([])
        with self.con.cursor() as cur:
            # RealDictCursor is used by the review interface.
            from psycopg2.extras import RealDictCursor

            with self.con.cursor(cursor_factory=RealDictCursor) as review:
                resolve_products(
                    review, [("shopify", "gid://shopify/ProductVariant/11")], "local"
                )
        self.con.commit()
        original = dict(
            id="gid://shopify/ProductVariant/11",
            sku="SKU",
            product={"id": "gid://shopify/Product/9", "title": "Old"},
            inventoryItem={"id": "gid://shopify/InventoryItem/77"},
        )
        self.sync_catalogue([original])
        self.assertEqual(self.row("SELECT sync_status,menge FROM items"), ("local", 10))
        new = dict(
            id="gid://shopify/ProductVariant/22",
            sku="stable",
            price="1",
            inventoryQuantity=1,
            product={
                "id": "gid://shopify/Product/22",
                "title": "New",
                "status": "ACTIVE",
            },
            inventoryItem={"id": "gid://shopify/InventoryItem/99"},
        )
        self.sync_catalogue([new])
        self.assertEqual(
            self.row("SELECT sync_status,menge FROM items WHERE sku='stable'"),
            ("local", 10),
        )
        self.assertEqual(
            self.row(
                "SELECT shop_variant_id FROM items WHERE sku='__shopify_variant__22'"
            ),
            ("gid://shopify/ProductVariant/22",),
        )
        with self.con.cursor() as cur:
            self.assertEqual(
                self.sync._sku_for_shop_line(cur, "stable", new["id"]),
                "__shopify_variant__22",
            )


class RemovedProductsUITests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from tests.test_release_suite import load_lager_mc

        with patch.dict(sys.modules):
            cls.app = load_lager_mc()

    def run_dialog(self, keys, rows, confirm=True):
        from tests.test_ui_menu import FakeWindow

        screen = FakeWindow([])
        window = FakeWindow(keys)
        with patch("curses.color_pair", side_effect=lambda x: x), patch.object(
            self.app, "_new_dialog_window", return_value=window
        ), patch.object(
            self.app, "get_removed_products", return_value=rows
        ), patch.object(
            self.app, "confirm_box", return_value=confirm
        ), patch.object(
            self.app, "menu_info_dialog"
        ), patch.object(
            self.app,
            "run_background_action_dialog",
            side_effect=lambda stdscr, title, action: action(),
        ), patch.object(
            self.app,
            "resolve_removed_products",
            return_value={"changed": len(rows), "blocked": []},
        ) as resolve:
            self.app.removed_products_dialog(screen)
        return resolve, window

    def rows(self):
        return [
            dict(
                removed_source="shopify",
                variant_id="gid://shopify/ProductVariant/" + str(i),
                sku=str(i),
                display_sku=str(i),
                name="Teil " + str(i),
                menge=i,
                detected_at="2026-10-18",
            )
            for i in range(3)
        ]

    def test_select_all_and_keep_local(self):
        rows = self.rows()
        resolve, _ = self.run_dialog(["a", curses.KEY_F6, curses.KEY_F9], rows)
        self.assertEqual(resolve.call_args.args[1], "local")
        self.assertEqual(len(resolve.call_args.args[0]), 3)

    def test_multiple_selection_and_permanent_delete(self):
        resolve, _ = self.run_dialog(
            [" ", curses.KEY_DOWN, " ", curses.KEY_F5, curses.KEY_F9], self.rows()
        )
        self.assertEqual(resolve.call_args.args[1], "deleted")
        self.assertEqual(len(resolve.call_args.args[0]), 2)

    def test_cancel_delete_does_not_write(self):
        resolve, _ = self.run_dialog(
            ["a", curses.KEY_F5, curses.KEY_F9], self.rows(), False
        )
        resolve.assert_not_called()

    def test_confirmation_accepts_escape_and_defaults_to_no_for_delete(self):
        from tests.test_ui_menu import FakeWindow
        screen=FakeWindow([])
        for key in ('\x1b',curses.KEY_F9,'\n'):
            with patch('curses.color_pair',side_effect=lambda x:x),patch('curses.flushinp'),patch.object(self.app,'draw_shadow'),patch.object(self.app,'_new_dialog_window',return_value=FakeWindow([key])):
                self.assertFalse(self.app.confirm_box(screen,'Delete','Delete items?',default_yes=False))

    def test_empty_list_and_select_all_toggle_do_not_write(self):
        for rows, keys in [
            ([], ["a", curses.KEY_F5, curses.KEY_F9]),
            (self.rows(), ["a", "a", curses.KEY_F5, curses.KEY_F9]),
        ]:
            resolve, _ = self.run_dialog(keys, rows)
            resolve.assert_not_called()
