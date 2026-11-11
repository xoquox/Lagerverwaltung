"""One-way sellable stock handover, including a shared warehouse database."""

from collections import Counter
from .protocol import json_text, number
from shipping.shop import assert_shop_system

# One WordPress cron batch; larger backlogs outlive the source snapshot.
MIRROR_PENDING_LIMIT = 20
MIRROR_MIN_VALIDITY_SECONDS = 120


def migrate(cur):
    cur.execute("""CREATE TABLE IF NOT EXISTS woocommerce_stock_mirror (
        id integer PRIMARY KEY CHECK (id=1), enabled boolean NOT NULL DEFAULT FALSE,
        source_id text, location_id text, checked_at timestamptz,
        source_pull_at timestamptz, report jsonb NOT NULL DEFAULT '{}'::jsonb,
        promoted_at timestamptz)""")
    cur.execute(
        "INSERT INTO woocommerce_stock_mirror(id) VALUES(1) ON CONFLICT DO NOTHING"
    )
    cur.execute(
        "ALTER TABLE woocommerce_sync_commands ADD COLUMN IF NOT EXISTS origin text NOT NULL DEFAULT 'warehouse'"
    )
    # Enforced at the data boundary, including workstations running older code.
    cur.execute("""CREATE OR REPLACE FUNCTION woo_mirror_guard() RETURNS trigger AS $$
    DECLARE mirroring boolean;
    BEGIN
        SELECT enabled INTO mirroring FROM woocommerce_stock_mirror WHERE id=1 FOR SHARE;
        IF mirroring AND (SELECT shop_system FROM shop_configuration WHERE id=1)='woocommerce' AND (
            (TG_TABLE_NAME='items' AND to_jsonb(NEW)->>'shop_variant_id' IS NOT NULL AND (COALESCE((to_jsonb(NEW)->>'dirty')::boolean,FALSE)
                OR COALESCE((to_jsonb(NEW)->>'shop_product_dirty')::boolean,FALSE)))
            OR (TG_TABLE_NAME='item_location_inventory' AND COALESCE((to_jsonb(NEW)->>'dirty')::boolean,FALSE)
                AND EXISTS(SELECT 1 FROM items WHERE sku=to_jsonb(NEW)->>'sku' AND shop_variant_id IS NOT NULL))
            OR (TG_TABLE_NAME='shop_fulfillment_jobs' AND to_jsonb(NEW)->>'status' IN ('pending','processing'))
        ) THEN
            RAISE EXCEPTION 'WooCommerce-Bestandsspiegel aktiv: Mengen, Shopaenderungen und Versand bleiben in der fuehrenden Lagerdatenbank.';
        END IF;
        RETURN NEW;
    END; $$ LANGUAGE plpgsql""")
    for table in ("items", "item_location_inventory", "shop_fulfillment_jobs"):
        cur.execute(f"DROP TRIGGER IF EXISTS woo_mirror_guard ON {table}")
        cur.execute(
            f"CREATE TRIGGER woo_mirror_guard BEFORE INSERT OR UPDATE ON {table} FOR EACH ROW EXECUTE FUNCTION woo_mirror_guard()"
        )


def read_source(config, connection=None):
    import psycopg2
    from psycopg2.extras import RealDictCursor

    con = (
        connection
        if connection is not None
        else psycopg2.connect(**config.stock_source, cursor_factory=RealDictCursor)
    )
    try:
        if connection is None:
            con.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with con.cursor() as cur:
            assert_shop_system(cur, "shopify")
            cur.execute(
                """SELECT current_database() db, oid, inet_server_addr()::text host,
                inet_server_port() port FROM pg_database WHERE datname=current_database()"""
            )
            identity = json_text(cur.fetchone())
            cur.execute(
                """SELECT last_pull_at, status,
                EXTRACT(EPOCH FROM clock_timestamp()-last_pull_at) age
                FROM service_runtime_state WHERE service='shopify-sync'"""
                + (" FOR SHARE" if connection is not None else "")
            )
            runtime = cur.fetchone()
            if (
                not runtime
                or runtime["age"] is None
                or not 0 <= runtime["age"] <= config.source_max_age
                or runtime["status"] != "ok"
            ):
                raise RuntimeError(
                    "Shopify-Quelle veraltet oder im Fehlerzustand; Bestandsuebertragung angehalten."
                )
            cur.execute(
                "SELECT 1 FROM shop_locations WHERE location_id=%s",
                (config.source_location,),
            )
            if not cur.fetchone():
                raise RuntimeError("Quellstandort fehlt in der Shopify-Lagerdatenbank.")
            # The left join retains missing location inventories as visible mapping errors.
            cur.execute(
                """SELECT i.sku, i.display_sku, i.external_fulfillment,
                ili.menge, ili.committed, ili.unavailable
                FROM items i LEFT JOIN item_location_inventory ili
                ON ili.sku=i.sku AND ili.location_id=%s WHERE i.shop_variant_id IS NOT NULL""",
                (config.source_location,),
            )
            return dict(
                identity=identity, pull_at=runtime["last_pull_at"], rows=cur.fetchall()
            )
    finally:
        if connection is None:
            con.close()


def plan_stock(source_rows, targets):
    """Map exact public SKUs; internal provider IDs never match across shops."""
    source_counts = Counter((r.get("display_sku") or "").strip() for r in source_rows)
    target_counts = Counter((r["remote"].get("sku") or "").strip() for r in targets)
    by_sku = {(r.get("display_sku") or "").strip(): r for r in source_rows}
    changes, issues = [], []
    for target in targets:
        remote = target["remote"]
        sku = (remote.get("sku") or "").strip()
        reason = None
        source = by_sku.get(sku)
        if not remote.get("requires_shipping", True):
            continue
        if not sku:
            reason = "SKU fehlt im Zielshop"
        elif target_counts[sku] != 1 or source_counts[sku] > 1:
            reason = "SKU ist nicht eindeutig"
        elif source is None:
            reason = "SKU fehlt in der Quelle"
        elif source.get("external_fulfillment"):
            reason = "Externe Bestandsfuehrung in der Quelle"
        elif source.get("menge") is None:
            reason = "Bestand am Quellstandort fehlt"
        elif not remote["inventory_supported"]:
            reason = "Bestandsverwaltung im Zielshop fehlt"
        elif number(remote["held"]) or target["committed"] or target["manual"]:
            reason = "Woo-Bestand ist durch Auftraege oder Reservierungen gebunden"
        if reason:
            issues.append(dict(sku=sku, product_id=remote["id"], error=reason))
            continue
        quantity = max(
            0,
            number(source["menge"], minimum=-2147483648)
            - number(source["committed"])
            - number(source["unavailable"]),
        )
        if number(remote["stock"]) != quantity:
            changes.append(
                dict(
                    entity_id=target["sku"],
                    sku=sku,
                    payload=dict(
                        product_id=remote["id"],
                        expected_stock=remote["stock"],
                        stock=quantity,
                    ),
                )
            )
    return changes, issues


class Mirror:
    def __init__(self, warehouse):
        self.w = warehouse
        self.con = warehouse.con

    def state(self):
        with self.con.cursor() as cur:
            cur.execute("SELECT * FROM woocommerce_stock_mirror WHERE id=1")
            row = cur.fetchone()
        if row is None:
            raise RuntimeError("Spiegelschema fehlt; Woo-Sync migrate ausfuehren.")
        return row

    def check_mode(self, mode):
        if self.state()["enabled"] and mode != "stock-mirror":
            raise RuntimeError(
                "Bestandsspiegel aktiv. Vor normalem Betrieb den Abschluss mit promote ausfuehren."
            )

    def _clean(self, cur):
        if self.w.shared:
            cur.execute(
                """SELECT EXISTS(SELECT 1 FROM woocommerce_sync_commands
                WHERE status IN ('pending','submitted') AND origin <> 'mirror') blocked"""
            )
            if cur.fetchone()["blocked"]:
                raise RuntimeError(
                    "Offene Woo-Schreibauftraege verhindern den Spiegelbetrieb."
                )
            return
        cur.execute(
            """SELECT EXISTS(SELECT 1 FROM items WHERE shop_variant_id IS NOT NULL AND (dirty OR shop_product_dirty))
            OR EXISTS(SELECT 1 FROM item_location_inventory ili JOIN items i USING(sku) WHERE ili.dirty AND i.shop_variant_id IS NOT NULL)
            OR EXISTS(SELECT 1 FROM shop_fulfillment_jobs WHERE status IN ('pending','processing'))
            OR EXISTS(SELECT 1 FROM woocommerce_sync_commands
                WHERE status IN ('pending','submitted') AND origin <> 'mirror') blocked"""
        )
        if cur.fetchone()["blocked"]:
            raise RuntimeError(
                "Spiegelbetrieb benoetigt eine Ziel-Lagerdatenbank ohne lokale Aenderungen oder offene Schreibauftraege."
            )

    def enqueue(self, config, snapshot):
        with self.con.cursor() as cur:
            cur.execute("SELECT * FROM woocommerce_stock_mirror WHERE id=1 FOR UPDATE")
            state = cur.fetchone()
            if state["promoted_at"]:
                raise RuntimeError(
                    "Diese Lagerdatenbank wurde bereits zur Bestandsfuehrung freigegeben."
                )
            if state["source_id"] and (
                state["source_id"] != snapshot["identity"]
                or state["location_id"] != config.source_location
            ):
                raise RuntimeError(
                    "Bestandsspiegel ist an eine andere Quelldatenbank oder einen anderen Standort gebunden."
                )
            self._clean(cur)
            if self.w.shared:
                self.w.refresh_links(cur)
                cur.execute(
                    """SELECT COALESCE(l.sku,'wc:variant:' || e.entity_id::text) sku,e.payload remote
                    FROM woocommerce_sync_entities e LEFT JOIN shop_item_links l
                    ON l.shop_system='woocommerce' AND l.variant_id='wc:variant:' || e.entity_id::text
                    WHERE e.kind='product' AND e.payload IS NOT NULL"""
                )
            else:
                cur.execute(
                    """SELECT i.sku,e.payload remote FROM items i JOIN woocommerce_sync_entities e
                ON e.kind='product' AND i.shop_variant_id='wc:variant:' || e.entity_id::text
                WHERE e.payload IS NOT NULL"""
                )
            targets = cur.fetchall()
            for target in targets:
                target["committed"] = self.w._committed(cur, target["remote"]["id"])
                target["manual"] = self.w._manual_reserved(cur, target["sku"])
            changes, issues = plan_stock(snapshot["rows"], targets)
            if not targets:
                issues.append(
                    dict(error="Zielshop enthaelt noch keine importierten Produkte")
                )
            cur.execute(
                """SELECT entity_id, MAX(created_at) last_attempt,
                COUNT(*) FILTER (WHERE status IN ('pending','submitted')) pending
                FROM woocommerce_sync_commands WHERE origin='mirror' GROUP BY entity_id"""
            )
            history = cur.fetchall()
            pending_count = sum(row["pending"] for row in history)
            open_entities = {row["entity_id"] for row in history if row["pending"]}
            attempts = {row["entity_id"]: row["last_attempt"] for row in history}
            candidates = [
                change for change in changes if change["entity_id"] not in open_entities
            ]
            # Unattempted/oldest items first: a failing item must not starve the catalogue.
            candidates.sort(
                key=lambda change: (
                    change["entity_id"] in attempts,
                    attempts.get(change["entity_id"]),
                    change["entity_id"],
                )
            )
            expires_at = int(snapshot["pull_at"].timestamp()) + config.source_max_age
            cur.execute("SELECT clock_timestamp() queue_time")
            remaining = expires_at - cur.fetchone()["queue_time"].timestamp()
            slots = max(0, MIRROR_PENDING_LIMIT - pending_count)
            if remaining < min(MIRROR_MIN_VALIDITY_SECONDS, config.source_max_age / 2):
                slots = 0
            cur.execute(
                """UPDATE woocommerce_stock_mirror SET enabled=TRUE,source_id=%s,location_id=%s,
                checked_at=clock_timestamp(),source_pull_at=%s WHERE id=1""",
                (snapshot["identity"], config.source_location, snapshot["pull_at"]),
            )
            for change in candidates[:slots]:
                change["payload"].update(
                    mirror=True,
                    expires_at=expires_at,
                )
                # A new revision allows retry after a CAS conflict using a freshly imported stock.
                cur.execute("SELECT clock_timestamp() revision")
                revision = cur.fetchone()["revision"]
                key = self.w._enqueue(
                    cur, "inventory", change["entity_id"], revision, change["payload"]
                )
                if key:
                    cur.execute(
                        "UPDATE woocommerce_sync_commands SET origin='mirror' WHERE command_id=%s",
                        (key,),
                    )
            cur.execute(
                "SELECT COUNT(*) count FROM woocommerce_sync_commands WHERE origin='mirror' AND status IN ('pending','submitted')"
            )
            pending = cur.fetchone()["count"]
            report = dict(
                matched_targets=len(targets),
                differences=len(changes),
                pending=pending,
                issues=issues,
            )
            cur.execute(
                "UPDATE woocommerce_stock_mirror SET report=%s::jsonb WHERE id=1",
                (json_text(report),),
            )
        self.con.commit()
        return report

    def promote(self, max_age):
        with self.con.cursor() as cur:
            if self.w.shared:
                cur.execute("SELECT pg_advisory_xact_lock(178245902)")
                self.w.assert_database(cur)
                cur.execute(
                    "LOCK TABLE items,item_location_inventory,shop_item_links,shop_orders,shop_fulfillment_jobs IN SHARE ROW EXCLUSIVE MODE"
                )
            cur.execute(
                """SELECT *,EXTRACT(EPOCH FROM clock_timestamp()-checked_at) age,
                EXTRACT(EPOCH FROM clock_timestamp()-source_pull_at) source_age
                FROM woocommerce_stock_mirror WHERE id=1 FOR UPDATE"""
            )
            state = cur.fetchone()
            report = state["report"]
            self._clean(cur)
            cur.execute(
                "SELECT COUNT(*) count FROM woocommerce_sync_commands WHERE status IN ('pending','submitted')"
            )
            pending = cur.fetchone()["count"]
            if (
                not state["enabled"]
                or state["age"] is None
                or not 0 <= state["age"] <= max_age
                or state["source_age"] is None
                or not 0 <= state["source_age"] <= max_age
                or report.get("issues")
                or report.get("differences")
                or pending
            ):
                raise RuntimeError(
                    "Umschaltung gesperrt: frischen vollstaendigen Bestandsabgleich ohne Unterschiede, Zuordnungsfehler oder offene Auftraege abwarten."
                )
            if self.w.shared:
                self._promote_shared(cur, state)
            cur.execute(
                "UPDATE woocommerce_stock_mirror SET enabled=FALSE,promoted_at=clock_timestamp() WHERE id=1"
            )
        self.con.commit()

    def _promote_shared(self, cur, state):
        """Switch the primary provider atomically; retain item keys and order history."""
        cur.execute(
            """SELECT EXISTS(SELECT 1 FROM items WHERE dirty OR shop_product_dirty)
            OR EXISTS(SELECT 1 FROM item_location_inventory WHERE dirty OR committed<>0 OR unavailable<>0 OR reserved<>0)
            OR EXISTS(SELECT 1 FROM shop_fulfillment_jobs WHERE status IN ('pending','processing'))
            OR EXISTS(SELECT 1 FROM shop_orders o JOIN shop_order_items oi USING(order_id)
                WHERE o.source IN ('shopify','custom') AND LOWER(COALESCE(o.fulfillment_status,'unfulfilled'))
                NOT IN ('fulfilled','cancelled','canceled') AND oi.quantity>oi.fulfilled_quantity) blocked"""
        )
        if cur.fetchone()["blocked"]:
            raise RuntimeError(
                "Umschaltung gesperrt: offene Shopify-/Lokalauftraege, Reservierungen und lokale Aenderungen zuerst abschliessen."
            )
        self.w.refresh_links(cur)
        cur.execute(
            """SELECT i.sku FROM items i WHERE i.shop_variant_id IS NOT NULL AND NOT i.external_fulfillment
            AND NOT EXISTS(SELECT 1 FROM shop_item_links l WHERE l.shop_system='woocommerce' AND l.sku=i.sku) LIMIT 1"""
        )
        if cur.fetchone():
            raise RuntimeError(
                "Umschaltung gesperrt: Shopify-Artikel ohne eindeutige Woo-Zuordnung."
            )
        cur.execute(
            """SELECT i.sku,i.display_sku,i.external_fulfillment,ili.menge,ili.committed,ili.unavailable
            FROM items i LEFT JOIN item_location_inventory ili ON ili.sku=i.sku AND ili.location_id=%s
            WHERE i.shop_variant_id IS NOT NULL""",
            (state["location_id"],),
        )
        sources = cur.fetchall()
        cur.execute(
            """SELECT l.sku,e.payload remote FROM shop_item_links l JOIN woocommerce_sync_entities e
            ON l.variant_id='wc:variant:' || e.entity_id::text AND e.kind='product'
            WHERE l.shop_system='woocommerce' AND e.payload IS NOT NULL"""
        )
        targets = cur.fetchall()
        for target in targets:
            target.update(
                committed=self.w._committed(cur, target["remote"]["id"]), manual=0
            )
        changes, issues = plan_stock(sources, targets)
        if changes or issues:
            raise RuntimeError(
                "Umschaltung gesperrt: Bestaende oder Zuordnungen haben sich seit dem Abgleich geaendert."
            )
        cur.execute(
            """INSERT INTO shop_item_links(shop_system,variant_id,sku,product_id,inventory_item_id)
            SELECT 'shopify',shop_variant_id,sku,shop_product_id,shop_inventory_item_id FROM items
            WHERE shop_variant_id IS NOT NULL ON CONFLICT(shop_system,variant_id) DO UPDATE
            SET sku=EXCLUDED.sku,product_id=EXCLUDED.product_id,inventory_item_id=EXCLUDED.inventory_item_id"""
        )
        # Preserve physical stock and storage locations; move only the selected fulfilment location.
        cur.execute(
            "INSERT INTO shop_locations(location_id,name,fulfills_online_orders) VALUES('wc:location:main','WooCommerce',TRUE) ON CONFLICT DO NOTHING"
        )
        cur.execute(
            """UPDATE item_location_inventory ili SET location_id=%s
            WHERE ili.location_id=%s AND EXISTS(SELECT 1 FROM shop_item_links l
                WHERE l.shop_system='woocommerce' AND l.sku=ili.sku)""",
            ("wc:location:main", state["location_id"]),
        )
        cur.execute(
            """UPDATE items SET shop_variant_id=NULL,shop_product_id=NULL,shop_inventory_item_id=NULL,
            sync_status='local',shop_product_sync_action=NULL,shop_product_sync_error=NULL"""
        )
        cur.execute(
            """UPDATE items i SET shop_variant_id=l.variant_id,shop_product_id=l.product_id,
            shop_inventory_item_id=l.inventory_item_id,sync_status='synced'
            FROM shop_item_links l WHERE l.shop_system='woocommerce' AND l.sku=i.sku"""
        )
        cur.execute(
            "UPDATE shop_configuration SET shop_system='woocommerce' WHERE id=1"
        )
        for target in targets:
            if target["sku"]:
                self.w._product(cur, target["remote"])
        self.w._totals(cur)
