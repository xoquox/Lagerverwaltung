"""One-way sellable stock handover. Source connections are always read-only."""

from collections import Counter
from .protocol import json_text, number
from shipping.shop import assert_shop_system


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
        IF mirroring AND (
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


def read_source(config):
    import psycopg2
    from psycopg2.extras import RealDictCursor

    con = psycopg2.connect(**config.stock_source, cursor_factory=RealDictCursor)
    try:
        con.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with con.cursor() as cur:
            assert_shop_system(cur, "shopify")
            cur.execute(
                """SELECT current_database() db, oid, inet_server_addr()::text host,
                inet_server_port() port FROM pg_database WHERE datname=current_database()"""
            )
            identity = json_text(cur.fetchone())
            cur.execute("""SELECT last_pull_at, status,
                EXTRACT(EPOCH FROM clock_timestamp()-last_pull_at) age
                FROM service_runtime_state WHERE service='shopify-sync'""")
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
                """UPDATE woocommerce_stock_mirror SET enabled=TRUE,source_id=%s,location_id=%s,
                checked_at=clock_timestamp(),source_pull_at=%s WHERE id=1""",
                (snapshot["identity"], config.source_location, snapshot["pull_at"]),
            )
            for change in changes:
                change["payload"].update(
                    mirror=True,
                    expires_at=int(snapshot["pull_at"].timestamp())
                    + config.source_max_age,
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
            cur.execute(
                "UPDATE woocommerce_stock_mirror SET enabled=FALSE,promoted_at=clock_timestamp() WHERE id=1"
            )
        self.con.commit()
