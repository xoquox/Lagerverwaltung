"""Local retention and explicit review of products removed from either shop."""


def _value(row, name, index=0):
    return row[name] if isinstance(row, dict) else row[index]


def ignored_variant_ids(cur, provider):
    cur.execute(
        "SELECT variant_id FROM shop_removed_products WHERE shop_system=%s", (provider,)
    )
    return {_value(row, "variant_id") for row in cur.fetchall()}


def retained_skus(cur):
    cur.execute("SELECT sku FROM shop_removed_products WHERE sku IS NOT NULL")
    return {_value(row, "sku") for row in cur.fetchall()}


def mark_removed(cur, provider, variant_id):
    cur.execute(
        "SELECT sku FROM items WHERE shop_variant_id=%s FOR UPDATE", (variant_id,)
    )
    rows = cur.fetchall()
    recorded_id = (
        "gid://shopify/ProductVariant/" + variant_id
        if provider == "shopify" and variant_id.isdigit()
        else variant_id
    )
    for row in rows:
        sku = _value(row, "sku")
        cur.execute(
            """INSERT INTO shop_removed_products(shop_system,variant_id,sku,name,display_sku)
            SELECT %s,%s,sku,name,display_sku FROM items WHERE sku=%s
            ON CONFLICT(shop_system,variant_id) DO NOTHING""",
            (provider, recorded_id, sku),
        )
        cur.execute(
            """UPDATE items SET shop_product_id=NULL,shop_variant_id=NULL,
            shop_inventory_item_id=NULL,shop_product_status='ARCHIVED',
            shop_product_dirty=FALSE,shop_product_sync_action=NULL,shop_product_sync_error=NULL,
            sync_status='local',dirty=FALSE,updated_at=NOW() WHERE sku=%s""",
            (sku,),
        )
        cur.execute(
            "UPDATE item_location_inventory SET dirty=FALSE,updated_at=NOW() WHERE sku=%s",
            (sku,),
        )
        if provider == "woocommerce":
            cur.execute(
                """UPDATE woocommerce_sync_commands SET status='failed',
                error='Produkt im Shop entfernt; lokal zur Pruefung behalten.',updated_at=NOW()
                WHERE entity_id=%s AND kind IN ('inventory','product_update')
                AND status IN ('pending','submitted')""",
                (sku,),
            )
    return len(rows)


def reconcile_snapshot(cur, provider, seen_ids):
    """Call only after a complete, validated and successful catalog fetch."""
    cur.execute(
        """SELECT shop_variant_id FROM items
        WHERE shop_variant_id IS NOT NULL AND NOT (shop_variant_id=ANY(%s::text[]))""",
        (list(seen_ids),),
    )
    missing = [_value(row, "shop_variant_id") for row in cur.fetchall()]
    return sum(mark_removed(cur, provider, variant_id) for variant_id in missing)


def pending_products(cur):
    cur.execute("""SELECT i.*,r.variant_id,r.shop_system removed_source,r.detected_at
        FROM shop_removed_products r JOIN items i ON i.sku=r.sku
        WHERE r.decision='pending' AND i.shop_variant_id IS NULL
        ORDER BY r.detected_at DESC,i.name,i.sku""")
    return cur.fetchall()


def resolve_products(cur, keys, decision):
    if decision not in {"local", "deleted"}:
        raise ValueError("Unbekannte Entscheidung fuer entfernte Produkte")
    keys = sorted(set(tuple(key) for key in keys))
    if not keys:
        return {"changed": 0, "blocked": []}
    placeholders = ",".join(["(%s,%s)"] * len(keys))
    cur.execute(
        f"""SELECT r.shop_system,r.variant_id,i.sku,i.display_sku,i.name,
        i.committed,i.reserved,i.shop_variant_id
        FROM shop_removed_products r JOIN items i ON i.sku=r.sku
        WHERE (r.shop_system,r.variant_id) IN ({placeholders}) AND r.decision='pending'
        ORDER BY r.shop_system,r.variant_id FOR UPDATE OF i,r""",
        tuple(v for key in keys for v in key),
    )
    rows = cur.fetchall()
    changed, blocked = 0, []
    for row in rows:
        sku = row["sku"]
        if row["shop_variant_id"]:
            blocked.append(row["display_sku"] or sku)
            continue
        if decision == "deleted":
            cur.execute(
                """SELECT EXISTS(SELECT 1 FROM item_location_inventory
                    WHERE sku=%s AND (committed>0 OR reserved>0))
                OR EXISTS(SELECT 1 FROM shop_order_items oi JOIN shop_orders o USING(order_id)
                    WHERE oi.sku=%s AND LOWER(COALESCE(o.fulfillment_status,'unfulfilled')) NOT IN ('fulfilled','cancelled','canceled')
                    AND oi.quantity>COALESCE(oi.fulfilled_quantity,0))
                OR EXISTS(SELECT 1 FROM inventory_lines l JOIN inventory_sessions s USING(session_id)
                    WHERE l.sku=%s AND s.status='active') blocked""",
                (sku, sku, sku),
            )
            has_binding = _value(cur.fetchone(), "blocked")
            if row["committed"] or row["reserved"] or has_binding:
                blocked.append(row["display_sku"] or sku)
                continue
        cur.execute(
            """UPDATE shop_removed_products SET decision=%s,decided_at=NOW()
            WHERE shop_system=%s AND variant_id=%s""",
            (decision, row["shop_system"], row["variant_id"]),
        )
        if decision == "deleted":
            cur.execute("DELETE FROM items WHERE sku=%s", (sku,))
        changed += 1
    return {"changed": changed, "blocked": blocked}
