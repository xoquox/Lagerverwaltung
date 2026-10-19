# Bestandsspiegel fuer den Shopwechsel

Waehrend der Shopvorbereitung fuehrt die Shopify-Lagerdatenbank die Bestaende.
Der WooCommerce-Sync uebernimmt im Modus `stock-mirror` die verkaufbaren Mengen
eines ausdruecklich gewaehlten Shopify-Standorts. Der neue Woo-Shop bleibt bis
zur Umschaltung fuer Bestellungen geschlossen.

```mermaid
flowchart LR
    S[Shopify] <--> SS[Shopify-Sync]
    SS <--> D1[(Lagerdatenbank 1)]
    M1[Lager-MC 1] <--> D1
    D1 -->|Bestand lesen| WS[Woo-Sync: stock-mirror]
    WS <--> D2[(Lagerdatenbank 2)]
    M2[Lager-MC 2] <--> D2
    WS <--> B[(Woo-Datenbankbruecke)]
    B <--> W[Neuer Woo-Shop]
```

Jeder Shop hat eine eigene Lagerdatenbank und eine eigene Sync-Konfiguration.
Eine parallele Testumgebung besitzt ebenfalls einen eigenen Shop und eine
eigene Lagerdatenbank. Die Lager-MC-Oberflaechen sind fuer die Hintergrunddienste
optional. `--env` waehlt die Konfigurationsdatei einer Worker-Instanz.

## Vorbereitung

1. Den Zielshop mit Produkten und eindeutigen SKUs befuellen. Einfache Produkte
   und jede Variante erhalten eigene Bestandsverwaltung und deaktivierte
   Nachbestellungen. Die SKUs muessen exakt mit den oeffentlichen Artikelnummern
   der Quelle uebereinstimmen.
2. Die WordPress-Datenbankbruecke auf Version 0.3.0 aktualisieren, einmal
   deaktivieren und aktivieren und die
   Schreibfreigabe `define('LAGER_MC_ALLOW_WRITES', true);` setzen.
3. Fuer den neuen Woo-Shop eine eigene Lagerdatenbank und Konfiguration anlegen.
   Die normalen `DB_*`-Werte benennen diese Ziel-Lagerdatenbank; `WOO_DB_*`
   benennt die WordPress-Datenbank. Bestehende Testkonfigurationen bleiben separat.
4. Auf der Shopify-Lagerdatenbank einen lesenden Benutzer mit CONNECT auf die
   Datenbank, USAGE auf das Anwendungsschema und SELECT auf `shop_configuration`,
   `service_runtime_state`, `shop_locations`, `items` und
   `item_location_inventory` bereitstellen. Der Worker setzt seine Verbindung
   zusaetzlich auf schreibgeschuetzte Transaktionen.
5. In der Konfiguration der Zielinstanz ergaenzen:

   ```dotenv
   WOO_SYNC_MODE=stock-mirror
   STOCK_SOURCE_DB_HOST=shopify-lager-db
   STOCK_SOURCE_DB_PORT=5432
   STOCK_SOURCE_DB_NAME=lagerdb_shopify
   STOCK_SOURCE_DB_USER=stock_reader
   STOCK_SOURCE_DB_PASS=
   STOCK_SOURCE_LOCATION_ID=gid://shopify/Location/123456789
   STOCK_SOURCE_MAX_AGE=300
   ```

   Passwort, Quellhost und tatsaechliche Standort-ID eintragen. Der Standort ist
   in `shop_locations` der Quelldatenbank hinterlegt. Fuer TLS kann
   `STOCK_SOURCE_DB_SSLMODE=verify-full` gesetzt werden. Umgebungsvariablen des
   Prozesses haben Vorrang vor der ausgewaehlten Datei.
6. Den Woo-Worker der Zielinstanz anhalten und das Schema aktualisieren:

   ```bash
   .venv/bin/python woocommerce-sync/woocommerce_sync.py migrate --env /etc/lager-mc/woo-production.env
   .venv/bin/python woocommerce-sync/woocommerce_sync.py doctor --env /etc/lager-mc/woo-production.env
   .venv/bin/python woocommerce-sync/woocommerce_sync.py once --env /etc/lager-mc/woo-production.env
   .venv/bin/python woocommerce-sync/woocommerce_sync.py run --env /etc/lager-mc/woo-production.env
   ```

   Fuer den Dauerbetrieb diesen `run`-Aufruf als eigenen Dienst eintragen.
   Die vorhandene Servicevorlage kann mit eigenem Dienstnamen und diesem
   `--env`-Pfad verwendet werden.

## Mengen und Schutzpruefungen

Verkaufbar ist `max(0, menge - committed - unavailable)` aus
`item_location_inventory` am Quellstandort. `reserved` wird durch `unavailable`
beruecksichtigt und deshalb einmal abgezogen. Die Zuordnung erfolgt ueber
`display_sku`; shopinterne Kennungen werden getrennt gehalten.

Die Quelle wird in einer konsistenten, schreibgeschuetzten Transaktion gelesen.
Der letzte erfolgreich abgeschlossene Shopify-Sync muss hoechstens
`STOCK_SOURCE_MAX_AGE` Sekunden zurueckliegen und den Status `ok` haben.
Bei einem laufenden oder fehlgeschlagenen Quellabgleich wartet die Uebertragung.
Bereits uebermittelte Spiegelauftraege haben dieselbe zeitliche Gueltigkeitsgrenze;
WordPress weist abgelaufene Auftraege ab. Beide Rechner benoetigen korrekte Uhrzeiten.

Vor ausgehenden Mengen werden die Woo-Ereignisse abgearbeitet. Schreibauftraege
pruefen den erwarteten Woo-Bestand; Checkout-Reservierungen sperren die Spiegelung
des betroffenen Artikels. Nach einem Konflikt wird mit einem frischen Quellstand
und dem eingelesenen Woo-Bestand erneut abgeglichen. Bestandsauftraege werden
dauerhaft gespeichert und nach Unterbrechungen fortgesetzt.

Fehlende oder doppelte SKUs, fehlende Standortbestaende, extern gefuehrte Artikel,
abweichende Bestandsmodelle und Woo-Auftragsbindungen erscheinen im Spiegelbericht.
Bestehende Zielmengen bleiben bei solchen Zuordnungsfehlern erhalten. Gueltige
Zuordnungen werden weiter verarbeitet. Mengen weiterer Quellstandorte bleiben
getrennt. Fuer externe Artikel ist vor dem Wechsel deren eigene Bestandsfuehrung
zu klaeren.

Nach Aktivierung ist die Ziel-Lagerdatenbank fuer lokale Mengen-, Shopprodukt-
und Versandauftraege gesperrt. Die Sperre liegt in der Datenbank und gilt auch
fuer aeltere Arbeitsplaetze. Lagerplatzpflege und lesende Ansichten bleiben
verfuegbar. Vor Aktivierung muessen lokale Aenderungen und Schreibwarteschlangen
abgearbeitet sein. Die Ziel-Lagerdatenbank zeigt waehrend der Spiegelung die
Woo-Verkaufsmenge; die physische Menge und Shopify-Bindungen stehen in DB 1.

Auftraege und Kunden verbleiben bei ihrem jeweiligen Shop. Der normale
Woo-Import liest Woo-Auftraege ausschliesslich in dessen Lagerdatenbank.
Der Zugriff auf die Shopify-Quelle liest Produktidentitaet, Standort, Bestand
und Syncstatus. Neue Woo-Auftraege mit Bestandsbindungen blockieren die
betroffenen Spiegelartikel und die Freigabe des gesamten Uebergangs.

## Status

Die Lager-MC-Statuszeile zeigt `Bestandsspiegel`; Zuordnungsprobleme erhalten
zusaetzlich `ERR`. `Extras → Sync-Status` zeigt Status und Fehlermeldung.
`doctor` liefert den vollstaendigen Spiegelbericht unter `stock_mirror`.
In PostgreSQL stehen Quelle, Standort, letzter Abgleich und Probleme in
`woocommerce_stock_mirror`. Offene Mengenauftraege stehen mit `origin='mirror'`
in `woocommerce_sync_commands`.

## Umschaltung

1. Shopify-Verkaeufe stoppen und den letzten Shopify-Sync erfolgreich abschliessen.
   Quelle und Ziel waehrend des Abschlusses unveraendert halten.
2. Den Woo-Spiegeldienst anhalten. Mit dessen bisheriger Konfiguration
   `once` ausfuehren, bis WordPress alle Mengenauftraege verarbeitet hat.
3. Den Abschluss starten:

   ```bash
   .venv/bin/python woocommerce-sync/woocommerce_sync.py promote --env /etc/lager-mc/woo-production.env
   ```

   `promote` liest Quelle und Ziel erneut. Die Freigabe erfordert einen frischen
   Abgleich, passende Mengen, vollstaendige Zuordnung und eine leere
   Schreibwarteschlange. Bei noch offenen Mengenauftraegen den Abschluss nach
   Verarbeitung durch WordPress wiederholen.
4. Nach erfolgreicher Freigabe `WOO_SYNC_MODE=read-write` setzen, den Woo-Dienst
   starten und den neuen Shop fuer Bestellungen oeffnen. Die Ziel-Lagerdatenbank
   uebernimmt die Bestandsfuehrung. Der Abschluss verhindert eine erneute
   Aktivierung der Spiegelung mit derselben Lagerdatenbank.

Offene Shopify-Auftraege bleiben in DB 1. Ihre gebundenen Mengen wurden bei der
verkaufbaren Anfangsmenge beruecksichtigt. Versand dieser Auftraege wird weiter
in DB 1 abgewickelt. Freigaben durch Storno, Rueckgaben oder nachtraegliche
Korrekturen in DB 1 muessen nach dem Wechsel in der fuehrenden Woo-Lagerdatenbank
abgeglichen werden. Lagerplaetze und weitere physische Bestandsdaten haben einen
eigenen Uebernahmeprozess.
