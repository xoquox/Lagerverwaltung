# Bestandsspiegel fuer den Shopwechsel

Shopify und WooCommerce verwenden beim Uebergang eine gemeinsame Lagerdatenbank
und eine Lager-MC-Oberflaeche. Shopify fuehrt waehrend der Vorbereitung die Artikel
und Bestaende. Der WooCommerce-Sync uebertraegt im Modus `stock-mirror` die
verkaufbaren Mengen an den neuen Shop.

```mermaid
flowchart LR
    S[Shopify] <--> SS[Shopify-Sync]
    SS <--> DB[(Gemeinsame Lagerdatenbank)]
    MC[Lager-MC] <--> DB
    DB <--> WS[Woo-Sync: stock-mirror]
    WS <--> B[(Woo-Datenbankbruecke)]
    B <--> W[WooCommerce]
```

Beide Sync-Dienste laufen parallel. Lager-MC kommuniziert ausschliesslich mit
PostgreSQL; der Woo-Sync greift auf die Brueckentabellen der Woo-Datenbank zu.
Eine zusaetzliche Testinstallation besitzt eine eigene Lagerdatenbank und eigene
Shopverbindungen.

## Einrichtung

1. Lager-MC und den Shopify-Sync aktualisieren. Die gemeinsame Lagerdatenbank
   mit `python scripts/run_db_migrations.py` migrieren. Das fuehrende Shopsystem
   bleibt `shopify`.
2. WooCommerce mit Produkten und eindeutigen SKUs befuellen. Jede verkaufbare
   Variante erhaelt eine eigene Bestandsverwaltung und deaktivierte Nachbestellungen.
   Die SKUs stimmen exakt mit den oeffentlichen Artikelnummern in Lager-MC ueberein.
3. Die WordPress-Datenbankbruecke 0.3.0 aktivieren und die Schreibfreigabe
   `define('LAGER_MC_ALLOW_WRITES', true);` setzen. Nach einem Plugin-Update einmal
   deaktivieren und aktivieren. Datenbankrechte stehen in der
   [WooCommerce-Sync-Anleitung](woocommerce-sync.md).
4. Im Woo-Sync dieselben `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER` und `DB_PASS`
   wie fuer Lager-MC und den Shopify-Sync eintragen. `WOO_DB_*` benennt die
   WordPress-Datenbank des neuen Shops. Den Spiegelmodus und den Shopify-Standort
   ergaenzen:

   ```dotenv
   WOO_SYNC_MODE=stock-mirror
   STOCK_SOURCE_LOCATION_ID=gid://shopify/Location/123456789
   STOCK_SOURCE_MAX_AGE=300
   ```

   Die tatsaechliche Standort-ID steht in `shop_locations` der gemeinsamen
   Datenbank. `STOCK_SOURCE_DB_*` bleibt fuer diesen Betrieb ungesetzt.
   Umgebungsvariablen des Dienstes haben Vorrang vor seiner Konfigurationsdatei.
5. Das Woo-Sync-Schema in derselben Datenbank einrichten und den Dienst pruefen:

   ```bash
   .venv/bin/python woocommerce-sync/woocommerce_sync.py migrate --env /etc/lager-mc/woo-mirror.env
   .venv/bin/python woocommerce-sync/woocommerce_sync.py doctor --env /etc/lager-mc/woo-mirror.env
   .venv/bin/python woocommerce-sync/woocommerce_sync.py once --env /etc/lager-mc/woo-mirror.env
   .venv/bin/python woocommerce-sync/woocommerce_sync.py run --env /etc/lager-mc/woo-mirror.env
   ```

   Der `run`-Aufruf kann als eigener Dienst laufen. Der Shopify-Sync arbeitet
   waehrenddessen mit seiner vorhandenen Konfiguration weiter. Eine Lager-MC-
   Oberflaeche genuegt; die Hintergrunddienste laufen auch bei geschlossener TUI.

## Artikel und Mengen

Die Zuordnung erfolgt anhand eindeutiger, exakt gleicher SKUs. Shopify- und
Woo-Kennungen werden getrennt gespeichert. Woo-Snapshots ergaenzen die
Shopzuordnung; Artikeltexte, Lagerplaetze und physische Bestaende stammen im
Spiegelbetrieb aus dem fuehrenden Shopify-/Lager-MC-Ablauf. Neue Woo-Produkte
mit fehlender Zuordnung erscheinen im Spiegelbericht.

Die Zielmenge ist `max(0, menge - committed - unavailable)` am ausgewaehlten
Shopify-Standort. `reserved` ist durch `unavailable` beruecksichtigt. Der letzte
erfolgreich abgeschlossene Shopify-Sync muss den Status `ok` haben und hoechstens
`STOCK_SOURCE_MAX_AGE` Sekunden zurueckliegen. Waehrend eines laufenden,
fehlgeschlagenen oder veralteten Quellabgleichs wartet der Spiegel.

Vor ausgehenden Mengen verarbeitet der Woo-Sync seine eingehenden Ereignisse.
Jeder Schreibauftrag prueft den erwarteten Woo-Bestand und seine zeitliche
Gueltigkeit. Die Warteschlange wird auf hoechstens 20 offene Spiegelauftraege
aufgefuellt; die WordPress-Bruecke verarbeitet bis zu 20 Auftraege pro Cronlauf.
Bei `STOCK_SOURCE_MAX_AGE=300` werden neue Mengenauftraege mit mindestens
120 Sekunden Restgueltigkeit eingereiht. Andernfalls wartet die Einreihung auf
einen frischeren Shopify-Abgleich. Artikel ohne bisherigen Versuch und danach
die Artikel mit den aeltesten Versuchen werden zuerst verarbeitet. Bereits
eingereihte Auftraege behalten ihre urspruengliche Ablaufzeit. Abgelaufene
Auftraege werden als Fehler protokolliert und mit einem frischen Quellstand
neu berechnet.

Fehlende oder doppelte SKUs, externe Bestandsfuehrung, fehlende
Standortmengen und nicht unterstuetzte Woo-Bestandsmodelle erscheinen als
Zuordnungsprobleme. Gueltige Artikel werden weiter gespiegelt.

Die normale Mengen- und Artikelpflege in Lager-MC bleibt waehrenddessen auf
Shopify gerichtet. Loeschungen im Woo-Zielshop entfernen dessen zusaetzliche
Zuordnung und erhalten den zentralen Lagerartikel. Die Loescherkennung des
fuehrenden Shops bleibt unter `Ansicht → Im Shop geloeschte Produkte` verfuegbar.

## Bestellungen im Spiegelbetrieb

Die Auftragsuebersicht zeigt beide Herkuenfte in derselben Oberflaeche:
`[S]` fuer Shopify, `[W]` fuer WooCommerce und `[L]` fuer lokale Auftraege.
Woo-Bestellungen aus dem Spiegelbetrieb erhalten `[W:T]` und den Hinweis
`Woo-Testbestellung: ohne Lagerbuchung`. Ihre Positionen zeigen die zugeordneten
Lagerartikel und Lagerplaetze. Auch nach der Umschaltung behalten diese
Bestellungen ihre Testkennzeichnung.

Woo-Testbestellungen werden ausschliesslich in die gemeinsame Lagerdatenbank
eingelesen. Der Shopify-Sync verarbeitet seine eigenen Versandauftraege.
Testbestellungen beeinflussen die realen Lagerbestaende und Shopify-Auftraege
nicht. Fuer Versandtests stehen Test- und freie Labels zur Verfuegung;
Versandrueckmeldungen fuer diese Auftraege sind auf Datenbankebene gesperrt.

Ein Woo-Checkout kann im Woo-Shop selbst Bestand reduzieren oder reservieren.
Der Spiegel meldet solche Bindungen fuer die betroffenen Artikel und pausiert
deren Mengenuebertragung. Nach Storno und Freigabe des Woo-Bestands wird der
Abgleich fortgesetzt. Der neue Woo-Shop bleibt bis zur Umschaltung fuer den
regulaeren Verkauf geschlossen.

## Status

`Extras → Sync-Status` zeigt die Statusdaten beider Sync-Dienste.
Der Woo-Sync verwendet `stock-mirror`, bei Zuordnungsproblemen `mirror-blocked`.
`doctor` liefert den Bericht unter `stock_mirror` mit Zeitpunkt, Unterschieden,
offenen Schreibauftraegen und Problemen. Die Daten stehen in
`woocommerce_stock_mirror`; Woo-Auftraege stehen in `woocommerce_sync_commands`.

## Umschaltung auf WooCommerce

1. Shopify-Verkaeufe stoppen. Offene Shopify- und lokale Lagerauftraege,
   Reservierungen und ausstehende Lageraenderungen abschliessen. Woo-Testbestellungen
   stornieren und deren Bestandsfreigabe abwarten. Der letzte Shopify-Sync muss
   erfolgreich abgeschlossen sein.
2. Shopify- und Woo-Dienste anhalten. Mit der Woo-Spiegelkonfiguration `once`
   ausfuehren, bis WordPress alle Mengenauftraege verarbeitet hat. Alle zu
   uebernehmenden, intern gefuehrten Shopify-Artikel brauchen eine eindeutige
   Woo-Zuordnung.
3. Den Abschluss ausfuehren:

   ```bash
   .venv/bin/python woocommerce-sync/woocommerce_sync.py promote --env /etc/lager-mc/woo-mirror.env
   ```

   Der Abschluss prueft den frischen Bestandsabgleich, Zuordnungen, Reservierungen
   und offene Schreibauftraege erneut. Anschliessend wechselt das fuehrende
   Shopsystem atomar zu WooCommerce. Artikelkennungen, physische Mengen,
   Lagerplatzangaben und Bestellhistorie bleiben erhalten. Der ausgewaehlte
   Standortbestand wird dem Woo-Standort zugeordnet. Weitere Standortbestaende
   bleiben separat erhalten.
4. `WOO_SYNC_MODE=read-write` setzen. In Lager-MC das Shopsystem auf `woocommerce`
   und den aktiven Standort auf `WooCommerce` stellen; die Datenbank bleibt dieselbe.
   Lager-MC neu starten und den Woo-Sync starten. Shopify-Auftraege bleiben lesbar;
   die Versandrueckmeldung ist auf das fuehrende Shopsystem begrenzt.
5. Den Woo-Shop fuer Bestellungen oeffnen. Neue Woo-Auftraege werden als regulaere
   Auftraege verarbeitet. Der Shopify-Sync bleibt angehalten; seine Datenbankpruefung
   verhindert einen erneuten Bestandsimport nach der Umschaltung.
