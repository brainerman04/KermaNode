# Kerma Task 4 – Testübergabe für Person 3

## Lokaler Nachtest

Im Projektverzeichnis mit Python 3.11 oder neuer und den Abhängigkeiten aus `requirements.txt` starten. Die Tests verwenden lokale TCP-Ports und temporäre Datenbanken. Der Neustarttest startet einen frischen Python-Prozess mit deaktiviertem Bootstrap. Die vollständige PoW-Prüfung bleibt aktiv. Die vorberechneten Blöcke und signierten Transaktionen liegen in `tests/fixtures/task4.json`.

```powershell
python -B -m unittest -v tests.test_task4_integration
python -B -m unittest -v tests.test_object_exchange.ExchangeTests.test_unknown_tip_requested_from_all_handshaken_peers tests.test_object_exchange.ExchangeTests.test_transaction_response_blames_only_tip_announcers tests.test_object_exchange.ExchangeTests.test_chaintip_type_and_pow tests.test_object_exchange.ExchangeTests.test_mempool_messages_are_ignored_after_handshake tests.test_hello.HelloTests.test_getchaintip_with_extra_field_closes_connection tests.test_object_exchange.ExchangeTests.test_outgoing_connection_uses_shared_store
```

## Integrierter Stand

Der gemeinsame Fetch-Koordinator fordert auch unbekannte Parents von den verbundenen Peers an. Der Zwei-Grader-Test für Kapitel 5.1(a) prüft den Timeout, die Antwort UNFINDABLE_OBJECT an den Absender und UNKNOWN_OBJECT an den zweiten Grader beim späteren Abruf. Dieser vormals offene Fall besteht mit dem integrierten Teamstand. Mehrere Ankündiger derselben ID teilen sich eine Objektanforderung. Der Callback nach erfolgreicher Blockspeicherung aktualisiert den lokalen Tip vor dem Gossip.

## Vorbereitung für die Person, die das Archiv abnimmt

- In ein frisches Grading-Verzeichnis entpacken. Compose-Datei im Wurzelverzeichnis und Freiheit von Laufzeitdatenbanken prüfen.
- Dort mit eigenem Compose-Projektnamen und frischem Volume bauen und starten. Während des Builds Abhängigkeiten installieren lassen. Für den Lauf eine Umgebung mit erreichbarem lokalen Port 18018 und gesperrtem Internetzugriff verwenden.
- Über TCP auf Port 18018 die Startfolge `hello`, `getpeers`, `getchaintip` prüfen. Nach eigenem `hello` muss `getchaintip` die Genesis-ID und `getobject` mit dieser ID den Genesis-Block liefern. Den frischen Objektspeicher auf genau einen Eintrag prüfen.
- Die oben genannten Python-Tests starten eigene Nodes. Für die Abnahme des tatsächlichen Images die Grader-Szenarien zusätzlich gegen den laufenden Container ausführen. Dabei Erreichbarkeit während eines erfolglosen Bootstrap-Versuchs und Erhalt des längsten Zweigs nach Containerneustart mit demselben Volume prüfen.
- Zum Abschluss ausschließlich das eigens angelegte Testprojekt und sein Volume abbauen.

```text
tar -xf <submission-file> -C <grading-directory>
cd <grading-directory>
docker-compose -p kerma-task4-check build
docker-compose -p kerma-task4-check up -d
# Hier Containerprüfungen durchführen.
docker-compose -p kerma-task4-check down -v
```
