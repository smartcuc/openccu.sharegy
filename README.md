# Sharegy OpenCCU WSS Client (OpenCCU / RaspberryMatic / CCU3)

Nativer, abhängigkeitsfreier **Go-Client & OpenCCU-Add-on**, der Messwerte (Homematic IP / Homematic Datenpunkte sowie Systemvariablen) aus **OpenCCU / RaspberryMatic / CCU3** direkt per **WSS (Secure WebSocket über Port 443)** an **Sharegy EMS** sendet – ganz ohne Portweiterleitung, VPN oder lokale Python-Installation.

**Öffentliches Repository & Downloads:** https://github.com/smartcuc/openccu.sharegy/releases

---

## Funktionsumfang
* **Zero-Dependencies Go-Binary (`CGO_ENABLED=0`)**: Läuft direkt auf jedem OpenCCU-/RaspberryMatic-/CCU3-System (`amd64` für OVA/Proxmox/x86_64, `arm64` für Pi 3/4/5 64-Bit, `armv7` für CCU3/Tinkerboard/Pi 32-Bit).
* **Permanenter Outbound-WSS-Stream**: Verbindet sich verschlüsselt (TLS 1.2+/1.3) zu `wss://sharegy.de/ws/energy/<HOME_TOKEN>/?client=openccu&source=openccu&version=1.0.6` inkl. 15s-Heartbeat, 45s-Watchdog und exponentiellem Reconnect-Backoff.
* **1-Klick Auto-Discovery (ReGaHSS)**: Erkennt automatisch HmIP-/HM-Energiezähler, Schalt-Mess-Steckdosen (`HmIP-PSM`, `HmIP-FSM`, `HmIP-FSM16`, `HmIP-ESI`, `HM-ES-TX-WM`, `HmIP-BSM`), Temperatursensoren (`HmIP-WTH`, `HmIP-STHO`) sowie numerische/binäre Systemvariablen.
* **Schnelles Batch-Polling**: Liest alle konfigurierten Datenpunkte in einem einzigen ReGaHSS-Skriptaufruf (standardmäßig alle 5 Sekunden, konfigurierbar 2–300 s).
* **Offline-Puffer (Store & Forward)**: Puffert Messwerte bei Internetausfall persistent als NDJSON-Ringpuffer und sendet sie nach Reconnect automatisch nach.
* **Optionale bidirektionale Steuerung**: Standardmäßig deaktiviert (`bidirectional_enabled: false`). Nur wenn explizit aktiviert **und** der jeweilige Aktor in der Zuordnung als `Writable` freigegeben wurde, schaltet der Client auf Sharegy-Befehle (`Switch.Set`, `Switch.Toggle`, `relay.set`) und meldet den neuen `relay_state` sofort zurück.
* **Eingebettete WebUI (Port `8789`)**: Offline-fähige Weboberfläche (EN/DE) für Token, Auto-Discovery, Zuordnungen, Live-Messwerte und Protokoll – direkt verlinkt aus OpenCCU *Einstellungen → Systemsteuerung → Sharegy WSS* bzw. *Zusatzsoftware*.

---

## Installation als natives OpenCCU-Add-on (`.tar.gz`)

1. Passendes Add-on-Archiv für deine Hardware von den öffentlichen **GitHub Releases** herunterladen:  
   👉 https://github.com/smartcuc/openccu.sharegy/releases
   * **OVA / Proxmox / x86_64:** `sharegy-openccu-1.0.6-amd64.tar.gz`
   * **Raspberry Pi 3/4/5 (64-Bit OpenCCU / RaspberryMatic):** `sharegy-openccu-1.0.6-arm64.tar.gz`
   * **CCU3 / Raspberry Pi 32-Bit / Tinkerboard:** `sharegy-openccu-1.0.6-armv7.tar.gz`
2. In der OpenCCU WebUI öffnen: **Einstellungen → Systemsteuerung → Zusatzsoftware → Datei auswählen → Installieren**.
3. Nach der Installation in der Systemsteuerung auf **Sharegy WSS** klicken (oder direkt `http://<OPENCCU-IP>:8789/` öffnen).
4. Dein **Sharegy Home-Token** (oder die komplette `wss://sharegy.de/ws/energy/<TOKEN>/`-URL aus *Sharegy → Schnittstellen*) einfügen.
5. Auf **Geräte automatisch erkennen** klicken, gewünschte Sensoren/Systemvariablen hinzufügen und **Speichern & Neu verbinden** drücken.

---

## Lokale Tests & Cross-Compile

```bash
go test -v -race ./...
bash scripts/build-addon.sh
```
