# IoT Kafka Python — Parking Sensors (Localhost)

A complete **IoT data pipeline** project written in **Python** that simulates **parking lot sensors** sending telemetry through **Apache Kafka**. The application reads sensor records from a **JSON Lines** file (`data.jsonl`), publishes them to a Kafka topic, and consumes them on the **same machine** using **localhost** only.

This README explains **everything**: purpose, architecture, every file, data format, Kafka setup, how to run the GUI and CLI tools, reports, troubleshooting, and how the project evolved.

---

## Table of contents

1. [Project overview](#1-project-overview)
2. [What problem does this solve?](#2-what-problem-does-this-solve)
3. [Architecture](#3-architecture)
4. [Technology stack](#4-technology-stack)
5. [Data model](#5-data-model)
6. [Project structure (every file explained)](#6-project-structure-every-file-explained)
7. [Prerequisites](#7-prerequisites)
8. [Installation](#8-installation)
9. [Kafka broker setup (Windows)](#9-kafka-broker-setup-windows)
10. [Configuration](#10-configuration)
11. [How to run the project](#11-how-to-run-the-project)
12. [Graphical interface (Tkinter)](#12-graphical-interface-tkinter)
13. [Command-line tools](#13-command-line-tools)
14. [End-to-end message flow](#14-end-to-end-message-flow)
15. [Output files and reports](#15-output-files-and-reports)
16. [Real-time analysis (consumer)](#16-real-time-analysis-consumer)
17. [Error handling and retries](#17-error-handling-and-retries)
18. [Troubleshooting](#18-troubleshooting)
19. [Project history (2 PCs → localhost)](#19-project-history-2-pcs--localhost)
20. [License and credits](#20-license-and-credits)

---

## 1. Project overview

This project demonstrates a typical **IoT + messaging** pattern:

| Role | What it does in this project |
|------|------------------------------|
| **Data source** | `data.jsonl` — one JSON object per line (parking sensor readings) |
| **Producer** | Reads lines, validates them, sends each message to Kafka topic `parking-sensors` |
| **Broker** | Apache Kafka on `localhost:9092` |
| **Consumer** | Subscribes to the topic, displays messages, saves them to `data.json`, computes simple stats |
| **GUI** | Tkinter app with **two panels**: sent messages (left) and received messages (right) |

**Current mode:** **100% localhost** — one PC acts as **sender and receiver**. No remote IP, no LAN scan required for normal use.

---

## 2. What problem does this solve?

Parking systems often have many **sensors** (occupancy, temperature) that must be:

- Collected in near real time
- Decoupled from applications (so many apps can read the same stream)
- Stored or analyzed later

**Kafka** is a distributed event streaming platform. Even on a single machine, it lets you practice:

- **Publish/subscribe** messaging
- **Durable topics** (messages kept until retention expires)
- **Consumer groups** (who read what, and from which offset)

This project is educational: it shows how sensor JSON can flow from a file → Kafka → consumer → local storage, with a visual interface.

---

## 3. Architecture

### High-level diagram

```mermaid
flowchart LR
    subgraph PC["Your PC (localhost)"]
        JSONL["data.jsonl"]
        GUI["gui_sender.py\n(Tkinter)"]
        PROD["sensor_producer.py"]
        KAFKA["Kafka Broker\nlocalhost:9092"]
        CONS["sensor_consumer.py\n/ GUI receiver"]
        OUT["data.json"]
        JSONL --> GUI
        JSONL --> PROD
        GUI -->|publish| KAFKA
        PROD -->|publish| KAFKA
        KAFKA -->|subscribe| CONS
        KAFKA -->|subscribe| GUI
        CONS --> OUT
        GUI --> OUT
    end
```

### Components

```
┌─────────────────┐     publish      ┌──────────────────┐     subscribe    ┌─────────────────┐
│  Producer / GUI │  ──────────────► │  Kafka Topic     │  ──────────────► │  Consumer / GUI │
│  (sender)       │   parking-sensors │  localhost:9092  │                  │  (receiver)     │
└─────────────────┘                  └──────────────────┘                  └─────────────────┘
        ▲                                                                          │
        │                                                                          ▼
   data.jsonl                                                                 data.json
```

- **Topic name:** `parking-sensors` (defined in `iot/config.py`)
- **Bootstrap servers:** `localhost:9092`
- **Consumer group:** `parking-local-group`

---

## 4. Technology stack

| Technology | Version / notes |
|------------|-----------------|
| **Python** | 3.10+ recommended (tested with 3.12) |
| **kafka-python** | Pure Python Kafka client (`pip install kafka-python`) |
| **Apache Kafka** | KRaft mode broker on port **9092** |
| **Tkinter** | Built into Python — GUI, no extra install |
| **JSON / JSONL** | Data interchange format |

**Dependencies** (`requirements.txt`):

```
kafka-python>=2.0.2
```

---

## 5. Data model

### `SensorData` class (`iot/sensor_data.py`)

Each sensor reading is represented by:

| Field | Type | Description |
|-------|------|-------------|
| `capteurId` | `str` | Sensor ID, e.g. `"PARK-1"`, `"PARK-40"` |
| `timestamp` | `int` | Unix timestamp in **milliseconds** |
| `occupee` | `bool` | `true` = parking space occupied, `false` = free |
| `temperature` | `float` | Temperature in °C (simulated) |

### `data.jsonl` format

- **JSON Lines**: one complete JSON object per line, no comma between lines
- Example line:

```json
{"capteurId":"PARK-1","timestamp":1779655721871,"occupee":true,"temperature":24.29}
```

The project ships with **32 lines** in `data.jsonl` (sensors PARK-1 through PARK-31, plus PARK-40).

### Kafka message format

- **Key:** `capteurId` (string, UTF-8) — useful for partitioning by sensor
- **Value:** compact JSON string (same fields as above)
- **Topic:** `parking-sensors`

---

## 6. Project structure (every file explained)

```
iot-kafka-python/
│
├── README.md                 ← This documentation
├── requirements.txt          ← Python dependencies
├── main.py                   ← Entry point: launches the Tkinter GUI
├── gui_sender.py             ← Full GUI: local send + receive (two panels)
├── data.jsonl                ← Source data (sensor readings to send)
├── data.json                 ← Created at runtime: received messages (append)
│
├── iot/
│   ├── config.py             ← Central config: localhost, topic, consumer group
│   ├── sensor_data.py        ← SensorData model class
│   ├── sensor_producer.py    ← CLI producer: reads data.jsonl → Kafka
│   └── sensor_consumer.py    ← CLI consumer: Kafka → console + data.json
│
├── run_orchestrator.py       ← Script: send all lines + consume + run_report_localhost.txt
├── send_to_peer.py           ← Script: local send only + send_report_localhost.txt (legacy name)
│
├── run_report.txt            ← Old report (multi-PC / scan runs, if generated)
├── run_report_localhost.txt  ← Report from run_orchestrator (localhost)
├── send_report_localhost.txt ← Report from send_to_peer (localhost)
├── send_report_172_20_10_1.txt ← Old report (LAN send to another PC, historical)
│
└── example/
    └── main.py               ← Unrelated demo ("Hello" loop), not part of Kafka flow
```

### File-by-file details

#### `iot/config.py`

Single source of truth for localhost settings:

```python
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_HOST = "127.0.0.1"
KAFKA_PORT = 9092
TOPIC = "parking-sensors"
CONSUMER_GROUP = "parking-local-group"
```

All modules import from here so you only change settings in **one place**.

#### `iot/sensor_producer.py`

- Reads `data.jsonl` (or path passed as CLI argument)
- Creates `KafkaProducer` with `acks="all"` (wait for broker acknowledgment)
- Sends each line to `parking-sensors`
- Prints progress: `[localhost] Message envoye (n/total)`

#### `iot/sensor_consumer.py`

- Creates `KafkaConsumer` on `parking-sensors`
- Polls every 1 second
- Parses JSON, updates counters (messages, alerts, occupied/free spaces)
- Appends each raw JSON line to `data.json`
- Runs until you stop it (Ctrl+C)

#### `gui_sender.py`

- **Class `LocalKafkaApp`**: main Tkinter window
- **Left panel:** sent / loaded messages (green tint)
- **Right panel:** received messages (blue tint)
- **Auto-starts** the consumer thread shortly after launch
- **Send button:** publishes entire file with retry on failure
- **Saves** received lines to `data.json`

#### `main.py`

Thin launcher:

```python
from gui_sender import main
```

Use when you prefer `python main.py` over `python gui_sender.py`.

#### `run_orchestrator.py`

Non-GUI automation:

1. Checks Kafka port on `127.0.0.1:9092`
2. Sends all `data.jsonl` lines (retry until success)
3. Consumes from topic for ~15 seconds
4. Writes log to `run_report_localhost.txt`

#### `send_to_peer.py`

Originally named for sending to another PC; **now localhost-only**. Same send logic with retries; log file `send_report_localhost.txt`.

#### `example/main.py`

Simple Python demo, **not** connected to Kafka. Safe to ignore for this project.

---

## 7. Prerequisites

Before running anything:

1. **Python 3.10+** installed and on your `PATH`
2. **Apache Kafka** broker running locally on port **9092**
3. **Network**: nothing external required — only `localhost`

Verify Python:

```powershell
python --version
pip --version
```

Verify Kafka port (PowerShell):

```powershell
Test-NetConnection -ComputerName localhost -Port 9092
```

Or:

```powershell
python -c "import socket; s=socket.create_connection(('127.0.0.1',9092),2); print('Kafka port open'); s.close()"
```

---

## 8. Installation

### Step 1 — Clone or open the project folder

```powershell
cd "d:\AMINE2\COURS FAC\travaux\javaaprojj\iot-kafka-python"
```

(Adjust path to where your copy lives.)

### Step 2 — Install Python dependencies

```powershell
pip install -r requirements.txt
```

This installs **kafka-python** (and its dependencies).

### Step 3 — Optional virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

---

## 9. Kafka broker setup (Windows)

This project assumes a **local Kafka** installation. During development, Kafka was run from a local install (example path):

```
D:\Apps\KAFKAAA\kafka\
```

### Start Kafka (example)

From the Kafka directory, with Java on `PATH`:

```powershell
cd D:\Apps\KAFKAAA\kafka
# Example — adjust to your install:
& "D:\Apps\jdk-21-temurin\bin\java.exe" -Xmx1G -Xms1G `
  -Dlog4j2.configurationFile=file:D:/Apps/KAFKAAA/kafka/config/log4j2.yaml `
  -cp "libs\*" kafka.Kafka config/server.properties
```

Keep this terminal open while using the project.

### Critical setting: `advertised.listeners`

In `config/server.properties`, for **localhost-only** clients use:

```properties
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
```

**Why this matters:** After connecting to `localhost:9092`, the client asks the broker for metadata. If `advertised.listeners` points to an old LAN IP (e.g. `172.20.10.3` or `10.x.x.x`), producers/consumers will try that unreachable address and fail with `KafkaTimeoutError` or `NoBrokersAvailable`.

**After changing `server.properties`, restart Kafka.**

### Create the topic (optional)

Kafka often auto-creates topics on first produce. To create explicitly:

```powershell
# From Kafka bin folder, if you have kafka-topics.sh / .bat
kafka-topics.bat --create --topic parking-sensors --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Quick Kafka health check

```powershell
python -c "from kafka import KafkaProducer; p=KafkaProducer(bootstrap_servers='localhost:9092'); f=p.send('parking-sensors', value=b'test'); f.get(timeout=15); print('OK'); p.close()"
```

If you see `OK`, the broker and topic path work.

---

## 10. Configuration

All runtime constants are in **`iot/config.py`**:

| Constant | Default | Meaning |
|----------|---------|---------|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Producer/consumer connection string |
| `KAFKA_HOST` | `127.0.0.1` | Used for port checks in scripts |
| `KAFKA_PORT` | `9092` | Broker port |
| `TOPIC` | `parking-sensors` | Topic name |
| `CONSUMER_GROUP` | `parking-local-group` | Consumer group ID |

To change the topic or port, edit `iot/config.py` and restart your apps (and align Kafka `server.properties` if needed).

**Environment variable (optional):** Some older scripts respected `KAFKA_BOOTSTRAP_SERVERS`; the current code uses `iot/config.py` as the primary source. The GUI and updated modules do **not** require setting env vars.

---

## 11. How to run the project

### Recommended order

1. **Start Kafka** (port 9092 listening)
2. **Start the GUI** (or consumer + producer separately)
3. **Load** `data.jsonl` → **Send** → watch **receive** panel

### Option A — Graphical interface (recommended)

```powershell
python main.py
```

or:

```powershell
python gui_sender.py
```

### Option B — CLI producer + consumer (two terminals)

**Terminal 1 — consumer (start first):**

```powershell
cd "d:\AMINE2\COURS FAC\travaux\javaaprojj\iot-kafka-python"
python -m iot.sensor_consumer
```

**Terminal 2 — producer:**

```powershell
cd "d:\AMINE2\COURS FAC\travaux\javaaprojj\iot-kafka-python"
python -m iot.sensor_producer
```

Optional: pass a custom file:

```powershell
python -m iot.sensor_producer path\to\other.jsonl
```

Stop the consumer with **Ctrl+C**.

### Option C — Automated orchestrator (log file)

```powershell
python run_orchestrator.py
```

Read the report: `run_report_localhost.txt`

### Option D — Send-only script with report

```powershell
python send_to_peer.py
```

Read the report: `send_report_localhost.txt`

---

## 12. Graphical interface (Tkinter)

### Window layout

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  Broker: localhost:9092  |  Topic: parking-sensors  |  One PC send+receive │
├─────────────────────────────────────────────────────────────────────────────┤
│  [ data.jsonl path........................ ] [ Parcourir... ]                 │
│  [ Charger ] [ Envoyer (localhost) ] [ Demarrer reception ] [ Arreter ] ...  │
├──────────────────────────────┬──────────────────────────────────────────────┤
│  FENETRE ENVOI               │  FENETRE RECEPTION                            │
│  (messages published)        │  (messages consumed on this PC)               │
│                              │                                              │
│  green-tinted log            │  blue-tinted log                             │
├──────────────────────────────┴──────────────────────────────────────────────┤
│  Envoyes: N    Recus: M                         Status: ...                 │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Buttons

| Button | Action |
|--------|--------|
| **Charger le fichier** | Reads `data.jsonl` and lists all lines in the **send** panel (preview, no Kafka) |
| **Envoyer (localhost)** | Publishes every line to Kafka; retries on failure; updates send panel per message |
| **Démarrer réception** | Starts background consumer thread (also auto-started at launch) |
| **Arrêter réception** | Stops the consumer thread |
| **Effacer les fenêtres** | Clears both panels and resets counters |
| **Parcourir…** | Pick another `.jsonl` file |

### Typical session

1. Launch `python main.py`
2. Wait for status *"Ecoute localhost:9092…"* in the receive panel header
3. Click **Charger le fichier** — verify 32 lines in left panel
4. Click **Envoyer (localhost)** — left panel shows each published message
5. Right panel shows the same messages as they are **consumed locally**
6. Open `data.json` — all received lines appended

---

## 13. Command-line tools

### Producer (`iot/sensor_producer.py`)

| Behavior | Detail |
|----------|--------|
| Input | `data.jsonl` (default) or CLI path |
| Output | Kafka topic `parking-sensors` |
| Serialization | Key = `capteurId`, Value = JSON string |
| Reliability | `acks="all"` |

### Consumer (`iot/sensor_consumer.py`)

| Behavior | Detail |
|----------|--------|
| Subscription | Topic `parking-sensors`, group `parking-local-group` |
| Offset | `earliest` — reads from beginning if no committed offset |
| Persistence | Appends to `data.json` |
| Analytics | Counts messages, temperature alerts (>30°C), occupied vs free |

---

## 14. End-to-end message flow

1. **Load** a line from `data.jsonl`:
   ```json
   {"capteurId":"PARK-8","timestamp":1779655737498,"occupee":true,"temperature":32.37}
   ```

2. **Producer** builds `SensorData`, serializes to compact JSON.

3. **Kafka** stores the record in topic `parking-sensors` (partition 0 with single partition setup).

4. **Consumer** polls the topic, deserializes JSON, prints and saves.

5. **GUI** mirrors steps 2–4 in threads, pushing text to Tkinter via a thread-safe queue.

### Threading in the GUI

- **Main thread:** Tkinter UI only
- **Send thread:** `KafkaProducer` blocking calls + retries
- **Consumer thread:** `KafkaConsumer.poll()` loop
- **Queue:** `(event_type, message)` tuples processed every 100 ms on main thread

---

## 15. Output files and reports

| File | Created by | Content |
|------|------------|---------|
| `data.json` | Consumer / GUI | One JSON line per received message (append mode) |
| `run_report_localhost.txt` | `run_orchestrator.py` | Timestamped log: port check, each send, each receive, summary |
| `send_report_localhost.txt` | `send_to_peer.py` | Send-only log with retries |
| `run_report.txt` | Older `run_orchestrator` (network scan era) | Historical |
| `send_report_172_20_10_1.txt` | Old LAN send to `172.20.10.1` | Historical |

Reports use lines like:

```
[2026-05-25T14:18:28] Envoye (1/32) localhost : {"capteurId":"PARK-40",...}
[2026-05-25T14:18:28] SUCCES : 32 messages publies sur 'parking-sensors'
```

---

## 16. Real-time analysis (consumer)

When the consumer processes a message:

1. Parse JSON into `SensorData`
2. Save raw line to `data.json`
3. Increment **total messages**
4. If `temperature > 30` → increment **alertes** and print `ALERTE`
5. If `occupee` → increment **places occupées**, else **places libres**
6. Print summary block

Example console output:

```
[localhost] Message recu : {"capteurId":"PARK-8",...}
ALERTE : temperature elevee = 32.372813615909166
----- ANALYSE TEMPS REEL (local) -----
Total messages recus : 9
Total alertes temperature : 2
Total places occupees : 6
Total places libres : 3
--------------------------------------
```

---

## 17. Error handling and retries

| Component | Behavior |
|-----------|----------|
| **GUI send** | On `KafkaError` / network error: log attempt, wait 3 s, retry until success |
| **run_orchestrator** | Same retry loop for full batch |
| **send_to_peer** | Same retry loop |
| **Consumer** | Malformed JSON: print error, continue |
| **File I/O** | `data.json` write errors logged, consumer continues |

Producer uses **`future.get(timeout=30)`** per message to detect send failures immediately.

---

## 18. Troubleshooting

### `NoBrokersAvailable` or `KafkaTimeoutError: Failed to update metadata`

| Cause | Fix |
|-------|-----|
| Kafka not running | Start broker; confirm port 9092 |
| Wrong `advertised.listeners` | Set to `localhost:9092`, restart Kafka |
| Firewall blocking | Allow Java/Kafka on localhost |

### GUI send works but receive panel empty

| Cause | Fix |
|-------|-----|
| Consumer not started | Click **Démarrer réception** |
| Consumer started **after** send with `auto_offset_reset=latest` | Use **earliest** (already set in GUI) or send again after listener is active |
| Different consumer group already committed offset | Clear consumer group offsets or use new group name in `config.py` |

### `UnicodeEncodeError` in Windows console

Old scripts used Unicode arrows in `print()`. Current GUI uses ASCII-safe log text. Reports are UTF-8 files — open in VS Code / Notepad++.

### `ModuleNotFoundError: No module named 'iot'`

Run commands from the **project root** directory:

```powershell
cd "path\to\iot-kafka-python"
python -m iot.sensor_producer
```

### Empty `data.jsonl`

Producer and GUI will warn or exit. Ensure the file has one JSON object per non-empty line.

### Duplicate messages in `data.json`

Consumer **appends** every received message. Delete or rename `data.json` before a fresh test if you want a clean file.

---

## 19. Project history (2 PCs → localhost)

The project was developed in stages:

1. **Initial version** — CLI producer/consumer, `data.jsonl`, Kafka on localhost.
2. **Two-PC LAN mode** — Network scan, send to peer `172.20.10.1`, broker advertised on LAN IP `172.20.10.3`, reports `send_report_172_20_10_1.txt`.
3. **Tkinter sender GUI** — Visual send/receive panels; first version targeted remote peer IP.
4. **Localhost-only refactor** — `iot/config.py`, all modules use `localhost:9092`, GUI is sender+receiver on one machine, orchestrator scripts simplified, Kafka `advertised.listeners` reset to `localhost`.

**Current production path:** GUI or `python -m iot.sensor_producer` + `sensor_consumer` with local Kafka.

---

## 20. License and credits

Educational project for university coursework (**Java / IoT / Kafka** integration).

- **Apache Kafka** — Apache License 2.0  
- **kafka-python** — Open source Kafka client for Python  

---

## Quick reference card

```powershell
# 1. Install
pip install -r requirements.txt

# 2. Start Kafka (your install) — keep running

# 3. GUI (best experience)
python main.py

# 4. Or CLI
python -m iot.sensor_consumer    # terminal 1
python -m iot.sensor_producer    # terminal 2

# 5. Automated log
python run_orchestrator.py
```

| Setting | Value |
|---------|-------|
| Broker | `localhost:9092` |
| Topic | `parking-sensors` |
| Source file | `data.jsonl` |
| Received file | `data.json` |
| Config file | `iot/config.py` |

---

*For questions or extensions (SSL, multiple topics, Docker Compose for Kafka), extend `iot/config.py` and duplicate the producer/consumer pattern.*
