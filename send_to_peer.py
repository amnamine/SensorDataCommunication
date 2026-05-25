"""
Envoi local data.jsonl via Kafka (localhost uniquement).
Rapport : send_report_localhost.txt
"""
from __future__ import annotations

import json
import os
import socket
import sys
import time
from datetime import datetime
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

from iot.config import KAFKA_BOOTSTRAP, KAFKA_HOST, KAFKA_PORT, TOPIC
from iot.sensor_data import SensorData

PROJECT_ROOT = Path(__file__).resolve().parent
DATA_FILE = PROJECT_ROOT / "data.jsonl"
LOG_FILE = PROJECT_ROOT / "send_report_localhost.txt"
RETRY_DELAY_SEC = 3


class TeeLogger:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.write_text("", encoding="utf-8")

    def log(self, msg: str) -> None:
        line = f"[{datetime.now().isoformat(timespec='seconds')}] {msg}"
        try:
            print(line)
        except UnicodeEncodeError:
            print(line.encode("ascii", errors="replace").decode("ascii"))
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line + os.linesep)


def port_open(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def load_lines(path: Path) -> list[str]:
    lines = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not lines:
        raise ValueError(f"Fichier vide : {path}")
    return lines


def send_with_retry(lines: list[str], logger: TeeLogger) -> None:
    attempt = 0
    while True:
        attempt += 1
        producer = None
        try:
            logger.log(f"Tentative #{attempt} — {KAFKA_BOOTSTRAP}, topic {TOPIC}")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: v.encode("utf-8"),
                acks="all",
                request_timeout_ms=30000,
            )
            sent = 0
            for line in lines:
                raw = json.loads(line)
                data = SensorData(
                    capteurId=raw["capteurId"],
                    timestamp=raw["timestamp"],
                    occupee=raw["occupee"],
                    temperature=raw["temperature"],
                )
                payload = {
                    "capteurId": data.capteurId,
                    "timestamp": data.timestamp,
                    "occupee": data.occupee,
                    "temperature": data.temperature,
                }
                json_str = json.dumps(payload, separators=(",", ":"))
                future = producer.send(TOPIC, key=data.capteurId, value=json_str)
                future.get(timeout=30)
                sent += 1
                logger.log(f"Publie ({sent}/{len(lines)}) localhost : {json_str}")
            producer.flush()
            logger.log(f"SUCCES : {sent} messages sur '{TOPIC}' (localhost)")
            return
        except (KafkaError, OSError, Exception) as e:
            logger.log(f"ECHEC #{attempt} : {type(e).__name__}: {e}")
            logger.log(f"Retry dans {RETRY_DELAY_SEC}s...")
            time.sleep(RETRY_DELAY_SEC)
        finally:
            if producer is not None:
                try:
                    producer.close()
                except Exception:
                    pass


def main() -> None:
    logger = TeeLogger(LOG_FILE)
    logger.log("=== ENVOI LOCALHOST ===")
    logger.log(f"Donnees : {DATA_FILE}")
    logger.log(f"Broker : {KAFKA_BOOTSTRAP}")

    if not DATA_FILE.is_file():
        logger.log(f"ERREUR : {DATA_FILE} introuvable")
        sys.exit(1)

    lines = load_lines(DATA_FILE)
    logger.log(f"Lignes a envoyer : {len(lines)}")
    logger.log(
        f"Kafka {KAFKA_HOST}:{KAFKA_PORT} : "
        f"{'ouvert' if port_open(KAFKA_HOST, KAFKA_PORT) else 'ferme'}"
    )

    send_with_retry(lines, logger)
    logger.log(f"=== FIN — rapport : {LOG_FILE.name} ===")


if __name__ == "__main__":
    main()
