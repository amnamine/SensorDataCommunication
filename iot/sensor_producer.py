import json
import sys
from pathlib import Path

from kafka import KafkaProducer

from iot.config import KAFKA_BOOTSTRAP, TOPIC
from iot.sensor_data import SensorData


def main() -> None:
    json_file = Path(sys.argv[1] if len(sys.argv) > 1 else "data.jsonl")

    if not json_file.is_file():
        raise ValueError(f"Fichier JSON introuvable : {json_file.resolve()}")

    lines = [
        line.strip()
        for line in json_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    if not lines:
        raise ValueError(f"Le fichier JSON est vide : {json_file}")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
    )

    try:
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
            future.get()
            sent += 1
            print(f"[localhost] Message envoye ({sent}/{len(lines)}) : {json_str}")

        producer.flush()
        print(f"Termine : {sent} messages envoyes via {KAFKA_BOOTSTRAP}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
