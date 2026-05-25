import json
from pathlib import Path

from kafka import KafkaConsumer

from iot.config import CONSUMER_GROUP, KAFKA_BOOTSTRAP, TOPIC
from iot.sensor_data import SensorData

RECV_FILE = Path("data.json")


def save_to_json_file(json_line: str) -> None:
    try:
        with RECV_FILE.open("a", encoding="utf-8") as fw:
            fw.write(json_line + "\n")
    except OSError as e:
        print(f"Erreur ecriture fichier : {e}")


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        key_deserializer=lambda k: k.decode("utf-8"),
        value_deserializer=lambda v: v.decode("utf-8"),
        auto_offset_reset="earliest",
    )

    total_messages = 0
    total_alertes = 0
    places_occupees = 0
    places_libres = 0

    print(f"Consumer local lance ({KAFKA_BOOTSTRAP})...")

    try:
        while True:
            records = consumer.poll(timeout_ms=1000)

            for _topic_partition, messages in records.items():
                for record in messages:
                    json_line = record.value
                    print(f"[localhost] Message recu : {json_line}")

                    try:
                        raw = json.loads(json_line)
                        data = SensorData(
                            capteurId=raw["capteurId"],
                            timestamp=raw["timestamp"],
                            occupee=raw["occupee"],
                            temperature=raw["temperature"],
                        )

                        save_to_json_file(json_line)

                        total_messages += 1

                        if data.temperature > 30:
                            total_alertes += 1
                            print(f"ALERTE : temperature elevee = {data.temperature}")

                        if data.occupee:
                            places_occupees += 1
                        else:
                            places_libres += 1

                        print("----- ANALYSE TEMPS REEL (local) -----")
                        print(f"Total messages recus : {total_messages}")
                        print(f"Total alertes temperature : {total_alertes}")
                        print(f"Total places occupees : {places_occupees}")
                        print(f"Total places libres : {places_libres}")
                        print("--------------------------------------")

                    except Exception as e:
                        print(f"Erreur traitement : {e}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
