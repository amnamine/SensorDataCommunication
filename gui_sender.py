"""
Interface Tkinter — mode 100 % localhost.
Un seul PC : envoi et réception via Kafka sur localhost:9092.
"""
from __future__ import annotations

import json
import queue
import threading
import time
import tkinter as tk
from datetime import datetime
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from iot.config import CONSUMER_GROUP, KAFKA_BOOTSTRAP, TOPIC
from iot.sensor_data import SensorData

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_DATA = PROJECT_ROOT / "data.jsonl"
RECV_FILE = PROJECT_ROOT / "data.json"
RETRY_DELAY_SEC = 3


class LocalKafkaApp(tk.Tk):
    def __init__(self) -> None:
        super().__init__()
        self.title("IoT Kafka — Localhost (envoi + réception)")
        self.geometry("1150x680")
        self.minsize(920, 520)

        self._event_queue: queue.Queue[tuple[str, str]] = queue.Queue()
        self._consumer_thread: threading.Thread | None = None
        self._consumer_stop = threading.Event()
        self._sending = False

        self.file_var = tk.StringVar(value=str(DEFAULT_DATA))
        self.status_var = tk.StringVar(value="Mode local — localhost:9092")
        self.sent_count_var = tk.StringVar(value="Envoyés : 0")
        self.recv_count_var = tk.StringVar(value="Reçus : 0")

        self._sent_n = 0
        self._recv_n = 0

        self._build_ui()
        self.txt_sent.tag_configure("sent_fg", foreground="#1a7f37")
        self.txt_recv.tag_configure("recv_fg", foreground="#1565c0")
        self.after(100, self._poll_events)
        self.after(500, self._start_listener)

    def _build_ui(self) -> None:
        header = ttk.Frame(self, padding=8)
        header.pack(fill=tk.X)
        ttk.Label(
            header,
            text="Broker : localhost:9092  |  Topic : parking-sensors  |  Expéditeur + récepteur sur ce PC",
            font=("Segoe UI", 10, "bold"),
        ).pack(anchor=tk.W)

        cfg = ttk.LabelFrame(self, text="Fichier source (data.jsonl)", padding=8)
        cfg.pack(fill=tk.X, padx=8, pady=4)
        ttk.Entry(cfg, textvariable=self.file_var, width=70).pack(side=tk.LEFT, fill=tk.X, expand=True, padx=4)
        ttk.Button(cfg, text="Parcourir…", command=self._browse_file).pack(side=tk.LEFT, padx=4)

        actions = ttk.Frame(self, padding=(8, 4))
        actions.pack(fill=tk.X, padx=8)
        ttk.Button(actions, text="Charger le fichier", command=self._load_file).pack(side=tk.LEFT, padx=4)
        self.btn_send = ttk.Button(actions, text="Envoyer (localhost)", command=self._send_all)
        self.btn_send.pack(side=tk.LEFT, padx=4)
        ttk.Button(actions, text="Démarrer réception", command=self._start_listener).pack(side=tk.LEFT, padx=4)
        ttk.Button(actions, text="Arrêter réception", command=self._stop_listener).pack(side=tk.LEFT, padx=4)
        ttk.Button(actions, text="Effacer les fenêtres", command=self._clear_views).pack(side=tk.LEFT, padx=4)

        panes = ttk.PanedWindow(self, orient=tk.HORIZONTAL)
        panes.pack(fill=tk.BOTH, expand=True, padx=8, pady=8)

        sent_frame = ttk.LabelFrame(panes, text="FENÊTRE ENVOI — messages publiés sur Kafka (localhost)", padding=4)
        self.txt_sent = scrolledtext.ScrolledText(
            sent_frame, wrap=tk.WORD, font=("Consolas", 10), state=tk.DISABLED, bg="#f8fff8"
        )
        self.txt_sent.pack(fill=tk.BOTH, expand=True)
        panes.add(sent_frame, weight=1)

        recv_frame = ttk.LabelFrame(panes, text="FENÊTRE RÉCEPTION — messages reçus sur ce PC (localhost)", padding=4)
        self.txt_recv = scrolledtext.ScrolledText(
            recv_frame, wrap=tk.WORD, font=("Consolas", 10), state=tk.DISABLED, bg="#f5f9ff"
        )
        self.txt_recv.pack(fill=tk.BOTH, expand=True)
        panes.add(recv_frame, weight=1)

        files_frame = ttk.LabelFrame(self, text="Fichiers locaux", padding=6)
        files_frame.pack(fill=tk.X, padx=8, pady=(0, 4))
        ttk.Label(
            files_frame,
            text=f"Envoi : data.jsonl  →  Réception enregistrée : {RECV_FILE.name}",
        ).pack(anchor=tk.W)

        bottom = ttk.Frame(self, padding=8)
        bottom.pack(fill=tk.X)
        ttk.Label(bottom, textvariable=self.sent_count_var).pack(side=tk.LEFT, padx=8)
        ttk.Label(bottom, textvariable=self.recv_count_var).pack(side=tk.LEFT, padx=8)
        ttk.Label(bottom, textvariable=self.status_var).pack(side=tk.RIGHT, padx=8)

    def _ts(self) -> str:
        return datetime.now().strftime("%H:%M:%S")

    def _append(self, widget: scrolledtext.ScrolledText, line: str, tag: str | None = None) -> None:
        widget.configure(state=tk.NORMAL)
        if tag:
            widget.insert(tk.END, line + "\n", tag)
        else:
            widget.insert(tk.END, line + "\n")
        widget.see(tk.END)
        widget.configure(state=tk.DISABLED)

    def _log_sent(self, msg: str) -> None:
        self._append(self.txt_sent, f"[{self._ts()}] {msg}", "sent_fg")

    def _log_recv(self, msg: str) -> None:
        self._append(self.txt_recv, f"[{self._ts()}] {msg}", "recv_fg")

    def _poll_events(self) -> None:
        try:
            while True:
                kind, payload = self._event_queue.get_nowait()
                if kind == "sent":
                    self._sent_n += 1
                    self.sent_count_var.set(f"Envoyés : {self._sent_n}")
                    self._log_sent(payload)
                elif kind == "recv":
                    self._recv_n += 1
                    self.recv_count_var.set(f"Reçus : {self._recv_n}")
                    self._log_recv(payload)
                elif kind == "status":
                    self.status_var.set(payload)
                elif kind == "info_sent":
                    self._log_sent(payload)
                elif kind == "info_recv":
                    self._log_recv(payload)
                elif kind == "done_send":
                    self._sending = False
                    self.btn_send.configure(state=tk.NORMAL)
                elif kind == "error":
                    messagebox.showerror("Erreur", payload)
                    self._sending = False
                    self.btn_send.configure(state=tk.NORMAL)
        except queue.Empty:
            pass
        self.after(100, self._poll_events)

    def _browse_file(self) -> None:
        path = filedialog.askopenfilename(
            initialdir=str(PROJECT_ROOT),
            filetypes=[("JSON Lines", "*.jsonl"), ("Tous", "*.*")],
        )
        if path:
            self.file_var.set(path)

    def _load_file(self) -> None:
        path = Path(self.file_var.get())
        if not path.is_file():
            messagebox.showwarning("Fichier", f"Introuvable : {path}")
            return
        lines = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        self._event_queue.put(("info_sent", f"--- Fichier charge : {path.name} ({len(lines)} lignes) ---"))
        for i, line in enumerate(lines, 1):
            self._event_queue.put(("info_sent", f"  [{i}] {line}"))
        self._event_queue.put(("status", f"Pret — {len(lines)} messages (localhost)"))

    def _send_all(self) -> None:
        if self._sending:
            return
        path = Path(self.file_var.get())
        if not path.is_file():
            messagebox.showwarning("Fichier", "Choisissez un fichier data.jsonl valide.")
            return
        self._sending = True
        self.btn_send.configure(state=tk.DISABLED)
        threading.Thread(target=self._send_worker, args=(path,), daemon=True).start()

    def _send_worker(self, path: Path) -> None:
        try:
            lines = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            if not lines:
                self._event_queue.put(("error", f"Fichier vide : {path}"))
                self._event_queue.put(("done_send", ""))
                return

            self._event_queue.put(("status", f"Envoi local via {KAFKA_BOOTSTRAP}…"))
            self._event_queue.put(("info_sent", f"--- Debut envoi localhost ({len(lines)} messages) ---"))

            attempt = 0
            while True:
                attempt += 1
                producer = None
                try:
                    producer = KafkaProducer(
                        bootstrap_servers=KAFKA_BOOTSTRAP,
                        key_serializer=lambda k: k.encode("utf-8"),
                        value_serializer=lambda v: v.encode("utf-8"),
                        acks="all",
                        request_timeout_ms=30000,
                    )
                    for i, line in enumerate(lines, 1):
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
                        self._event_queue.put(
                            ("sent", f"({i}/{len(lines)}) localhost | {json_str}")
                        )
                    producer.flush()
                    self._event_queue.put(
                        ("status", f"Termine — {len(lines)} messages envoyes en local")
                    )
                    return
                except (KafkaError, OSError, json.JSONDecodeError) as e:
                    self._event_queue.put(
                        ("info_sent", f"Tentative #{attempt} echouee : {e} — retry…")
                    )
                    time.sleep(RETRY_DELAY_SEC)
                finally:
                    if producer is not None:
                        try:
                            producer.close()
                        except Exception:
                            pass
        finally:
            self._event_queue.put(("done_send", ""))
            self._event_queue.put(("status", "Pret (localhost)"))

    def _start_listener(self) -> None:
        if self._consumer_thread and self._consumer_thread.is_alive():
            self.status_var.set("Reception deja active (localhost)")
            return
        self._consumer_stop.clear()
        self._consumer_thread = threading.Thread(target=self._consumer_worker, daemon=True)
        self._consumer_thread.start()
        self._event_queue.put(("info_recv", "--- Reception localhost demarree ---"))
        self._event_queue.put(("status", "Ecoute localhost:9092…"))

    def _stop_listener(self) -> None:
        self._consumer_stop.set()
        self._event_queue.put(("info_recv", "--- Reception arretee ---"))
        self._event_queue.put(("status", "Reception arretee"))

    def _consumer_worker(self) -> None:
        consumer = None
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=CONSUMER_GROUP,
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
                value_deserializer=lambda v: v.decode("utf-8"),
                auto_offset_reset="earliest",
                consumer_timeout_ms=500,
            )
            while not self._consumer_stop.is_set():
                records = consumer.poll(timeout_ms=500)
                for _tp, messages in records.items():
                    for record in messages:
                        line = record.value
                        self._event_queue.put(("recv", line))
                        try:
                            with RECV_FILE.open("a", encoding="utf-8") as fw:
                                fw.write(line + "\n")
                        except OSError as e:
                            self._event_queue.put(("info_recv", f"Erreur fichier : {e}"))
        except Exception as e:
            self._event_queue.put(("error", f"Consumer localhost : {e}"))
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass

    def _clear_views(self) -> None:
        for w in (self.txt_sent, self.txt_recv):
            w.configure(state=tk.NORMAL)
            w.delete("1.0", tk.END)
            w.configure(state=tk.DISABLED)
        self._sent_n = 0
        self._recv_n = 0
        self.sent_count_var.set("Envoyés : 0")
        self.recv_count_var.set("Reçus : 0")
        self.status_var.set("Fenetres effacees")


def main() -> None:
    app = LocalKafkaApp()
    app.mainloop()


if __name__ == "__main__":
    main()
