import os
import time
import json
import signal
import base64
import threading
from datetime import datetime, timezone
from confluent_kafka import Consumer, Producer, KafkaException
import numpy as np
import cv2

BOOTSTRAP        = os.getenv("KAFKA_BOOTSTRAP", "192.168.196.16:9092")
TASKS_TOPIC      = os.getenv("TASKS_TOPIC", "tasks")
RESULTS_TOPIC    = os.getenv("RESULTS_TOPIC", "results")
HEARTBEATS_TOPIC = os.getenv("HEARTBEATS_TOPIC", "heartbeats")
WORKER_ID        = os.getenv("WORKER_ID", "worker1")
GROUP_ID         = os.getenv("GROUP_ID", "img-workers")
HEARTBEAT_SEC    = int(os.getenv("HEARTBEAT_SEC", "5"))

running = True

def ts():
    return datetime.now().isoformat(timespec="seconds")

def b64_to_img(b64: str) -> np.ndarray:
    import re
    if b64.startswith("data:image"):
        b64 = re.sub(r"^data:image/.+;base64,", "", b64)
    buf = base64.b64decode(b64)
    if not buf:
        raise ValueError("Empty image buffer after base64 decode.")
    arr = np.frombuffer(buf, np.uint8)
    img = cv2.imdecode(arr, cv2.IMREAD_UNCHANGED)
    if img is None:
        raise ValueError("Invalid or corrupted image data.")
    return img

def img_to_b64(img: np.ndarray) -> str:
    ok, enc = cv2.imencode(".png", img)
    if not ok:
        raise RuntimeError("Failed to encode image")
    return base64.b64encode(enc.tobytes()).decode("utf-8")

def to_gray(img: np.ndarray) -> np.ndarray:
    # If already single-channel, return as-is
    if img.ndim == 2:
        return img
    return cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)

def process_tile(img: np.ndarray, mode: str = "grayscale_blur") -> np.ndarray:
    if mode == "grayscale":
        out = to_gray(img)
    elif mode == "blur":
        out = cv2.GaussianBlur(img, (5, 5), sigmaX=1.2)
    elif mode == "grayscale_blur":
        gray = to_gray(img)
        out = cv2.GaussianBlur(gray, (5, 5), sigmaX=1.2)
    else:
        out = img
    return out

def make_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "1",
        "enable.idempotence": False,  # results can be deduped by (job_id,tile_id)
        "message.timeout.ms": 15000
    })

def make_consumer():
    return Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,   # commit after successful processing
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 15000
    })

def safe_produce(producer, topic, key, value):
    while True:
        try:
            producer.produce(topic, key=key, value=value)
            producer.poll(0)
            break
        except BufferError:
            print(f"[{ts()}] [{WORKER_ID}] producer queue full; flushing\u2026")
            producer.flush(2)

def heartbeat_loop(producer: Producer):
    while running:
        hb = {
            "worker_id": WORKER_ID,
            "ts_utc": datetime.now(timezone.utc).isoformat(),
            "status": "alive"
        }
        try:
            safe_produce(producer, HEARTBEATS_TOPIC, WORKER_ID, json.dumps(hb))
            print(f"[{ts()}] [{WORKER_ID}] \u2764\ufe0f  heartbeat sent")
        except Exception as e:
            print(f"[{ts()}] [{WORKER_ID}] heartbeat send failed: {e}")
        time.sleep(HEARTBEAT_SEC)

def on_assign(consumer, partitions):
    parts = ", ".join([f"{p.topic}[p{p.partition}]" for p in partitions])
    print(f"[{ts()}] [{WORKER_ID}] joined group '{GROUP_ID}' \u2014 assigned: {parts}")

def handle_shutdown(sig, frame):
    global running
    running = False
    print(f"[{ts()}] Shutting down Worker 1\u2026")

def main():
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    producer = make_producer()
    consumer = make_consumer()
    consumer.subscribe([TASKS_TOPIC], on_assign=on_assign)

    # Start heartbeat thread (every HEARTBEAT_SEC seconds)
    t = threading.Thread(target=heartbeat_loop, args=(producer,), daemon=True)
    t.start()

    print(f"[{ts()}] [{WORKER_ID}] connected to {BOOTSTRAP} | consuming '{TASKS_TOPIC}' | producing '{RESULTS_TOPIC}', '{HEARTBEATS_TOPIC}'")

    processed_count = 0

    while running:
        try:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            task_raw = msg.value()
            task = json.loads(task_raw.decode("utf-8"))

            job_id   = task["job_id"]
            tile_id  = task["tile_id"]
            position = task.get("position")
            b64_in   = task.get("image_bytes") or task.get("image_b64")
            if b64_in is None:
                raise KeyError("Missing 'image_bytes' (or 'image_b64') in task payload")
            mode = task.get("mode", "grayscale_blur")

            print(
                f"[{ts()}] [{WORKER_ID}] \U0001f4e5 task received: job={job_id} tile={tile_id} "
                f"pos={position} mode={mode} partition={msg.partition()} offset={msg.offset()} "
                f"payload={len(task_raw)}B"
            )

            t0 = time.perf_counter()
            img = b64_to_img(b64_in)
            out_img = process_tile(img, mode=mode)
            out_b64 = img_to_b64(out_img)
            dur_ms = int((time.perf_counter() - t0) * 1000)

            print(f"[{ts()}] [{WORKER_ID}] \U0001f6e0\ufe0f  processed: job={job_id} tile={tile_id} in {dur_ms} ms")

            result = {
                "job_id": job_id,
                "tile_id": tile_id,
                "worker_id": WORKER_ID,
                "position": position,
                "mode": mode,
                "processed_image_bytes": out_b64,
                "processed_ts_utc": datetime.now(timezone.utc).isoformat()
            }

            safe_produce(producer, RESULTS_TOPIC, f"{job_id}:{tile_id}", json.dumps(result))
            consumer.commit(msg, asynchronous=False)
            processed_count += 1
            print(
                f"[{ts()}] [{WORKER_ID}] \U0001f4e4 result produced & offset committed "
                f"(total_processed={processed_count})"
            )

        except Exception as e:
            err = {
                "type": "error",
                "worker_id": WORKER_ID,
                "error": str(e),
                "ts_utc": datetime.now(timezone.utc).isoformat()
            }
            try:
                safe_produce(producer, HEARTBEATS_TOPIC, f"{WORKER_ID}:error", json.dumps(err))
            except Exception:
                pass
            print(f"[{ts()}] [{WORKER_ID}] \u2757 error: {e}")
            time.sleep(0.5)

    # graceful shutdown
    try:
        producer.flush(5)
    finally:
        consumer.close()
    print(f"[{ts()}] Worker 1 stopped.")

if __name__ == "__main__":
    main()
