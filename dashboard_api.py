import json
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
from urllib.request import urlopen
from kafka import KafkaConsumer

TOPICS = {
    "revenue": "taxi-revenue",
    "trends": "taxi-trends",
    "routes": "taxi-routes",
    "airport": "taxi-airport-activity",
    "expensive": "taxi-expensive-alerts",
    "spikes": "taxi-traffic-alerts",
    "inactive": "taxi-inactivity-alerts",
}

data = {key: deque(maxlen=200) for key in TOPICS}
data_lock = threading.Lock()
consumer_error = None
consumer_connected = False
TOPIC_LOOKUP = {topic: key for key, topic in TOPICS.items()}

class DashboardHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = False

def consume():
    global consumer_error, consumer_connected
    group_id = f"taxi-dashboard-{time.time_ns()}"

    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                *TOPICS.values(),
                bootstrap_servers="localhost:9092",
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True
            )
            consumer_connected = True
            consumer_error = None
            print("Connected to Kafka!")
            print("Subscribed topics:", list(TOPICS.values()))

            while True:
                records = consumer.poll(timeout_ms=1000, max_records=500)
                for topic_partition, messages in records.items():
                    topic_name = topic_partition.topic
                    key = TOPIC_LOOKUP.get(topic_name)
                    if key is None:
                        continue

                    for message in messages:
                        try:
                            event = json.loads(message.value.decode("utf-8"))
                            with data_lock:
                                data[key].append(event)
                            print(f"[{topic_name}] Message received")
                        except (json.JSONDecodeError, UnicodeDecodeError) as error:
                            print("Invalid message:", error)

        except Exception as error:
            consumer_connected = False
            consumer_error = str(error)
            print("KAFKA ERROR:", consumer_error)
            time.sleep(3)

        finally:
            consumer_connected = False
            if consumer is not None:
                consumer.close()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlparse(self.path).path.rstrip("/")

        if path == "/api/status":
            with data_lock:
                counts = {key: len(value) for key, value in data.items()}
            payload = {
                "status": "running",
                "kafka_connected": consumer_connected,
                "counts": counts,
                "error": consumer_error
            }

        elif path == "/api/dashboard":
            with data_lock:
                alerts = (
                    list(data["expensive"]) +
                    list(data["spikes"]) +
                    list(data["inactive"])
                )
                alerts.sort(
                    key=lambda item: item.get("timestamp", 0),
                    reverse=True
                )
                payload = {
                    "revenue": list(data["revenue"])[::-1],
                    "trends": list(data["trends"])[::-1],
                    "routes": list(data["routes"])[::-1],
                    "airport": list(data["airport"])[::-1],
                    "alerts": alerts[:50]
                }

        elif path == "":
            payload = {
                "message": "Taxi Dashboard API",
                "endpoints": ["/api/status", "/api/dashboard"]
            }

        else:
            self.send_json(404, {"error": "Endpoint not found"})
            return

        self.send_json(200, payload)

    def send_json(self, status_code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        print("HTTP:", format % args)


def main():
    try:
        server = DashboardHTTPServer(("0.0.0.0", 8000), Handler)
    except OSError as bind_error:
        try:
            with urlopen("http://127.0.0.1:8000/api/status", timeout=2) as response:
                status = json.load(response)
        except (OSError, json.JSONDecodeError):
            raise bind_error

        if status.get("status") == "running":
            print("Dashboard API is already running at http://localhost:8000")
            return
        raise bind_error

    threading.Thread(target=consume, daemon=True).start()
    print("Dashboard API running at http://localhost:8000")
    server.serve_forever()

if __name__ == "__main__":
    main()
