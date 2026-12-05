# Processing streaming taxi data with Apache Kafka and Apache Flink

This project reads `yellow_tripdata_2026-09.parquet` - New York City Yellow Taxi data from September 2026, converts each taxi row into a JSON event, and publishes it to Kafka. A set of Flink jobs processes those events and publishes analytics and event-driven alerts to result topics. A Python HTTP API consumes the results and serves a React dashboard.

## Components

- `produce_messages.py` - reads the Parquet file and replays ride events to `rides`.
- `consume_messages.py` - reads and prints messages from any Kafka topic.
- `flink-app/` - Java Flink jobs for revenue, traffic, routes, airport activity, and alerts.
- `dashboard_api.py` - consumes Flink result topics and exposes JSON API endpoints.
- `taxi-frontend/` - React/Vite dashboard that polls the API every 3 seconds.
- `docker-compose.yml` - starts Kafka, Flink JobManager, and a Flink TaskManager.

## Requirements

- Docker with Docker Compose
- Python and `uv`, or a Python virtual environment
- Node.js and npm for the dashboard
- Maven and JDK 17 for rebuilding the Flink JAR

## Quick start

Run these commands from the repository root.

### 1. Start Kafka and replay the dataset once

```sh
sh ./start.sh
```

On the first run, Docker downloads the images. `start.sh`:

1. runs `docker compose up -d --wait`;
2. waits for Kafka to become ready;
3. runs `produce_messages.py` once with 60x replay speed, a reorder buffer of 20, and a 250 ms late-record delay.

Stop the replay with `Ctrl+C`.

### 2. Submit the Flink jobs

```sh
sh ./submit-flink-jobs.sh
```

The script copies `flink-app/target/flink-app-1.0-SNAPSHOT.jar` to the JobManager and starts all jobs listed below. The JAR must already exist.

To rebuild it:

```sh
cd flink-app
mvn clean package
cd ..
```

Open the Flink dashboard at <http://localhost:8081>.

### 3. Start the dashboard API

```sh
sh ./run.sh dashboard_api.py
```

The API starts at <http://localhost:8000>. It consumes the Flink result topics and retries Kafka connection errors automatically.

### 4. Start the React dashboard

In a second terminal:

```sh
cd taxi-frontend
npm install
npm run dev
```

Open the Vite URL printed in the terminal, normally <http://localhost:5173>. Vite proxies `/api` requests to <http://localhost:8000>.

## Running the producer

Use `run.sh` to execute Python scripts with the project dependencies:

```sh
sh ./run.sh produce_messages.py
```

Or pass producer options:

```sh
sh ./run.sh produce_messages.py --speedup 60 --reorder-buffer 20 --late-delay 0.25
```

Producer options:

| Option | Default | Meaning |
|---|---:|---|
| `--bootstrap` | `localhost:9092` | Kafka bootstrap address |
| `--topic` | `rides` | Destination topic |
| `--speedup` | `60` | Event-time playback multiplier; 60 means one event-time hour per processing-time minute |
| `--reorder-buffer` | `20` | Maximum records in a batch; the earliest record is moved to the end |
| `--late-delay` | `0.25` | Extra delay, in seconds, for a record that appears after its batch predecessor |
| `--once` | disabled | Replay the file once instead of cycling continuously |

`start.sh` uses `--once`. To replay continuously:

```sh
sh ./run.sh produce_messages.py --speedup 60 --reorder-buffer 20 --late-delay 0.25
```

Stop the process with `Ctrl+C`.

## How the data is read and processed

`produce_messages.py` uses pandas to read `yellow_tripdata_2026-09.parquet`. It:

1. sorts rides by `tpep_pickup_datetime` with a stable sort;
2. calculates pickup-time differences in milliseconds;
3. caps each event gap at 60 seconds and converts those offsets to a replay timeline;
4. starts the replay near the current wall-clock time;
5. converts every row to a JSON-serializable record;
6. replaces pickup and dropoff timestamps with replayed timestamps when a replay offset is required;
7. adds a `timestamp` field containing the replayed pickup time in epoch milliseconds;
8. sends the event to Kafka using `PULocationID` as the string message key.

Rows with no `PULocationID` are rejected because they cannot be used as the Kafka key. Pandas `Timestamp` values are converted to ISO 8601 strings, missing values become `null`, and NumPy scalar values are converted with `item()`.

### Replay batching and ordering

The producer splits records into batches to introduce and bound event-time disorder:

- a batch contains at most `--reorder-buffer` records;
- a batch is also flushed when its event-time span exceeds 50 minutes;
- within a sent batch, the first record is moved to the end;
- records that arrive out of replay order receive the configured processing-time delay.

The resulting intended disorder is at most 50 minutes. Flink jobs use a one-hour bounded-out-of-orderness watermark, so the extra 10 minutes provide margin. Original large timestamp gaps are compressed to at most one minute in replay time.

After a complete pass, continuous mode advances `cycle_start_timestamp` by the replay timeline duration plus one millisecond. This keeps the next pass's event timestamps ahead of the previous pass.

## Reading Kafka messages

```sh
sh ./run.sh consume_messages.py
```

This defaults to the `rides` topic. To read another topic:

```sh
sh ./run.sh consume_messages.py taxi-revenue
sh ./run.sh consume_messages.py taxi-routes
```

The consumer uses `earliest` offsets and prints each JSON message.

## Flink application features

All jobs read from `rides`, use the `timestamp` field as event time, and commonly use a one-hour out-of-orderness watermark. Job-specific processing includes:

| Job | Kafka topic | Feature |
|---|---|---|
| `ReadAndPrint` | `taxi-raw-rides` | Converts the source to taxi events and forwards them unchanged |
| `RevenuePerLocation` | `taxi-revenue` | 5-minute tumbling windows per pickup location; fare, tip, and total revenue aggregates |
| `SlidingTrafficTrends` | `taxi-trends` | 20-minute sliding windows updated every 5 minutes per pickup location |
| `PopularRoutes` | `taxi-routes` | 10-minute tumbling windows per pickup/dropoff pair; ride count, revenue, and average distance |
| `AirportActivity` | `taxi-airport-activity` | 10-minute activity windows for JFK, LaGuardia, and Newark pickup/dropoff directions |
| `ExpensiveRideDetection` | `taxi-expensive-alerts` | Flags unusually expensive rides relative to the location's running fare statistics |
| `LocationInactivityDetection` | `taxi-inactivity-alerts` | Emits an alert when a pickup location has no ride for 10 minutes |
| `TraficSpikeDetection` | `taxi-traffic-alerts` | Detects location windows whose ride count exceeds the configured threshold |

Most jobs also print their results to the Flink task logs.

## Dashboard API

`dashboard_api.py` connects to Kafka at `localhost:9092` and consumes these topics with a unique dashboard consumer group:

- `taxi-revenue`
- `taxi-trends`
- `taxi-routes`
- `taxi-airport-activity`
- `taxi-expensive-alerts`
- `taxi-traffic-alerts`
- `taxi-inactivity-alerts`

Endpoints:

| Endpoint | Response |
|---|---|
| `GET /api/status` | Kafka connection state, consumer error, and retained message counts |
| `GET /api/dashboard` | Recent revenue, trends, routes, airport activity, and combined alerts |

The API retains at most 200 events per topic. It combines expensive, traffic-spike, and inactivity alerts for the dashboard and returns the newest 50 by timestamp.

## Kafka and Docker commands

Topics are created automatically when a producer or Flink sink writes to them.

Kafka is reachable through two addresses:

| Where a program runs | Bootstrap server |
|---|---|
| Python scripts or IDE jobs on the host | `localhost:9092` |
| Containers on the Compose network, including Flink | `kafka:9093` |

List topics:

```sh
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Follow TaskManager logs:

```sh
docker logs -f taskmanager
```

Scale the TaskManager:

```sh
docker compose up -d --scale taskmanager=2 --force-recreate
```

Stop and remove all containers and Kafka data:

```sh
sh ./stop.sh
```

## Additionally, Flink jobs can be executed in IntelliJ IDEA.