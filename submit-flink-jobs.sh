#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

JAR_PATH="flink-app/target/flink-app-1.0-SNAPSHOT.jar"
CONTAINER_JAR_PATH="/tmp/flink-app.jar"

if [[ ! -f "$JAR_PATH" ]]; then
  echo "Flink application JAR not found: $JAR_PATH" >&2
  exit 1
fi

docker cp "$JAR_PATH" "jobmanager:$CONTAINER_JAR_PATH"

jobs=(
  ReadAndPrint
  AirportActivity
  ExpensiveRideDetection
  LocationInactivityDetection
  PopularRoutes
  RevenuePerLocation
  SlidingTrafficTrends
  TraficSpikeDetection
)

for job in "${jobs[@]}"; do
  MSYS_NO_PATHCONV=1 docker exec jobmanager flink run -d \
    -c "rnms.home.$job" \
    "$CONTAINER_JAR_PATH" \
    --bootstrap kafka:9093
done
