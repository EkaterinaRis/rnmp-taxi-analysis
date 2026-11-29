
package rnms.home;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Locale;

public class ExpensiveRideDetection {

    static final long MIN_RIDES = 20;
    static final double MULTIPLIER = 3.0;

    public static class Detector
            extends KeyedProcessFunction<Integer, TaxiEvent, String> {

        private transient ValueState<Long> rideCount;
        private transient ValueState<Double> totalFare;

        @Override
        public void open(OpenContext ctx) {

            rideCount = getRuntimeContext().getState(
                    new ValueStateDescriptor<>(
                            "ride-count",
                            Long.class
                    )
            );

            totalFare = getRuntimeContext().getState(
                    new ValueStateDescriptor<>(
                            "total-fare",
                            Double.class
                    )
            );
        }

        @Override
        public void processElement(
                TaxiEvent e,
                Context ctx,
                Collector<String> out) throws Exception {

            if (!Double.isFinite(e.fare_amount) ||
                    e.fare_amount <= 0) {
                return;
            }

            Long count = rideCount.value();
            Double sum = totalFare.value();

            if (count == null) count = 0L;
            if (sum == null) sum = 0.0;

            // Compare against previous rides, not the current ride.
            if (count >= MIN_RIDES) {

                double average = sum / count;
                double threshold = average * MULTIPLIER;

                if (e.fare_amount > threshold) {

                    out.collect(String.format(Locale.US,
                            "{\"alert\":\"unusually_expensive_ride\"," +
                            "\"pickupLocation\":%d," +
                            "\"dropoffLocation\":%d," +
                            "\"fare\":%.2f," +
                            "\"averageFare\":%.2f," +
                            "\"threshold\":%.2f," +
                            "\"distance\":%.2f," +
                            "\"timestamp\":%d}",
                            e.PULocationID,
                            e.DOLocationID,
                            e.fare_amount,
                            average,
                            threshold,
                            e.trip_distance,
                            e.timestamp
                    ));
                }
            }

            // Update historical average.
            rideCount.update(count + 1);
            totalFare.update(sum + e.fare_amount);
        }
    }

    public static void main(String[] args) throws Exception {

        String bootstrap = Common.bootstrap(args);

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        env.enableCheckpointing(10_000);

        WatermarkStrategy<TaxiEvent> watermarks =
                WatermarkStrategy
                        .<TaxiEvent>forBoundedOutOfOrderness(
                                Duration.ofHours(1))
                        .withTimestampAssigner(
                                (e, ts) -> e.timestamp)
                        .withIdleness(Duration.ofSeconds(10));

        DataStream<String> alerts = env
                .fromSource(
                        Common.taxiSource(bootstrap, "taxi-expensive"),
                        watermarks,
                        "rides")
                .keyBy(e -> e.PULocationID)
                .process(new Detector());

        alerts.print();

        alerts.sinkTo(
                Common.stringSink(bootstrap, "taxi-expensive-alerts")
        );

        env.execute("Unusually Expensive Taxi Ride Detection");
    }
}
