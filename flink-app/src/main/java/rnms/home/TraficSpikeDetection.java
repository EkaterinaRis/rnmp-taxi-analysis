
package rnms.home;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

public class TraficSpikeDetection {

    static final long WINDOW_MS = 5 * 60 * 1000L;
    static final long THRESHOLD = 10;

    public static class Detector
            extends KeyedProcessFunction<Integer, TaxiEvent, String> {

        private transient MapState<Long, Long> counts;

        @Override
        public void open(OpenContext ctx) {

            counts = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "ride-counts",
                            Long.class,
                            Long.class
                    )
            );
        }

        @Override
        public void processElement(
                TaxiEvent e,
                Context ctx,
                Collector<String> out) throws Exception {

            long windowStart =
                    Math.floorDiv(e.timestamp, WINDOW_MS) * WINDOW_MS;

            long windowEnd = windowStart + WINDOW_MS;

            // Do not accept events from already completed windows.
            if (windowEnd - 1 <=
                    ctx.timerService().currentWatermark()) {
                return;
            }

            Long count = counts.get(windowEnd);

            if (count == null) {
                count = 0L;

                ctx.timerService()
                        .registerEventTimeTimer(windowEnd);
            }

            counts.put(windowEnd, count + 1);
        }

        @Override
        public void onTimer(
                long timestamp,
                OnTimerContext ctx,
                Collector<String> out) throws Exception {

            Long count = counts.get(timestamp);

            if (count == null) return;

            if (count > THRESHOLD) {

                out.collect(String.format(
                        "{\"alert\":\"traffic_spike\"," +
                        "\"locationId\":%d," +
                        "\"windowStart\":%d," +
                        "\"windowEnd\":%d," +
                        "\"rideCount\":%d," +
                        "\"threshold\":%d}",
                        ctx.getCurrentKey(),
                        timestamp - WINDOW_MS,
                        timestamp,
                        count,
                        THRESHOLD
                ));
            }

            counts.remove(timestamp);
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
                        Common.taxiSource(bootstrap, "taxi-spikes"),
                        watermarks,
                        "rides")
                .keyBy(e -> e.PULocationID)
                .process(new Detector());

        alerts.print();

        alerts.sinkTo(
                Common.stringSink(bootstrap, "taxi-traffic-alerts")
        );

        env.execute("Taxi Traffic Spike Detection");
    }
}
