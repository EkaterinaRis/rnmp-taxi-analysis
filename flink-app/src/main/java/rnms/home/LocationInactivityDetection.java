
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

public class LocationInactivityDetection {

    static final long INACTIVITY_MS = 10 * 60 * 1000L;

    public static class Detector extends KeyedProcessFunction<Integer, TaxiEvent, String> {

        private transient ValueState<Long> deadline;

        @Override
        public void open(OpenContext ctx) {
            deadline = getRuntimeContext().getState(
                    new ValueStateDescriptor<>(
                            "inactivity-deadline",
                            Long.class
                    )
            );
        }

        @Override
        public void processElement(TaxiEvent e, Context ctx, Collector<String> out) throws Exception {

            if (e.timestamp <= ctx.timerService().currentWatermark()) {return;}

            Long previousDeadline = deadline.value();

            if (previousDeadline != null) {
                ctx.timerService().deleteEventTimeTimer(previousDeadline);
            }

            long newDeadline = e.timestamp + INACTIVITY_MS;
            deadline.update(newDeadline);
            ctx.timerService().registerEventTimeTimer(newDeadline);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {

            Long currentDeadline = deadline.value();

            if (currentDeadline == null || currentDeadline != timestamp) {
                return;
            }

            out.collect(String.format(
                    "{\"alert\":\"location_inactive\"," +
                    "\"locationId\":%d," +
                    "\"inactiveForMinutes\":10," +
                    "\"lastRideTimestamp\":%d}",
                    ctx.getCurrentKey(),
                    timestamp - INACTIVITY_MS
            ));

            deadline.clear();
        }
    }

    public static void main(String[] args) throws Exception {

        String bootstrap = Common.bootstrap(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);

        WatermarkStrategy<TaxiEvent> watermarks = WatermarkStrategy
                        .<TaxiEvent>forBoundedOutOfOrderness(Duration.ofMinutes(10))
                        .withTimestampAssigner((e, ts) -> e.timestamp)
                        .withIdleness(Duration.ofSeconds(10));

        DataStream<String> alerts = env
                .fromSource(Common.taxiSource(bootstrap, "taxi-inactivity"),
                        watermarks,
                        "rides")
                .keyBy(e -> e.PULocationID)
                .process(new Detector());

        alerts.print();

        alerts.sinkTo(Common.stringSink(bootstrap, "taxi-inactivity-alerts"));
        env.execute("Taxi Location Inactivity Detection");
    }
}
