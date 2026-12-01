package rnms.home;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

public class AirportActivity {

    private static final Set<Integer> AIRPORTS =
            new HashSet<>(Arrays.asList(1, 132, 138));

    public static class AirportEvent {
        public int airportId;
        public String direction;
        public double revenue;
        public double distance;
        public long timestamp;

        public AirportEvent() {}

        public AirportEvent(int airportId,
                            String direction,
                            double revenue,
                            double distance,
                            long timestamp) {
            this.airportId = airportId;
            this.direction = direction;
            this.revenue = revenue;
            this.distance = distance;
            this.timestamp=timestamp;
        }
    }

    public static class AirportMapper
            extends ProcessFunction<TaxiEvent, AirportEvent> {

        @Override
        public void processElement(
                TaxiEvent e,
                Context ctx,
                Collector<AirportEvent> out) {

            if (AIRPORTS.contains(e.PULocationID)) {
                out.collect(new AirportEvent(
                        e.PULocationID,
                        "AIRPORT_PICKUP",
                        e.total_amount,
                        e.trip_distance,
                        e.timestamp
                ));
            }

            if (AIRPORTS.contains(e.DOLocationID)) {
                out.collect(new AirportEvent(
                        e.DOLocationID,
                        "AIRPORT_DROPOFF",
                        e.total_amount,
                        e.trip_distance,
                        e.timestamp
                ));
            }
        }
    }

    public static class AirportStats {
        public long count;
        public double revenue;
        public double distance;

        public AirportStats() {}

        public AirportStats(long count,
                            double revenue,
                            double distance) {
            this.count = count;
            this.revenue = revenue;
            this.distance = distance;
        }
    }

    public static class AirportAggregator
            implements AggregateFunction<
                    AirportEvent, AirportStats, AirportStats> {

        @Override
        public AirportStats createAccumulator() {
            return new AirportStats();
        }

        @Override
        public AirportStats add(
                AirportEvent e,
                AirportStats s) {

            s.count++;
            s.revenue += e.revenue;
            s.distance += e.distance;

            return s;
        }

        @Override
        public AirportStats getResult(AirportStats s) {
            return s;
        }

        @Override
        public AirportStats merge(
                AirportStats a,
                AirportStats b) {

            return new AirportStats(
                    a.count + b.count,
                    a.revenue + b.revenue,
                    a.distance + b.distance
            );
        }
    }

    public static class AddAirportInfo
            extends ProcessWindowFunction<
                    AirportStats,
                    String,
                    Tuple2<Integer, String>,
                    TimeWindow> {

        @Override
        public void process(
                Tuple2<Integer, String> key,
                Context ctx,
                Iterable<AirportStats> results,
                Collector<String> out) {

            AirportStats s = results.iterator().next();

            out.collect(String.format(Locale.US,
                    "{\"airportId\":%d," +
                    "\"direction\":\"%s\"," +
                    "\"windowStart\":%d," +
                    "\"windowEnd\":%d," +
                    "\"rides\":%d," +
                    "\"totalRevenue\":%.2f," +
                    "\"averageDistance\":%.2f}",
                    key.f0,
                    key.f1,
                    ctx.window().getStart(),
                    ctx.window().getEnd(),
                    s.count,
                    s.revenue,
                    s.distance / s.count
            ));
        }
    }

    public static void main(String[] args) throws Exception {

        String bootstrap = Common.bootstrap(args);

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        WatermarkStrategy<TaxiEvent> watermarks =
                WatermarkStrategy
                        .<TaxiEvent>forBoundedOutOfOrderness(
                                Duration.ofHours(1))
                        .withTimestampAssigner(
                                (e, ts) -> e.timestamp)
                        .withIdleness(Duration.ofSeconds(10));

        DataStream<AirportEvent> airportEvents = env
                .fromSource(
                        Common.taxiSource(
                                bootstrap,
                                "taxi-airport")
                        ,
                        watermarks,
                        "rides")
                .filter(e ->
                        Double.isFinite(e.total_amount) &&
                        Double.isFinite(e.trip_distance))
                .process(new AirportMapper())
                .assignTimestampsAndWatermarks(
                    WatermarkStrategy
                    .<AirportEvent>forBoundedOutOfOrderness(Duration.ofHours(1))
                    .withTimestampAssigner((e, ts) -> e.timestamp)
                    .withIdleness(Duration.ofSeconds(10))
                );

        DataStream<String> activity = airportEvents
        .keyBy(new KeySelector<AirportEvent, Tuple2<Integer, String>>() {
            @Override
            public Tuple2<Integer, String> getKey(AirportEvent e) {
                return Tuple2.of(e.airportId, e.direction);
            }
        })
        .window(TumblingEventTimeWindows.of(Duration.ofMinutes(10)))
        .aggregate(
                new AirportAggregator(),
                new AddAirportInfo()
        );

        activity.print();

        activity.sinkTo(Common.stringSink(bootstrap, "taxi-airport-activity"));
        env.execute("Taxi Airport Activity Monitoring");
    }
}
