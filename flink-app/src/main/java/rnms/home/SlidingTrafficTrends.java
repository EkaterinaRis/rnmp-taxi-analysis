
package rnms.home;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Locale;

public class SlidingTrafficTrends {

    public static class TrafficStats {
        public long rides;
        public double revenue;

        public TrafficStats() {}

        public TrafficStats(long rides, double revenue) {
            this.rides = rides;
            this.revenue = revenue;
        }
    }

    public static class TrafficAggregator
            implements AggregateFunction<
                    TaxiEvent, TrafficStats, TrafficStats> {

        @Override
        public TrafficStats createAccumulator() {
            return new TrafficStats();
        }

        @Override
        public TrafficStats add(TaxiEvent e, TrafficStats s) {
            s.rides++;
            s.revenue += e.total_amount;
            return s;
        }

        @Override
        public TrafficStats getResult(TrafficStats s) {
            return s;
        }

        @Override
        public TrafficStats merge(TrafficStats a, TrafficStats b) {
            return new TrafficStats(
                    a.rides + b.rides,
                    a.revenue + b.revenue
            );
        }
    }

    public static class AddWindowInfo
            extends ProcessWindowFunction<
                    TrafficStats, String, Integer, TimeWindow> {

        @Override
        public void process(
                Integer location,
                Context ctx,
                Iterable<TrafficStats> results,
                Collector<String> out) {

            TrafficStats s = results.iterator().next();

            out.collect(String.format(Locale.US,
                    "{\"locationId\":%d," +
                    "\"windowStart\":%d," +
                    "\"windowEnd\":%d," +
                    "\"rides\":%d," +
                    "\"revenue\":%.2f}",
                    location,
                    ctx.window().getStart(),
                    ctx.window().getEnd(),
                    s.rides,
                    s.revenue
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

        DataStream<String> trends = env
                .fromSource(
                        Common.taxiSource(bootstrap, "taxi-trends"),
                        watermarks,
                        "rides")
                .filter(e -> Double.isFinite(e.total_amount))
                .keyBy(e -> e.PULocationID)
                .window(
                        SlidingEventTimeWindows.of(Duration.ofMinutes(20),Duration.ofMinutes(5))
                )
                .aggregate(
                        new TrafficAggregator(),
                        new AddWindowInfo()
                );

        trends.print();

        trends.sinkTo(
                Common.stringSink(bootstrap, "taxi-trends")
        );

        env.execute("Sliding Taxi Traffic Trends");
    }
}
