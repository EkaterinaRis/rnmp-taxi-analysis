
package rnms.home;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.api.java.functions.KeySelector;

import java.time.Duration;
import java.util.Locale;

public class PopularRoutes {

    public static class RouteStats {
        public long count;
        public double distance;
        public double fare;
        public double revenue;

        public RouteStats() {}

        public RouteStats(long count, double distance,
                          double fare, double revenue) {
            this.count = count;
            this.distance = distance;
            this.fare = fare;
            this.revenue = revenue;
        }
    }

    public static class RouteAggregator
            implements AggregateFunction<
                    TaxiEvent, RouteStats, RouteStats> {

        @Override
        public RouteStats createAccumulator() {
            return new RouteStats();
        }

        @Override
        public RouteStats add(TaxiEvent e, RouteStats s) {
            s.count++;
            s.distance += e.trip_distance;
            s.fare += e.fare_amount;
            s.revenue += e.total_amount;
            return s;
        }

        @Override
        public RouteStats getResult(RouteStats s) {
            return s;
        }

        @Override
        public RouteStats merge(RouteStats a, RouteStats b) {
            return new RouteStats(
                    a.count + b.count,
                    a.distance + b.distance,
                    a.fare + b.fare,
                    a.revenue + b.revenue
            );
        }
    }

    public static class AddRouteInfo
            extends ProcessWindowFunction<
                    RouteStats, String,
                    Tuple2<Integer, Integer>, TimeWindow> {

        @Override
        public void process(
                Tuple2<Integer, Integer> route,
                Context ctx,
                Iterable<RouteStats> results,
                Collector<String> out) {

            RouteStats s = results.iterator().next();

            out.collect(String.format(Locale.US,
                    "{\"pickupLocation\":%d," +
                    "\"dropoffLocation\":%d," +
                    "\"windowStart\":%d," +
                    "\"windowEnd\":%d," +
                    "\"rides\":%d," +
                    "\"averageDistance\":%.2f," +
                    "\"averageFare\":%.2f," +
                    "\"totalRevenue\":%.2f}",
                    route.f0,
                    route.f1,
                    ctx.window().getStart(),
                    ctx.window().getEnd(),
                    s.count,
                    s.distance / s.count,
                    s.fare / s.count,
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

        DataStream<String> routes = env
                .fromSource(
                        Common.taxiSource(bootstrap, "taxi-routes"),
                        watermarks,
                        "rides")
                .filter(e ->
                        e.trip_distance >= 0 &&
                        Double.isFinite(e.trip_distance) &&
                        Double.isFinite(e.fare_amount) &&
                        Double.isFinite(e.total_amount))
                .keyBy(new KeySelector<TaxiEvent, Tuple2<Integer, Integer>>() {
                    @Override
                    public Tuple2<Integer, Integer> getKey(TaxiEvent e) {
                        return Tuple2.of(e.PULocationID, e.DOLocationID);
                    }
                })
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(10)))
                .aggregate(
                        new RouteAggregator(),
                        new AddRouteInfo()
                );

        routes.print();

        routes.sinkTo(
                Common.stringSink(bootstrap, "taxi-routes")
        );

        env.execute("Popular Taxi Routes");
    }
}
