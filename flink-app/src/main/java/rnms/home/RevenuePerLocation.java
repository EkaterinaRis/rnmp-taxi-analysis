
package rnms.home;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Locale;

public class RevenuePerLocation {

    public static class Stats {
        public long count;
        public double fare;
        public double tips;
        public double total;

        public Stats() {}

        public Stats(long count, double fare, double tips, double total) {
            this.count = count;
            this.fare = fare;
            this.tips = tips;
            this.total = total;
        }
    }

    public static class RevenueAggregator implements AggregateFunction<TaxiEvent, Stats, Stats> {

        @Override
        public Stats createAccumulator() {
            return new Stats();
        }

        @Override
        public Stats add(TaxiEvent e, Stats s) {
            s.count++;
            s.fare += e.fare_amount;
            s.tips += e.tip_amount;
            s.total += e.total_amount;
            return s;
        }

        @Override
        public Stats getResult(Stats s) {
            return s;
        }

        @Override
        public Stats merge(Stats a, Stats b) {
            return new Stats(
                    a.count + b.count,
                    a.fare + b.fare,
                    a.tips + b.tips,
                    a.total + b.total
            );
        }
    }

    public static class AddWindowInfo extends ProcessWindowFunction<Stats, String, Integer, TimeWindow> {

        @Override
        public void process(Integer location, Context ctx, Iterable<Stats> results, Collector<String> out) {

            Stats s = results.iterator().next();

            out.collect(String.format(Locale.US,
                    "{\"locationId\":%d," +
                    "\"windowStart\":%d," +
                    "\"windowEnd\":%d," +
                    "\"rides\":%d," +
                    "\"totalFare\":%.2f," +
                    "\"averageFare\":%.2f," +
                    "\"totalTips\":%.2f," +
                    "\"averageTip\":%.2f," +
                    "\"totalAmount\":%.2f}",
                    location,
                    ctx.window().getStart(),
                    ctx.window().getEnd(),
                    s.count,
                    s.fare,
                    s.count == 0 ? 0 : s.fare / s.count,
                    s.tips,
                    s.count == 0 ? 0 : s.tips / s.count,
                    s.total
            ));
        }
    }

    public static void main(String[] args) throws Exception {

        String bootstrap = Common.bootstrap(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        WatermarkStrategy<TaxiEvent> watermarks = WatermarkStrategy.<TaxiEvent>forBoundedOutOfOrderness(Duration.ofHours(1))
        .withTimestampAssigner((e, ts) -> e.timestamp)
        .withIdleness(Duration.ofSeconds(10));

        DataStream<String> revenue = env
                .fromSource(
                        Common.taxiSource(bootstrap, "taxi-revenue"),
                        watermarks,
                        "rides")
                .filter(e ->
                        Double.isFinite(e.fare_amount) &&
                        Double.isFinite(e.total_amount) &&
                        Double.isFinite(e.tip_amount))
                .keyBy(e -> e.PULocationID)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
                .aggregate(new RevenueAggregator(),new AddWindowInfo());

        revenue.print();

        revenue.sinkTo(Common.stringSink(bootstrap, "taxi-revenue"));

        env.execute("Revenue Per Pickup Location");
    }
}
