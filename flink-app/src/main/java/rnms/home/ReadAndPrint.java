package rnms.home;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;

public class ReadAndPrint {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<TaxiEvent> rides = env.fromSource(
                Common.taxiSource(Common.bootstrap(args), "demo-step1"),
                WatermarkStrategy
                        .<TaxiEvent>forBoundedOutOfOrderness(Duration.ofHours(1))
                        .withTimestampAssigner((event, timestamp) -> event.timestamp),
                "rides");

        rides.print();
        rides.sinkTo(Common.taxiEventSink(
                Common.bootstrap(args),
                "taxi-raw-rides"
        ));
        env.execute("Step 1 - read and print");
    }
}

