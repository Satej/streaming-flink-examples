package io.github.streamingwithflink;

import io.github.streamingwithflink.util.SensorGenerator;
import io.github.streamingwithflink.util.SensorReading;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * "Stream Processing with Apache Flink" example for Flink 2.x.
 *
 * <p>Generates sensor readings in Fahrenheit, converts them to Celsius, and prints the average
 * temperature of every sensor for each 1-second event-time window.
 */
public class AverageSensorReadings {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Event time is the default in Flink 2.x; emit watermarks every second.
        env.getConfig().setAutoWatermarkInterval(1000L);

        // 10 sensors per parallel instance, each reporting every 100 ms => 100 readings/s per instance.
        DataGeneratorSource<SensorReading> source =
                new DataGeneratorSource<>(
                        new SensorGenerator(),
                        Long.MAX_VALUE,
                        RateLimiterStrategy.perSecond(100.0 * Math.max(1, env.getParallelism())),
                        TypeExtractor.getForClass(SensorReading.class));

        // Timestamps from the reading; watermarks lag 5 s behind the max timestamp seen.
        WatermarkStrategy<SensorReading> watermarks =
                WatermarkStrategy.<SensorReading>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((r, ts) -> r.timestamp);

        DataStream<SensorReading> sensorData =
                env.fromSource(source, watermarks, "Sensor Source");

        DataStream<SensorReading> avgTemp =
                sensorData
                        // convert Fahrenheit to Celsius
                        .map(r -> new SensorReading(r.id, r.timestamp, (r.temperature - 32) * (5.0 / 9.0)))
                        .returns(SensorReading.class)
                        // organize stream by sensor
                        .keyBy(r -> r.id)
                        // group readings in 1 second windows
                        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(1)))
                        // compute average temperature
                        .process(new TemperatureAverager());

        avgTemp.print();

        env.execute("Compute average sensor temperature");
    }

    /** Computes the average temperature of a sensor's readings in a window. */
    public static class TemperatureAverager
            extends ProcessWindowFunction<SensorReading, SensorReading, String, TimeWindow> {

        @Override
        public void process(
                String sensorId,
                Context ctx,
                Iterable<SensorReading> readings,
                Collector<SensorReading> out) {
            int cnt = 0;
            double sum = 0.0;
            for (SensorReading r : readings) {
                cnt++;
                sum += r.temperature;
            }
            out.collect(new SensorReading(sensorId, ctx.window().getEnd(), sum / cnt));
        }
    }
}
