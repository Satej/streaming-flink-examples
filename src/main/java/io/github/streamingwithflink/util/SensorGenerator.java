package io.github.streamingwithflink.util;

import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.datagen.source.GeneratorFunction;

import java.util.Random;

/**
 * Generates random temperature readings for 10 sensors per parallel instance, replacing the
 * original SensorSource (Flink 2.x removed SourceFunction).
 *
 * <p>Each parallel instance owns sensors {@code sensor_(subtask*10+1)} to {@code sensor_(subtask*10+10)}.
 * Every sensor starts at a random Fahrenheit temperature (65 + N(0,1) * 20) and then follows a
 * random walk (+ N(0,1) * 0.5 per reading). Readings are stamped with the current wall-clock time.
 */
public class SensorGenerator implements GeneratorFunction<Long, SensorReading> {

    private static final int SENSORS_PER_TASK = 10;

    private transient Random rand;
    private transient String[] ids;
    private transient double[] temps;

    @Override
    public void open(SourceReaderContext readerContext) {
        int taskIdx = readerContext.getIndexOfSubtask();
        rand = new Random();
        ids = new String[SENSORS_PER_TASK];
        temps = new double[SENSORS_PER_TASK];
        for (int i = 0; i < SENSORS_PER_TASK; i++) {
            ids[i] = "sensor_" + (taskIdx * SENSORS_PER_TASK + i + 1);
            temps[i] = 65 + rand.nextGaussian() * 20;
        }
    }

    @Override
    public SensorReading map(Long index) {
        int i = (int) (index % SENSORS_PER_TASK);
        temps[i] += rand.nextGaussian() * 0.5;
        return new SensorReading(ids[i], System.currentTimeMillis(), temps[i]);
    }
}
