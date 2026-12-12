package io.github.streamingwithflink.util;

/** A temperature reading of a sensor. Public fields + no-arg constructor make it a Flink POJO. */
public class SensorReading {

    /** Id of the sensor. */
    public String id;
    /** Timestamp of the reading, in epoch milliseconds. */
    public long timestamp;
    /** Temperature value of the reading. */
    public double temperature;

    public SensorReading() {}

    public SensorReading(String id, long timestamp, double temperature) {
        this.id = id;
        this.timestamp = timestamp;
        this.temperature = temperature;
    }

    @Override
    public String toString() {
        return "SensorReading(" + id + "," + timestamp + "," + temperature + ")";
    }
}
