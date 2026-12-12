# Stream Processing with Apache Flink: Java examples for Flink 2.x

- **Flink 2.3.1** standalone cluster (here: `/home/ubuntu/flink-2.3.1`)
- **Java 11, 17 or 21.** Flink 2.x does not support Java 25 (see [Troubleshooting](#troubleshooting)). This setup uses Temurin 17.
- **Maven 3** to build
- **`rev`** command (Ubuntu package `bsdextrautils`), which Flink's `bin/config.sh` needs

## Build

```bash
mvn package
# -> target/examples-java-1.0.jar
```

Flink dependencies are `provided` scope: the cluster's `lib/flink-dist-*.jar` supplies them, so the job jar contains only the example classes (about 9 KB).

## Run

```bash
./bin/start-cluster.sh            # if not already running

./bin/flink run -d \
  -c io.github.streamingwithflink.AverageSensorReadings \
  ./target/examples-java-1.0.jar
```

The source never ends, so use `-d` (detached). Without it, the command waits until the job is cancelled.

**See the output.** Each line is the Celsius average for one sensor over one 1-second window. The middle field is the window's end time.

```bash
tail -f log/flink-ubuntu-taskexecutor-*.out
# SensorReading(sensor_8,1796554727000,14.65346608340758)
# SensorReading(sensor_1,1796554727000,9.374939990235339)
```

You can also watch it in the Web UI at <http://localhost:8081>.

**Stop it:**

```bash
./bin/flink list                  # find the JobID
./bin/flink cancel <JobID>
```

## What the example does

`AverageSensorReadings` works the same way as the book's version:

1. **Source:** each parallel task simulates 10 sensors (`sensor_1` … `sensor_10` for task 0). Each sensor reports every 100 ms. Its temperature starts at a random value around 65 °F (`65 + N(0,1)·20`) and then moves by a small random step each reading (`+ N(0,1)·0.5`). Readings are stamped with the current time.
2. **Timestamps and watermarks:** event time is the reading's timestamp. Watermarks allow readings to arrive up to 5 s out of order and are emitted every second.
3. **Convert** Fahrenheit to Celsius: `(F - 32) · 5/9`.
4. **Key** the stream by sensor id.
5. **Window:** 1-second tumbling event-time windows.
6. **Average** each window's readings and emit `SensorReading(id, windowEnd, avg)`.
7. **Print** to stdout, which the TaskManager writes to its `.out` log.

## Project layout

```
pom.xml
src/main/java/io/github/streamingwithflink/
├── AverageSensorReadings.java            # job + TemperatureAverager window function
└── util/
    ├── SensorReading.java                # POJO event type
    └── SensorGenerator.java              # random-walk sensor data generator
```

## Environment setup

These changes were made on this machine to get `bin/flink` working:

1. **Installed Java 17** with SDKMAN, without changing the system default (still Java 25):
   ```bash
   sdk install java 17.0.21.1+2-tem   # answer "n" to set-as-default
   ```
2. **Installed `rev`:**
   ```bash
   sudo apt-get install bsdextrautils
   ```
3. **Pinned Flink to Java 17** by adding this line to `/home/ubuntu/flink-2.3.1/conf/config.yaml`:
   ```yaml
   env.java.home: /home/ubuntu/.sdkman/candidates/java/17.0.21.1+2-tem
   ```
   It **must stay on one line** like this. The startup scripts read it with a simple `sed` before any YAML parsing, so they ignore the nested `env: java: home:` form.
4. **Restarted the cluster** (`bin/stop-cluster.sh && bin/start-cluster.sh`) so the JobManager and TaskManager run on Java 17.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `rev: command not found` then `arithmetic syntax error: operand expected` | `rev` missing; `config.sh` can't read the Java version and aborts | `sudo apt-get install bsdextrautils` |
| `Enabling a Security Manager is not supported` during VM init | Java 24+ rejects the `-Djava.security.manager=allow` flag that `config.sh` adds for Java > 17 | Use Java 11/17/21 via `env.java.home` |
| `bin/flink` prints nothing and exits with code **31** | On Java 25 the CLI crashes with `NoClassDefFoundError: org/apache/hadoop/conf/Configuration` while loading the YARN client. The CLI then calls `System.exit` in a `finally` block, which hides the error | Use Java 17 (fixed by the step above) |
| `env.java.home` seems ignored | written as nested YAML | write it as one flat `env.java.home:` line |

If the CLI is unavailable, you can still submit through the REST API:

```bash
ID=$(curl -s -X POST -F "jarfile=@target/examples-java-1.0.jar" localhost:8081/jars/upload \
      | python3 -c 'import sys,json,os;print(os.path.basename(json.load(sys.stdin)["filename"]))')
curl -X POST -H 'Content-Type: application/json' \
  -d '{"entryClass":"io.github.streamingwithflink.AverageSensorReadings"}' \
  "localhost:8081/jars/$ID/run"
```
