# Smart Campus Bloom Prediction

This Scala/Spark project analyzes campus events, detects possible duplicate IDs with a Bloom Filter, calculates location occupancy in 15-minute intervals, and predicts whether the next interval will be congested.

## Requirements

- Java 17 or newer
- Scala 2.12.18
- sbt 1.9.9 or newer
- Apache Spark 3.5.1

The project uses Spark SQL, Spark MLlib, and ScalaTest.

## Running the project

From the project directory:

```text
sbt compile
sbt test
sbt "runMain campus.SparkPredictionRunner"
```

Run only the Bloom Filter tests:

```text
sbt "testOnly campus.BloomFilterSpec"
```

Run the local Bloom Filter benchmark:

```text
sbt "runMain campus.Benchmark"
```

Custom input and output paths can be passed in this order:

```text
sbt "runMain campus.SparkPredictionRunner <events.csv> <locations.csv> <results-directory>"
```

Default paths:

```text
data/campus_events.csv
data/campus_locations.csv
results
```

Spark runs locally with `local[*]` by default.

## Project structure

```text
src/main/scala/campus/
├── BloomFilter.scala             # Bloom Filter and false-positive calculations
├── ExactSetDedup.scala           # Exact duplicate detection using Set
├── SparkData.scala               # CSV loading and cleaning
├── SparkCongestion.scala         # Event aggregation and occupancy calculation
├── SparkPredictionRunner.scala   # Main prediction application
├── SparkBloomBenchmark.scala     # Spark-based Bloom Filter benchmark
├── SparkSessionProvider.scala    # SparkSession configuration
└── Benchmark.scala               # Local benchmark

src/test/scala/campus/
├── BloomFilterSpec.scala
└── SparkCongestionSpec.scala
```

## Input data

### `data/campus_events.csv`

Required columns:

- `event_id`
- `student_id`
- `location_id`
- `timestamp`
- `event_type` (`ENTRY` or `EXIT`)

### `data/campus_locations.csv`

Required columns:

- `location_id`
- `location_name`
- `capacity`

## Processing pipeline

1. Events are loaded, cleaned, and converted to Spark timestamps.
2. A Bloom Filter identifies event IDs that may be duplicates. Bloom Filters can produce false positives, but they do not produce false negatives for inserted values.
3. `ENTRY` and `EXIT` events are aggregated into 15-minute windows.
4. Occupancy is calculated cumulatively per location within each day and reset at the start of a new day.
5. An interval is marked as congested when occupancy reaches at least `80%` of the location capacity.
6. The prediction label is the congestion state of the next interval.
7. Training and testing data are split chronologically within each location to prevent future-data leakage.
8. The prediction model uses Spark MLlib's `DecisionTreeClassifier`.

## Output

The application writes the following files to `results/`:

- `predictions.json`: predictions, labels, and probability values.
- `observations.json`: time windows, entries, exits, occupancy, occupancy ratio, and congestion state.

On Windows, results are written directly as JSON files so the local run does not require `winutils.exe`. Spark may still display a non-fatal warning about `winutils.exe`.

## Tests

The test suite covers:

- Bloom Filter lookups and the no-false-negative property.
- `addIfNew` and Bloom Filter factory methods.
- 15-minute event aggregation.
- Occupancy, occupancy ratio, and congestion classification.
- Daily occupancy reset.

Run all tests with:

```text
sbt test
```

