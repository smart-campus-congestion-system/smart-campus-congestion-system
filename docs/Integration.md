# Integration contract

The Integration branch starts at destination commit 3fe8283. Its data-processing and spark-streaming trees match team commits 244bf69 and 1385e69. The original [Amir-Integration](https://github.com/Mennajihad/Smart-Campus-Congestion-Prediction-System/tree/1eaff36c273fa532895213fdfb760b576119fcf0) has identical generator, producer, datasets and streaming source. Dashboard commit 0411271 adds standalone fixtures. The original dashboard guide is archived here. The source Compose files are historical references only.

Menatallah's d4f97b3 and menna branch 780fef1 have matching application code and tests. The destination includes her subsequent training update 2ebc0df. Its SparkPredictionRunner now imports Spark encoders, deduplicates before feature construction and checks that the next observation is exactly 900 seconds later. Spark and ML both use 3.5.5 with separate processes. The existing nested gitlink in bloom-prediction is historical and unused. Use a normal clone without recursive submodules.

## Data boundaries

- data-processing/data/campus_locations.csv defines the IDs, names and capacities for every integrated stage. The historical bloom-prediction/data file uses different names and capacities for those IDs. Both originals remain available. Do not mix location tables.
- Each Kafka message has string fields event_id, student_id, location_id, timestamp and event_type. The key is the UTF-8 location ID. Local ISO timestamps use Asia/Jerusalem in the JVM and dashboard. MongoDB stores BSON dates.
- The stream uses a ten-minute watermark and exact event ID deduplication within it. Bloom hits are probabilistic and cannot suppress valid events. The bounded audit reads the same Kafka topic before retention expires.
- streaming_metrics stores one upsert per location_id and window_start. The dashboard derives occupancy from net_flow. The classifier uses nonnegative daily occupancy, local day of week, hour, quarter-hour entry and exit totals, capacity and ratio. Predictions match the source window and processed_at. Changed source timestamps invalidate stale forecasts.
- The predictions collection holds class, target and model. Only the illustrative demo provides a numeric forecast. bloom_results stores possible and exact duplicate counts and estimated false-positive probability under the topic ID.
- The launcher creates a new database prefix for each replay. To reconnect later set MONGODB_DATABASE to the printed prefix without the _replay suffix, run sbt "runMain amir.Dashboard" in integration-dashboard and select replay.

## Scope

The bounded run collects IDs and stored windows in driver memory. It is designed for the included generator scale. The model is evaluated on a time split of a synthetic day. The end of a day may contain only one class. Accuracy on that split cannot establish live performance. The original continuous Spark job can run separately. This launcher does not continuously retrain or rescore an open topic.
