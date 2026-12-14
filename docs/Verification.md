# Bounded integration verification

A Windows run used JDK 21, Python 3.12, kafka-python 3.0.13, Kafka 3.9.0, Spark 3.5.5 and a temporary MongoDB 8.0 instance on loopback port 27017.

| Check | Observed result |
| --- | --- |
| Dashboard offline and live checks | Passed, including isolated database operations |
| BloomFilterSpec and SparkCongestionSpec | 7 passed |
| Generator | Separate training and replay files, each with 10,500 lines of data |
| Training | 87 positive and 198 negative labels before splitting |
| Kafka | All 10,500 sends acknowledged |
| Spark and MongoDB | 845 windows matched the independent Scala replay calculation for 10,000 unique events |
| Bloom | 516 possible duplicates, 500 exact duplicates, estimated false positive rate 0.00794 |
| ML inference | 8 stored classifications rendered on 8 facility cards |
| HTTP | Health, replay page, full inline stylesheet, Bloom evaluation, L05 filter, SVG and paused refresh passed |

Event IDs are random UUIDs. Bloom counts can vary across runs. The reported holdout accuracy was 100% on this synthetic scenario only. It does not establish performance on real traffic.

The test host ran low on disk. The successful temporary instance used a smaller journal and a 64 MB index-build free-space threshold. No system service configuration changed. Use normal MongoDB defaults on a machine with sufficient free space. The dashboard was checked through HTTP responses without browser automation. The test covers a finite replay and a single scoring pass.
