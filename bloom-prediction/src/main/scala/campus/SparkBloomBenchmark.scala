package campus

/** Compares Bloom Filter and exact duplicate detection on the event IDs. */
object SparkBloomBenchmark {
  def main(args: Array[String]): Unit = {
    val eventsPath = if (args.nonEmpty) args(0) else "data/campus_events.csv"
    val spark = SparkSessionProvider.create("SmartCampus-SparkBloomBenchmark")
    import spark.implicits._

    val ids = SparkData.readEvents(spark, eventsPath)
      .select("event_id")
      .as[String]
      .collect()

    val exactDuplicateCount = ExactSetDedup.duplicateCount(ids)
    val bloom = new BloomFilter(expectedItems = math.max(ids.length, 1))
    var possibleDuplicates = 0

    ids.foreach { id =>
      if (bloom.mightContain(id)) possibleDuplicates += 1
      bloom.add(id)
    }

    println(s"Total event IDs: ${ids.length}")
    println(s"Exact duplicate count: $exactDuplicateCount")
    println(s"Bloom possible duplicate count: $possibleDuplicates")
    println(s"Bloom set bits: ${bloom.setBitCount}/${bloom.numberOfBits}")
    println(f"Estimated false positive rate: ${bloom.estimatedFalsePositiveRate(ids.distinct.length)}%.6f")

    spark.stop()
  }
}
