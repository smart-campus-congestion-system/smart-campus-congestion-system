package campus

object Benchmark {
  def main(args: Array[String]): Unit = {
    val numberOfValues = if (args.nonEmpty) args(0).toInt else 100000
    val values = (1 to numberOfValues).map(i => s"event-$i") ++ Seq("event-10", "event-20")

    val exactStart = System.nanoTime()
    val exactDuplicates = ExactSetDedup.duplicateCount(values)
    val exactTime = (System.nanoTime() - exactStart) / 1000000.0

    val bloom = new BloomFilter(expectedItems = values.size)
    val bloomStart = System.nanoTime()
    values.foreach { value =>
      if (!bloom.mightContain(value)) bloom.add(value)
    }
    val bloomTime = (System.nanoTime() - bloomStart) / 1000000.0

    println(s"Input values: ${values.size}")
    println(s"Exact duplicate count: $exactDuplicates")
    println(f"Exact Set time: $exactTime%.2f ms")
    println(f"Bloom Filter time: $bloomTime%.2f ms")
    println(s"Bloom Filter set bits: ${bloom.setBitCount}/${bloom.numberOfBits}")
    println(f"Estimated false positive rate: ${bloom.estimatedFalsePositiveRate(values.distinct.size)}%.6f")
  }}