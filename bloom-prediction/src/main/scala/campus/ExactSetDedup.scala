package campus
object ExactSetDedup {

  def duplicateCount(values: Seq[String]): Int =
    values.size - values.distinct.size

  def uniqueCount(values: Seq[String]): Int =
    values.distinct.size

  def duplicateValues(values: Seq[String]): Seq[String] = {
    values
      .groupBy(identity)
      .collect {
        case (value, occurrences)
          if occurrences.size > 1 => value
      }
      .toSeq
  }

  def duplicateRate(values: Seq[String]): Double = {
    if (values.isEmpty) 0.0
    else duplicateCount(values).toDouble / values.size
  }
}