package campus

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/** Main program for the Bloom Filter + Prediction part of the project. */
object SparkPredictionRunner {
  private def writeJsonWithoutHadoop(data: org.apache.spark.sql.DataFrame, path: String): Unit = {
    val output = Paths.get(path)
    Option(output.getParent).foreach(parent => Files.createDirectories(parent))
    val content = data.toJSON.collect().mkString(System.lineSeparator())
    Files.write(output, content.getBytes(StandardCharsets.UTF_8))
  }

  def main(args: Array[String]): Unit = {
    val eventsPath = if (args.length > 0) args(0) else "data/campus_events.csv"
    val locationsPath = if (args.length > 1) args(1) else "data/campus_locations.csv"
    val resultsPath = if (args.length > 2) args(2) else "results"

    val spark = SparkSessionProvider.create("SmartCampus-Bloom-Prediction")
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val events = SparkData.readEvents(spark, eventsPath).cache()
    val locations = SparkData.readLocations(spark, locationsPath)

    println(s"Number of events: ${events.count()}")

    // Bloom Filter demonstration for duplicate event IDs.
    // The exact Set is only used as a comparison baseline.
    val ids = events.select("event_id").as[String].collect()
    val bloom = new BloomFilter(expectedItems = math.max(ids.length, 1))
    var possibleDuplicates = 0
    ids.foreach { id =>
      if (bloom.mightContain(id)) possibleDuplicates += 1
      bloom.add(id)
    }
    println(s"Possible duplicate IDs according to Bloom Filter: $possibleDuplicates")
    println(f"Estimated Bloom false positive rate: ${bloom.estimatedFalsePositiveRate(ids.distinct.length)}%.6f")

    val observations = SparkCongestion.buildObservations(events, locations)
    val locationWindow = Window
      .partitionBy("location_id", "event_date")
      .orderBy("interval_start")

    // The label is the next interval, not the current interval.
    val predictionData = observations
      .withColumn("next_congested", lead(col("congested"), 1).over(locationWindow))
      .withColumn("hour", hour(col("interval_start")).cast("double"))
      .withColumn("day_of_week", dayofweek(col("interval_start")).cast("double"))
      .filter(col("next_congested").isNotNull)

    val featureColumns = Array(
      "hour", "day_of_week", "entries", "exits",
      "estimated_occupancy", "occupancy_ratio", "capacity"
    )

    val assembler = new VectorAssembler()
      .setInputCols(featureColumns)
      .setOutputCol("features")

    val prepared = assembler.transform(predictionData)
      .select(
        col("location_id"),
        col("interval_start"),
        col("features"),
        col("next_congested").as("label")
      )

    val labelCounts = prepared.groupBy("label").count().collect()
    println(s"Training labels: ${labelCounts.map(row => s"${row.getDouble(0)}=${row.getLong(1)}").mkString(", ")}")
    if (labelCounts.length < 2) {
      println("WARNING: only one congestion class is present; accuracy is not a meaningful model-quality measure.")
    }

    val temporalOrder = Window.partitionBy("location_id").orderBy("interval_start")
    val locationCounts = Window.partitionBy("location_id")
    val orderedPrepared = prepared
      .withColumn("_row_id", row_number().over(temporalOrder))
      .withColumn("_row_count", count(lit(1)).over(locationCounts))
      .withColumn("_split_row", greatest(lit(1), floor(col("_row_count") * lit(0.8))))
    val training = orderedPrepared
      .filter(col("_row_id") <= col("_split_row"))
      .drop("_row_id", "_row_count", "_split_row")
    val testing = orderedPrepared
      .filter(col("_row_id") > col("_split_row"))
      .drop("_row_id", "_row_count", "_split_row")
    val classifier = new DecisionTreeClassifier()
      .setLabelCol("label")
      .setFeaturesCol("features")
      .setMaxDepth(5)
      .setSeed(42L)

    val model = classifier.fit(training)
    val predictions = model.transform(testing)
    val evaluator = new MulticlassClassificationEvaluator()
      .setLabelCol("label")
      .setPredictionCol("prediction")
      .setMetricName("accuracy")

    val accuracy = evaluator.evaluate(predictions)
    println(f"Prediction accuracy: ${accuracy * 100}%.2f%%")
    predictions
      .select("location_id", "interval_start", "label", "prediction", "probability")
      .orderBy("interval_start")
      .show(20, truncate = false)


    predictions.write
      .mode("overwrite")
      .json(s"$resultsPath/predictions")

    observations.write
      .mode("overwrite")
      .parquet(s"$resultsPath/observations")

    events.unpersist()
    spark.stop()
  }
}
