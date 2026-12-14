
package campus

import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object SparkPredictionRunner {
  def main(args: Array[String]): Unit = {
    val eventsPath =
      if (args.length > 0) args(0)
      else "data/campus_events.csv"

    val locationsPath =
      if (args.length > 1) args(1)
      else "data/campus_locations.csv"

    val resultsPath =
      if (args.length > 2) args(2)
      else "results"

    // Create Spark Session
    val spark =
      SparkSessionProvider.create("SmartCampus-Bloom-Prediction")

    spark.sparkContext.setLogLevel("WARN")

    try {


      val events =
        SparkData.readEvents(spark, eventsPath).cache()

      val locations =
        SparkData.readLocations(spark, locationsPath)

      println(s"Number of events: ${events.count()}")
      import spark.implicits._
      val ids =
        events.select("event_id").as[String].collect()

      val bloom =
        new BloomFilter(expectedItems = math.max(ids.length, 1))

      var possibleDuplicates = 0

      ids.foreach { id =>
        if (bloom.mightContain(id)) {
          possibleDuplicates += 1
        }

        bloom.add(id)
      }

      println(
        s"Possible duplicate IDs according to Bloom Filter: $possibleDuplicates"
      )

      println(
        f"Estimated Bloom false positive rate: ${bloom.estimatedFalsePositiveRate(ids.distinct.length)}%.6f"
      )

      val observations =
        SparkCongestion.buildObservations(events.dropDuplicates("event_id"), locations)
      val locationWindow =
        Window
          .partitionBy("location_id", "event_date")
          .orderBy("interval_start")

      val predictionData =
        observations
          .withColumn(
            "next_congested",
            lead(col("congested"), 1).over(locationWindow)
          )
          .withColumn(
            "hour",
            hour(col("interval_start")).cast("double")
          )
          .withColumn(
            "day_of_week",
            dayofweek(col("interval_start")).cast("double")
          )
          .withColumn("next_time", lead(col("interval_start"), 1).over(locationWindow))
          .filter(col("next_congested").isNotNull &&
            (col("next_time").cast("long") - col("interval_start").cast("long") === 900))
      val featureColumns = Array(
        "hour",
        "day_of_week",
        "entries",
        "exits",
        "estimated_occupancy",
        "occupancy_ratio",
        "capacity"
      )

      val assembler =
        new VectorAssembler()
          .setInputCols(featureColumns)
          .setOutputCol("features")

      val prepared =
        assembler
          .transform(predictionData)
          .select(
            col("location_id"),
            col("interval_start"),
            col("features"),
            col("next_congested").as("label")
          )
      val labelCounts =
        prepared.groupBy("label").count().collect()

      println(
        s"Training labels: ${
          labelCounts.map(row =>
            s"${row.getDouble(0)}=${row.getLong(1)}"
          ).mkString(", ")
        }"
      )

      require(
        labelCounts.length >= 2,
        "Training data must contain at least two congestion classes."
      )

      val temporalOrder =
        Window
          .partitionBy("location_id")
          .orderBy("interval_start")

      val locationCounts =
        Window.partitionBy("location_id")

      val orderedPrepared =
        prepared
          .withColumn("_row_id", row_number().over(temporalOrder))
          .withColumn("_row_count", count(lit(1)).over(locationCounts))
          .withColumn(
            "_split_row",
            greatest(lit(1), floor(col("_row_count") * lit(0.8)))
          )

      val training =
        orderedPrepared
          .filter(col("_row_id") <= col("_split_row"))
          .drop("_row_id", "_row_count", "_split_row")

      val testing =
        orderedPrepared
          .filter(col("_row_id") > col("_split_row"))
          .drop("_row_id", "_row_count", "_split_row")

      require(
        !training.isEmpty && !testing.isEmpty,
        "Not enough historical observations to create training and testing datasets."
      )

      // 8. Create Decision Tree classifier
      val classifier =
        new DecisionTreeClassifier()
          .setLabelCol("label")
          .setFeaturesCol("features")
          .setMaxDepth(5)
          .setSeed(42L)

      // 9. Train Decision Tree using historical data
      println("Training Decision Tree model...")

      val model =
        classifier.fit(training)

      println("Decision Tree training completed.")

      // 10. Save trained model for Kafka Streaming
      val modelPath =
        s"$resultsPath/models/decision-tree"

      model.write
        .overwrite()
        .save(modelPath)

      println(s"Decision Tree model saved at: $modelPath")
      val assemblerPath =
        s"$resultsPath/models/vector-assembler"

      assembler.write
        .overwrite()
        .save(assemblerPath)

      println(s"VectorAssembler saved at: $assemblerPath")
      val predictions =
        model.transform(testing)

      val evaluator =
        new MulticlassClassificationEvaluator()
          .setLabelCol("label")
          .setPredictionCol("prediction")
          .setMetricName("accuracy")

      val accuracy =
        evaluator.evaluate(predictions)

      println(
        f"Prediction accuracy: ${accuracy * 100}%.2f%%"
      )
      predictions
        .select(
          "location_id",
          "interval_start",
          "label",
          "prediction",
          "probability"
        )
        .orderBy("interval_start")
        .show(20, truncate = false)

      predictions.write
        .mode("overwrite")
        .json(s"$resultsPath/predictions")
      observations.write
        .mode("overwrite")
        .parquet(s"$resultsPath/observations")

      println("Historical prediction results saved successfully.")

      events.unpersist()

    } finally {
      spark.stop()
    }
  }
}
