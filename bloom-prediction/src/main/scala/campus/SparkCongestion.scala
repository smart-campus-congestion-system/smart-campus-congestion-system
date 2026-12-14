package campus
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object SparkCongestion {
  def buildObservations(events: DataFrame, locations: DataFrame): DataFrame = {
    val intervalEvents = events
      .withColumn("event_date", to_date(col("timestamp")))
      .withColumn("event_window", window(col("timestamp"), "15 minutes"))
      .groupBy(col("location_id"), col("event_date"), col("event_window"))
      .agg(
        sum(when(col("event_type") === "ENTRY", 1).otherwise(0)).cast("double").as("entries"),
        sum(when(col("event_type") === "EXIT", 1).otherwise(0)).cast("double").as("exits")
      )
      .withColumn("interval_start", col("event_window.start"))
      .drop("event_window")
      .withColumn("net_change", col("entries") - col("exits"))

    val orderedEvents = Window
      .partitionBy("location_id", "event_date")
      .orderBy("interval_start")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    intervalEvents
      .withColumn("estimated_occupancy", greatest(lit(0.0), sum(col("net_change")).over(orderedEvents)))
      .join(locations, Seq("location_id"), "left")
      .withColumn("occupancy_ratio", col("estimated_occupancy") / col("capacity"))
      .withColumn("congested", when(col("occupancy_ratio") >= 0.80, 1.0).otherwise(0.0))
  }
}
