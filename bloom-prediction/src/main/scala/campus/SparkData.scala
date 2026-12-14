package campus
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object SparkData {
  def readEvents(spark: SparkSession, path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)
      .select(
        trim(col("event_id")).as("event_id"),
        trim(col("student_id")).as("student_id"),
        trim(col("location_id")).as("location_id"),
        to_timestamp(col("timestamp")).as("timestamp"),
        upper(trim(col("event_type"))).as("event_type")
      )
      .filter(col("event_id").isNotNull && col("timestamp").isNotNull)
  }

  def readLocations(spark: SparkSession, path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)
      .select(
        trim(col("location_id")).as("location_id"),
        trim(col("location_name")).as("location_name"),
        col("capacity").cast("double").as("capacity")
      )
  }
}