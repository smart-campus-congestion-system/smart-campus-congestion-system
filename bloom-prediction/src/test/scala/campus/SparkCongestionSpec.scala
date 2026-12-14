package campus

import java.sql.Timestamp

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

final class SparkCongestionSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("SparkCongestionTest")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  test("SparkCongestion aggregates events into 15-minute observations") {
    val currentSpark = spark
    import currentSpark.implicits._

    val events = Seq(
      ("e1", "s1", "L01", Timestamp.valueOf("2026-11-01 08:00:00"), "ENTRY"),
      ("e2", "s2", "L01", Timestamp.valueOf("2026-11-01 08:05:00"), "ENTRY"),
      ("e3", "s1", "L01", Timestamp.valueOf("2026-11-01 08:16:00"), "EXIT")
    ).toDF(
      "event_id",
      "student_id",
      "location_id",
      "timestamp",
      "event_type"
    )

    val locations = Seq(
      ("L01", "Main Cafeteria", 2.0)
    ).toDF(
      "location_id",
      "location_name",
      "capacity"
    )

    val result = SparkCongestion.buildObservations(events, locations)

    val rows = result
      .orderBy("interval_start")
      .select("entries", "exits", "estimated_occupancy", "occupancy_ratio", "congested")
      .collect()

    assert(rows.length == 2)
    assert(rows(0).getAs[Double]("entries") == 2.0)
    assert(rows(0).getAs[Double]("exits") == 0.0)
    assert(rows(0).getAs[Double]("estimated_occupancy") == 2.0)
    assert(rows(0).getAs[Double]("occupancy_ratio") == 1.0)
    assert(rows(0).getAs[Double]("congested") == 1.0)

    assert(rows(1).getAs[Double]("entries") == 0.0)
    assert(rows(1).getAs[Double]("exits") == 1.0)
    assert(rows(1).getAs[Double]("estimated_occupancy") == 1.0)
    assert(rows(1).getAs[Double]("occupancy_ratio") == 0.5)
    assert(rows(1).getAs[Double]("congested") == 0.0)
  }

  test("SparkCongestion resets occupancy at the start of each day") {
    val currentSpark = spark
    import currentSpark.implicits._

    val events = Seq(
      ("e1", "s1", "L01", Timestamp.valueOf("2026-11-01 08:00:00"), "ENTRY"),
      ("e2", "s2", "L01", Timestamp.valueOf("2026-11-02 08:00:00"), "ENTRY")
    ).toDF("event_id", "student_id", "location_id", "timestamp", "event_type")

    val locations = Seq(("L01", "Main Cafeteria", 10.0))
      .toDF("location_id", "location_name", "capacity")

    val result = SparkCongestion.buildObservations(events, locations)
      .orderBy("event_date")
      .select("event_date", "estimated_occupancy")
      .collect()

    assert(result.length == 2)
    assert(result.map(_.getAs[Double]("estimated_occupancy")).toSeq == Seq(1.0, 1.0))
  }
}
