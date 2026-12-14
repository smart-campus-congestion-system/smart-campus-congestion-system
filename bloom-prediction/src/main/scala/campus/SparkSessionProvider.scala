package campus

import org.apache.spark.sql.SparkSession

object SparkSessionProvider {

  def create(appName: String): SparkSession = {

    SparkSession
      .builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.driver.memory", "2g")
      .getOrCreate()

  }

}
