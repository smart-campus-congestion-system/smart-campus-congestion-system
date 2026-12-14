package campus

import java.util.Date
import java.time.ZoneId
import scala.collection.JavaConverters._
import com.mongodb.client.MongoClients
import com.mongodb.client.model.ReplaceOptions
import org.apache.spark.ml.classification.DecisionTreeClassificationModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.functions._
import org.bson.Document

/** Score a completed replay. Use a fresh topic and database per dataset. */
object PublishForecasts {
  def main(args: Array[String]): Unit = {
    val spark = SparkSessionProvider.create("Campus scoring")
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
    val mongo = MongoClients.create(sys.env("MONGODB_URI"))
    try {
      val db = mongo.getDatabase(sys.env("MONGODB_DATABASE"))
      val rows = db.getCollection(sys.env("MONGODB_COLLECTION")).find().iterator().asScala.toVector
      require(rows.nonEmpty, "No completed Spark windows")
      val topic = sys.env("KAFKA_TOPIC")
      val ids = spark.read.format("kafka")
        .option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS"))
        .option("subscribe", topic).option("startingOffsets", "earliest").load()
        .selectExpr("get_json_object(CAST(value AS STRING), '$.event_id')")
        .as[String].collect()
      require(!ids.contains(null) && ids.distinct.length == rows.map(_.getLong("total_events").longValue).sum,
        "Kafka IDs and Spark totals disagree")
      val bloom = new BloomFilter(ids.length)
      val hits = ids.count { id =>
        val seen = bloom.mightContain(id)
        bloom.add(id)
        seen
      }
      val upsert = new ReplaceOptions().upsert(true)
      val stats = new Document("events", Int.box(ids.length))
        .append("possible_duplicates", Int.box(hits))
        .append("exact_duplicates", Int.box(ids.length - ids.distinct.length))
        .append("estimated_fpp", Double.box(bloom.estimatedFalsePositiveRate(ids.distinct.length)))
      db.getCollection("bloom_results").replaceOne(new Document("_id", topic),
        new Document("_id", topic).append("processed_at", new Date()).append("results", stats), upsert)
      println(stats.toJson)

      // Reconstruct the training features from 5-minute upserts, resetting each local day.
      val zone = ZoneId.of(sys.env("CAMPUS_TIMEZONE"))
      val latest = rows.groupBy(_.getString("location_id")).map {
        case (id, rs) => id -> rs.maxBy(_.getDate("window_start").getTime)
      }
      val inputs = latest.toSeq.map { case (id, last) =>
        val t = last.getDate("window_start").toInstant.atZone(zone)
        val start = t.withMinute(t.getMinute / 15 * 15)
        val day = rows.filter(r => r.getString("location_id") == id &&
          r.getDate("window_start").toInstant.atZone(zone).toLocalDate == t.toLocalDate)
        val interval = day.filterNot(_.getDate("window_start").toInstant.isBefore(start.toInstant))
        val capacity = last.getInteger("capacity").doubleValue
        val occupancy = math.max(0.0, day.map(_.getLong("net_flow").doubleValue).sum)
        (id, t.getHour.toDouble, (t.getDayOfWeek.getValue % 7 + 1).toDouble,
          interval.map(_.getLong("entry_count").doubleValue).sum,
          interval.map(_.getLong("exit_count").doubleValue).sum,
          occupancy, occupancy / capacity, capacity, start.plusMinutes(15).toInstant.toEpochMilli)
      }.toDF("location_id","hour","day_of_week","entries","exits","estimated_occupancy",
        "occupancy_ratio","capacity","target")
      val assembler = VectorAssembler.load(args.head + "/models/vector-assembler")
      val model = DecisionTreeClassificationModel.load(args.head + "/models/decision-tree")
      val scored = model.transform(assembler.transform(inputs)).collect()
      require(scored.length == latest.size && model.numClasses == 2)
      scored.foreach { row =>
        val id = row.getAs[String]("location_id")
        val last = latest(id)
        val key = new Document("location_id", id).append("window_start", last.getDate("window_start"))
        val doc = new Document(key).append("source_processed_at", last.getDate("processed_at"))
          .append("model", "Decision Tree (80% threshold, next 15 min)")
          .append("predicted_level", if (row.getAs[Double]("prediction") == 1.0) "HIGH" else "BELOW 80%")
          .append("target", new Date(row.getAs[Long]("target")))
        db.getCollection("predictions").replaceOne(key, doc, upsert)
      }
      println(s"Published ${scored.length} facility classifications")
    } finally {
      mongo.close()
      spark.stop()
    }
  }
}
