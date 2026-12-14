package amir

import java.time.LocalDateTime
import org.mongodb.scala.Document
import org.mongodb.scala.bson.BsonDateTime
import scala.util.Using

object Demo {
  import Campus._
  // Keep the standalone demo and offline checks independent of external files.
  private def sample(name: String): Vector[Array[String]] = {
    val names = Vector("Library", "Cafe", "Science Hall", "Gym", "Student Services",
      "Auditorium", "Engineering", "Arts")
    def location(i: Int) = f"L${i + 1}%02d"
    if (name == "locations") names.indices.map { i =>
      Array(location(i), names(i), (60 + i * 10).toString)
    }.toVector
    else {
      val start = LocalDateTime.of(2026, 5, 4, 8, 0)
      val events = Vector.tabulate(5000) { i =>
        val arrival = start.plusMinutes(i / 20)
        val departure = arrival.plusMinutes(25 + i % 17)
        def event(time: LocalDateTime, kind: String) =
          Array(s"$kind-$i", i.toString, location(i % names.size), time.toString, kind)
        Vector(event(arrival, "ENTRY"), event(departure, "EXIT"))
      }.flatten.sortBy(_(3))
      events :+ events.head // Exercise event ID deduplication.
    }
  }

  private def csv(name: String, useSample: Boolean): Vector[Array[String]] =
    if (useSample) sample(name)
    else Using.resource(scala.io.Source.fromFile(
      java.nio.file.Paths.get(sys.env("CAMPUS_DATA"), s"campus_$name.csv").toFile, "UTF-8")) {
      _.getLines().drop(1).map(_.split(",", -1)).toVector
    }

  def windows(limit: Int = Int.MaxValue, useSample: Boolean = !sys.env.contains("CAMPUS_DATA")): Seq[Document] = {
    val locations = csv("locations", useSample).map(a => a(0) -> (a(1), a(2).toInt)).toMap
    val groups = csv("events", useSample).take(limit).distinctBy(_(0)).groupBy { event =>
      val epoch = LocalDateTime.parse(event(3)).atZone(zone).toInstant.toEpochMilli
      (epoch / 300000 * 300000, event(2))
    }
    val now = BsonDateTime(System.currentTimeMillis())
    groups.toVector.sortBy(_._1).map { case ((start, loc), events) =>
      val (name, cap) = locations(loc)
      val entries = events.count(_(4) == "ENTRY").toLong
      val exits = events.count(_(4) == "EXIT").toLong
      Document("location_id" -> loc, "location_name" -> name, "capacity" -> cap,
        "window_start" -> BsonDateTime(start), "window_end" -> BsonDateTime(start + 300000),
        "batch_id" -> 0L, "processed_at" -> now, "entry_count" -> entries,
        "exit_count" -> exits, "total_events" -> (entries + exits), "net_flow" -> (entries - exits),
        "entry_pressure_ratio" -> entries.toDouble / cap, "congestion_indicator" -> band(entries, cap))
    }
  }

  def run(store: Storage): Unit = {
    val rows = windows()
    val cutoff = java.time.Instant.ofEpochMilli(time(rows.last, "window_start"))
      .atZone(zone).toLocalDate.atTime(12, 30).atZone(zone).toInstant.toEpochMilli
    store.initialize()
    store.seed(rows.filter(time(_, "window_end") <= cutoff))
    val latest = store.load().groupBy(id).values.map(_.last)
    latest.foreach { r =>
      val estimate = math.max(0L, number(r, "occupancy") + number(r, "net_flow"))
      store.savePrediction(r, estimate, time(r, "window_end") + 300000, "Demo · repeat last net flow")
    }
    val verified = store.load()
    val current = verified.groupBy(id).values.map(_.last)
    require(current.size == latest.size && current.forall(_.contains("predicted_occupancy")),
      "Missing saved demo forecasts")
    println(s"Verified ${verified.size} windows and ${current.size} facility forecasts in MongoDB")
  }

  def main(args: Array[String]): Unit = Using.resource(client()) { c =>
    run(new Storage(c.getDatabase(database + "_demo")))
  }
}
