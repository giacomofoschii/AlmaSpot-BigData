package almaspot.jobs

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, hour}
import org.apache.spark.storage.StorageLevel

/** Job2: Ghost course analysis and energy waste estimation.
  *
  * Goal: Identify "ghost courses" (occupancy < 10%) and estimate energy waste based on room features and course
  * duration.
  */
object Job2 {

  /** Run the ghost course analysis and energy waste estimation.
    *
    * @param spark
    *   SparkSession for distributed processing
    * @param dfEfficiency
    *   DataFrame with course_id, room_id, occupancy_rate_pct
    * @param dfSchedule
    *   DataFrame with course_id, start_time, end_time
    * @param dfFeatures
    *   DataFrame with room_id, sq_meters, energy_class
    */
  def run(
      spark: SparkSession,
      dfEfficiency: DataFrame,
      dfSchedule: DataFrame,
      dfFeatures: DataFrame
  ): Unit = {
    val startV1 = System.currentTimeMillis()
    runV1(dfEfficiency, dfSchedule, dfFeatures)
    val endV1 = System.currentTimeMillis()

    println(s"\nTempo di esecuzione V1: ${(endV1 - startV1) / 1000.0} secondi")

    val startV2 = System.currentTimeMillis()
    runV2(spark, dfEfficiency, dfSchedule, dfFeatures)
    val endV2 = System.currentTimeMillis()

    println(s"\nTempo di esecuzione V2: ${(endV2 - startV2) / 1000.0} secondi")
  }

  /** Version 1: Baseline implementation with multiple joins and global shuffle.
    *
    * @param dfEfficiency
    *   DataFrame with course_id, room_id, occupancy_rate_pct
    * @param dfSchedule
    *   DataFrame with course_id, start_time, end_time
    * @param dfFeatures
    *   DataFrame with room_id, sq_meters, energy_class
    */
  private def runV1(
      dfEfficiency: DataFrame,
      dfSchedule: DataFrame,
      dfFeatures: DataFrame
  ): Unit = {
    val rddEfficiency = dfEfficiency.rdd.map(row =>
      (row.getAs[String]("course_id"), (row.getAs[String]("room_id"), row.getAs[Double]("occupancy_rate_pct")))
    )

    val rddSchedulePair = dfSchedule
      .select(col("course_id"), hour(col("start_time")).alias("start_h"), hour(col("end_time")).alias("end_h"))
      .rdd
      .map { row =>
        val start = row.getAs[Int]("start_h")
        val end   = row.getAs[Int]("end_h")
        (row.getAs[String]("course_id"), end - start)
      }

    val rddFeaturesPair = dfFeatures.rdd.map { row =>
      (row.getAs[String]("room_id"), (row.getAs[Int]("sq_meters"), row.getAs[String]("energy_class")))
    }

    // pushdown corsi < 10% presenze
    val rddGhostCourses = rddEfficiency.filter { case (_, (_, pct)) => pct < 10.0 }

    val joined1 = rddGhostCourses
      .join(rddSchedulePair)
      // roomid nuova chiave
      .map { case (cId, ((rId, _), duration)) => (rId, (cId, duration)) }

    val joined2 = joined1.join(rddFeaturesPair)

    val rddWaste = joined2.map { case (_, ((courseId, duration), (sqM, enClass))) =>
      val multiplier = enClass match { case "A" => 1; case "C" => 2; case _ => 3 }
      val wastedKwh  = (sqM * duration * multiplier).toDouble
      (wastedKwh, courseId) // KWh chiave ordinamento
    }

    // no caching e
    // reduce esplicito shuffle globale
    val totalWasted = rddWaste.map(_._1).fold(0.0)(_ + _)
    val ghostCount  = rddWaste.count()

    println(s"Corsi fantasma trovati: $ghostCount")
    println(f"Spreco energetico totale: $totalWasted%.2f kWh")

    // shuffle massivo
    val topWasters = rddWaste.sortByKey(ascending = false).take(10)

    println("\nTop 10 corsi con piu' spreco (V1):")
    topWasters.zipWithIndex.foreach { case ((waste, courseId), idx) =>
      println(f"${idx + 1}. Corso: $courseId | Spreco: $waste%.2f kWh")
    }
  }

  /** Version 2: Optimized implementation with broadcast variables and reduced shuffling.
    *
    * @param spark
    *   SparkSession for distributed processing
    * @param dfEfficiency
    *   DataFrame with course_id, room_id, occupancy_rate_pct
    * @param dfSchedule
    *   DataFrame with course_id, start_time, end_time
    * @param dfFeatures
    *   DataFrame with room_id, sq_meters, energy_class
    */
  private def runV2(
      spark: SparkSession,
      dfEfficiency: DataFrame,
      dfSchedule: DataFrame,
      dfFeatures: DataFrame
  ): Unit = {
    val sc = spark.sparkContext

    // accumulatore per spreco (no reduce globale)
    val totalWastedAcc = sc.doubleAccumulator("TotalWastedKwh")

    val rddEfficiency = dfEfficiency.rdd.map(row =>
      (row.getAs[String]("course_id"), (row.getAs[String]("room_id"), row.getAs[Double]("occupancy_rate_pct")))
    )
    val rddGhostCourses = rddEfficiency.filter { case (_, (_, pct)) => pct < 10.0 }

    val dictScheduleDuration = dfSchedule
      .select(col("course_id"), hour(col("start_time")).alias("start_h"), hour(col("end_time")).alias("end_h"))
      .rdd
      .map { row =>
        val start = row.getAs[Int]("start_h")
        val end   = row.getAs[Int]("end_h")
        (row.getAs[String]("course_id"), end - start)
      }
      .collectAsMap()

    val dictFeatures = dfFeatures.rdd
      .map { row =>
        (row.getAs[String]("room_id"), (row.getAs[Int]("sq_meters"), row.getAs[String]("energy_class")))
      }
      .collectAsMap()

    // broadcast variabili ai worker
    val bcScheduleDuration = sc.broadcast(dictScheduleDuration)
    val bcFeatures         = sc.broadcast(dictFeatures)

    // incrocio dati in memoria no shuffle
    val rddWaste = rddGhostCourses.map { case (courseId, (roomId, _)) =>
      val (sqM, enClass) = bcFeatures.value.getOrElse(roomId, (0, "D"))
      val duration       = bcScheduleDuration.value.getOrElse(courseId, 0)

      val multiplier = enClass match { case "A" => 1; case "C" => 2; case _ => 3 }
      val wastedKwh  = (sqM * duration * multiplier).toDouble
      totalWastedAcc.add(wastedKwh)

      (wastedKwh, courseId)
    }

    rddWaste.persist(StorageLevel.MEMORY_AND_DISK)
    val ghostCount = rddWaste.count()

    println(s"Corsi fantasma trovati: $ghostCount")
    // lettura dal drive
    println(f"Spreco energetico totale: ${totalWastedAcc.value}%.2f kWh")

    // top 10 su ogni partizione uniti sul driver
    val topWasters = rddWaste.takeOrdered(10)(Ordering.by[(Double, String), Double](_._1).reverse)

    println("\nTop 10 corsi con piu' spreco (V2):")
    topWasters.zipWithIndex.foreach { case ((waste, courseId), idx) =>
      println(f"${idx + 1}. Corso: $courseId | Spreco: $waste%.2f kWh")
    }

    rddWaste.unpersist()
  }
}
