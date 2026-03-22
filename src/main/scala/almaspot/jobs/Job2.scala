package almaspot.jobs

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import almaspot.utils.Commons.getVelocityAndCSV

/** Job2: ghost course analysis and energy waste estimation.
  *
  * Goal: identify "ghost courses" (occupancy < 10%) and estimate energy waste based on room features and course
  * duration.
  */
object Job2 {

  /** Version 1: baseline implementation with multiple joins and global shuffle.
    *
    * @param spark
    *   SparkSession for distributed processing
    * @param dfEfficiency
    *   DataFrame with course_id, room_id, occupancy_rate_pct
    * @param dfSchedule
    *   DataFrame with course_id, start_time, end_time
    * @param dfFeatures
    *   DataFrame with room_id, sq_meters, energy_class
    * @param mode
    *   Execution mode (e.g., "local", "remote", "shared") for logging purposes.
    */
  def runV1(
      spark: SparkSession,
      dfEfficiency: DataFrame,
      dfSchedule: DataFrame,
      dfFeatures: DataFrame,
      mode: String
  ): Unit = {
    import spark.implicits._
    println("\n=== Esecuzione job 2 - versione 1 (non ottimizzato) ===")

    val rddEfficiency = dfEfficiency.rdd.map(row =>
      (
        (row.getAs[String]("course_id"), row.getAs[String]("room_id"), row.getAs[Int]("start_h")),
        row.getAs[Double]("occupancy_rate_pct")
      )
    )

    val rddSchedulePair = dfSchedule
      .select(
        col("course_id"),
        col("room_id"),
        hour(col("start_time")).alias("start_h"),
        hour(col("end_time")).alias("end_h")
      )
      .rdd
      .map { row =>
        val start = row.getAs[Int]("start_h")
        val end   = row.getAs[Int]("end_h")
        ((row.getAs[String]("course_id"), row.getAs[String]("room_id"), start), end - start)
      }

    val rddFeaturesPair = dfFeatures.rdd.map { row =>
      (row.getAs[String]("room_id"), (row.getAs[Int]("sq_meters"), row.getAs[String]("energy_class")))
    }

    // pushdown corsi < 10% presenze
    val rddGhostCourses = rddEfficiency.filter { case (_, pct) => pct < 10.0 }

    val joined1 = rddGhostCourses
      .join(rddSchedulePair)
      // roomid nuova chiave
      .map { case ((cId, rId, sH), (_, duration)) => (rId, (cId, duration)) }

    val joined2 = joined1.join(rddFeaturesPair)

    val rddWaste = joined2.map { case (roomId, ((courseId, duration), (sqM, enClass))) =>
      val multiplier = enClass match { case "A" => 1; case "C" => 2; case _ => 3 }
      val wastedKwh  = (sqM * duration * multiplier).toDouble
      (wastedKwh, courseId, roomId) // KWh chiave ordinamento
    }

    val dfWaste = rddWaste
      .map { case (wastedKwh, courseId, roomId) =>
        (courseId, roomId, wastedKwh)
      }
      .toDF("course_id", "room_id", "wasted_kwh")

    getVelocityAndCSV(dfWaste, mode, "2", opt = false)
  }

  /** Version 2: optimized implementation with broadcast variables and reduced shuffling.
    *
    * @param spark
    *   SparkSession for distributed processing
    * @param dfEfficiency
    *   DataFrame with course_id, room_id, occupancy_rate_pct
    * @param dfSchedule
    *   DataFrame with course_id, start_time, end_time
    * @param dfFeatures
    *   DataFrame with room_id, sq_meters, energy_class
    * @param mode
    *   Execution mode (e.g., "local", "remote", "shared") for logging purposes.
    */
  def runV2(
      spark: SparkSession,
      dfEfficiency: DataFrame,
      dfSchedule: DataFrame,
      dfFeatures: DataFrame,
      mode: String
  ): Unit = {
    import spark.implicits._
    val sc = spark.sparkContext
    println("\n=== Esecuzione job 2 - versione 2 (ottimizzata) ===")

    // accumulatore per spreco (no reduce globale)
    val totalWastedAcc = sc.doubleAccumulator("TotalWastedKwh")

    val rddEfficiency = dfEfficiency.rdd.map(row =>
      (
        (row.getAs[String]("course_id"), row.getAs[String]("room_id"), row.getAs[Int]("start_h")),
        row.getAs[Double]("occupancy_rate_pct")
      )
    )
    val rddGhostCourses = rddEfficiency.filter { case (_, pct) => pct < 10.0 }

    val dictScheduleDuration = dfSchedule
      .select(
        col("course_id"),
        col("room_id"),
        hour(col("start_time")).alias("start_h"),
        hour(col("end_time")).alias("end_h")
      )
      .rdd
      .map { row =>
        val start = row.getAs[Int]("start_h")
        val end   = row.getAs[Int]("end_h")
        ((row.getAs[String]("course_id"), row.getAs[String]("room_id"), start), end - start)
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
    val rddWaste = rddGhostCourses.map { case ((courseId, roomId, startH), _) =>
      val (sqM, enClass) = bcFeatures.value.getOrElse(roomId, (0, "D"))
      val duration       = bcScheduleDuration.value.getOrElse((courseId, roomId, startH), 0)

      val multiplier = enClass match { case "A" => 1; case "C" => 2; case _ => 3 }
      val wastedKwh  = (sqM * duration * multiplier).toDouble
      totalWastedAcc.add(wastedKwh)

      (wastedKwh, courseId, roomId)
    }

    val dfWaste = rddWaste
      .map { case (wastedKwh, courseId, roomId) =>
        (courseId, roomId, wastedKwh)
      }
      .toDF("course_id", "room_id", "wasted_kwh")

    getVelocityAndCSV(dfWaste, mode, "2", opt = true)
  }
}
