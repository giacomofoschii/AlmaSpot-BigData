package almaspot.jobs

import almaspot.utils.Commons.getVelocityAndCSV
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Job1: classroom efficiency analysis based on Wi-Fi presence.
  *
  * Goal: calculate the efficiency of classrooms based on the actual presence of students, estimated by counting the
  * users connected to Wi-Fi during course hours, compared to the expected presence.
  */
object Job1 {

  /** Version 1: baseline implementation without optimizations, relying on standard joins and shuffles.
    *
    * @param spark
    *   SparkSession for distributed processing
    * @param dfWifi
    *   DataFrame with Wi-Fi connection logs (timestamp, user_id, room_id)
    * @param dfSchedule
    *   DataFrame with course schedules (course_id, room_id, day_of_week, start_time, end_time, expected_students)
    * @param mode
    *   Execution mode (e.g., "local", "remote", "shared") for logging purposes.
    * @return
    *   DataFrame with course_id, room_id, expected_students, real_students, occupancy_rate_pct
    */
  def runV1(spark: SparkSession, dfWifi: DataFrame, dfSchedule: DataFrame, mode: String): DataFrame = {
    // Versione 1: Non ottimizzata, con Shuffle e SortMergeJoin
    println("\n=== Esecuzione job 1 - versione 1 (non ottimizzato) ===")

    // Disabilito le ottimizzazioni automatiche di Spark
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    val dfWifiV1 = dfWifi
      .withColumn("date", to_date(col("timestamp")))
      .withColumn("hour", hour(col("timestamp")))
      .withColumn("day_of_week_spark", dayofweek(col("timestamp")) - 2)

    val dfScheduleV1 = dfSchedule
      .withColumn("start_hour", hour(col("start_time")))
      .withColumn("end_hour", hour(col("end_time")))

    val joinConditionsV1 =
      (dfScheduleV1("room_id") === dfWifiV1("room_id")) &&
        (dfScheduleV1("day_of_week") === dfWifiV1("day_of_week_spark")) &&
        (dfScheduleV1("start_hour") <= dfWifiV1("hour")) &&
        (dfScheduleV1("end_hour") > dfWifiV1("hour"))

    // Left join per tenere traccia anche dei corsi con zero affluenza
    val dfJoinedV1 = dfScheduleV1.join(dfWifiV1, joinConditionsV1, "left")

    val dfDailyPresences = dfJoinedV1
      .groupBy(col("course_id"), dfScheduleV1("room_id"), col("expected_students"), col("date"), col("start_hour"))
      .agg(countDistinct("user_id").alias("daily_students"))

    val dfEfficiencyV1 = dfDailyPresences
      .groupBy("course_id", "room_id", "expected_students", "start_hour")
      .agg(avg("daily_students").alias("real_students"))
      .withColumn("occupancy_rate_pct", round((col("real_students") / col("expected_students")) * 100, 2))
      .withColumnRenamed("start_hour", "start_h")
      .select("course_id", "room_id", "start_h", "expected_students", "real_students", "occupancy_rate_pct")

    getVelocityAndCSV(dfEfficiencyV1, mode, "1", opt = false)

    dfEfficiencyV1
  }

  /** Version 2: Optimized implementation using Broadcast Joins and targeted column pruning.
    *
    * @param spark
    *   SparkSession for distributed processing
    * @param dfWifi
    *   DataFrame with Wi-Fi connection logs (timestamp, user_id, room_id)
    * @param dfSchedule
    *   DataFrame with course schedules (course_id, room_id, day_of_week, start_time, end_time, expected_students)
    * @param mode
    *   Execution mode (e.g., "local", "remote", "shared") for logging purposes.
    * @return
    *   DataFrame with course_id, room_id, expected_students, real_students, occupancy_rate_pct
    */
  def runV2(spark: SparkSession, dfWifi: DataFrame, dfSchedule: DataFrame, mode: String): DataFrame = {
    println("\n=== Esecuzione job 1 - versione 2 (ottimizzata) ===")

    // Abilito le ottimizzazioni di Spark
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760b")

    // Rimuovo le colonne inutilizzate
    val dfWifiV2 = dfWifi
      .select("timestamp", "user_id", "room_id")
      .withColumn("date", to_date(col("timestamp")))
      .withColumn("hour", hour(col("timestamp")))
      .withColumn("day_of_week_spark", dayofweek(col("timestamp")) - 2)
      .select("user_id", "room_id", "date", "hour", "day_of_week_spark")

    val dfScheduleV2 = dfSchedule
      .withColumn("start_hour", hour(col("start_time")))
      .withColumn("end_hour", hour(col("end_time")))
      .select("course_id", "room_id", "day_of_week", "start_hour", "end_hour", "expected_students")

    val joinConditionsV2 =
      (dfWifiV2("room_id") === dfScheduleV2("room_id")) &&
        (dfWifiV2("day_of_week_spark") === dfScheduleV2("day_of_week")) &&
        (dfWifiV2("hour") >= dfScheduleV2("start_hour")) &&
        (dfWifiV2("hour") < dfScheduleV2("end_hour"))

    // Inner join in Broadcast
    val dfJoinedV2 = dfWifiV2
      .join(
        broadcast(dfScheduleV2),
        joinConditionsV2,
        "inner"
      )
      .drop(dfScheduleV2("room_id"))

    val dfUniqueUsers = dfJoinedV2.dropDuplicates("course_id", "room_id", "expected_students", "date", "user_id")

    // Two-Phase aggregation
    val dfDailyPresences = dfUniqueUsers
      .groupBy("course_id", "room_id", "expected_students", "date", "start_hour")
      .agg(count("user_id").alias("daily_students"))
    val dfPresences = dfDailyPresences
      .groupBy("course_id", "room_id", "expected_students", "start_hour")
      .agg(avg("daily_students").alias("real_students"))

    // Left join sul risultato aggregato
    val dfEfficiencyV2 = dfScheduleV2
      .join(
        dfPresences,
        Seq("course_id", "room_id", "expected_students", "start_hour"),
        "left"
      )
      .withColumn(
        "real_students_clean",
        coalesce(col("real_students"), lit(0))
      )
      .withColumn(
        "occupancy_rate_pct",
        round((col("real_students_clean") / col("expected_students")) * 100, 2)
      )
      .drop("real_students")
      .withColumnRenamed("real_students_clean", "real_students")
      .withColumnRenamed("start_hour", "start_h")
      .select("course_id", "room_id", "start_h", "expected_students", "real_students", "occupancy_rate_pct")

    getVelocityAndCSV(dfEfficiencyV2, mode, "1", opt = true)

    dfEfficiencyV2
  }
}
