package almaspot.jobs

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Job1 {

  /** Calcola l'efficienza delle aule in base alla presenza reale degli studenti rispetto a quella attesa. La presenza
    * reale viene stimata contando gli utenti connessi al WiFi durante l'orario del corso.
    * @param spark
    *   il SparkSession per eseguire le operazioni di DataFrame.
    * @param dfWifi
    *   i log delle connessioni WiFi, con timestamp, device_id, user_id e room_id.
    * @param dfSchedule
    *   i corsi con i rispettivi orari, data della settimana, aule e numero di studenti attesi.
    * @param jobType
    *   \- "nonopt" per eseguire solo la versione non ottimizzata, "opt" per eseguire solo la versione ottimizzata,
    *   "all" per eseguire entrambe le versioni e confrontare i tempi di esecuzione.
    */
  def run(spark: SparkSession, dfWifi: DataFrame, dfSchedule: DataFrame, jobType: String): DataFrame = {
    var finalResult: DataFrame = null

    // Versione 1: Non ottimizzata, con Shuffle e SortMergeJoin
    if (jobType == "nonopt" || jobType == "all") {
      println("\n=== Esecuzione Job 1 - Versione 1 (Non ottimizzato) ===")

      // Disabilito le ottimizzazioni automatiche di Spark
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
      spark.conf.set("spark.sql.adaptive.enabled", "false")

      val dfWifiV1 = dfWifi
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

      val dfEfficiencyV1 = dfJoinedV1
        .groupBy(
          col("course_id"),
          dfScheduleV1("room_id"),
          col("expected_students")
        )
        .agg(
          countDistinct("user_id").alias("real_students")
        )
        .withColumn(
          "occupancy_rate_pct",
          round((col("real_students") / col("expected_students")) * 100, 2)
        )
      // dfEfficiencyV1.orderBy(col("occupancy_rate_pct").asc).show(10)

      println("\nTest di velocità V1")
      val startV1 = System.currentTimeMillis()
      dfEfficiencyV1.write.format("noop").mode("overwrite").save()
      val endV1  = System.currentTimeMillis()
      val timeV1 = (endV1 - startV1) / 1000.0
      println(f"Tempo esecuzione V1: $timeV1%.2f secondi")

      println("\nSalvataggio del DataFrame V1 in CSV")
      dfEfficiencyV1
        .repartition(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("output_job1_nonopt")
      println("Salvataggio V1 completato")

      finalResult = dfEfficiencyV1
    }

    // Versione 2: Ottimizzata con Broadcast Join e Adaptive Query Execution
    if (jobType == "opt" || jobType == "all") {
      println("\n=== Esecuzione Job 1 - Versione 2 (Ottimizzata) ===")

      // Abilito le ottimizzazioni di Spark
      spark.conf.set("spark.sql.adaptive.enabled", "true")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760b")

      // Rimuovo le colonne inutilizzate
      val dfWifiV2 = dfWifi
        .select("timestamp", "user_id", "room_id")
        .withColumn("hour", hour(col("timestamp")))
        .withColumn("day_of_week_spark", dayofweek(col("timestamp")) - 2)
        .select("user_id", "room_id", "hour", "day_of_week_spark")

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

      // Two-Phase aggregation
      val dfUniqueUsers = dfJoinedV2.dropDuplicates("course_id", "user_id")
      val dfPresences   = dfUniqueUsers.groupBy("course_id").agg(count("user_id").alias("real_students"))

      // Left join sul risultato aggregato
      val dfEfficiencyV2 = dfScheduleV2
        .join(
          dfPresences,
          Seq("course_id"),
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

      // dfEfficiencyV2.select("course_id", "room_id", "expected_students", "real_students", "occupancy_rate_pct")
      // .orderBy(col("occupancy_rate_pct").asc).show(10)

      println("\nTest di velocità V2")
      val startV2 = System.currentTimeMillis()
      dfEfficiencyV2.write.format("noop").mode("overwrite").save()
      val endV2  = System.currentTimeMillis()
      val timeV2 = (endV2 - startV2) / 1000.0
      println(f"Tempo esecuzione V2: $timeV2%.2f secondi")

      println("\nSalvataggio del DataFrame in CSV")
      dfEfficiencyV2
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("output_job1_opt")
      println("Salvataggio V2 completato")

      finalResult = dfEfficiencyV2
    }

    if (finalResult == null) {
      throw new IllegalArgumentException(s"jobType non valido: $jobType")
    }

    finalResult
  }

}
