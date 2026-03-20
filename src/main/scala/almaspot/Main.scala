package almaspot

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import almaspot.jobs.{Job1, Job2}
import almaspot.utils.Commons
import scala.language.postfixOps

/** Main entry point for the AlmaSpot Big Data Pipeline.
  */
object Main {

  /** Main method to execute the pipeline.
    *
    * @param args
    *   command-line arguments for input file paths and job type.
    *   - args(0): mode (e.g., "local", "cluster")
    *   - args(1): job type ("no-opt" for non-optimized, "opt" for optimized)
    */
  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName("AlmaSpot_BigData_Pipeline")
      // Per testare in locale (fuori dal cluster) decommentare la riga sotto.
      // .master("local[*]")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    // (default: "local")
    val mode    = if (args.length > 0) args(0) else "local"
    val jobType = if (args.length > 1) args(1) else "opt"

    println(s"AlmaSpot Pipeline started in: ${mode.toUpperCase}, mode: ${jobType.toUpperCase}")

    val pathWifi     = Commons.getDatasetPath(mode, "wifi_logs.csv")
    val pathSchedule = Commons.getDatasetPath(mode, "course_schedule.csv")
    val pathFeatures = Commons.getDatasetPath(mode, "room_features.csv")

    val dfWifi: DataFrame     = spark.read.option("header", "true").option("inferSchema", "true").csv(pathWifi)
    val dfSchedule: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv(pathSchedule)
    val dfFeatures: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv(pathFeatures)

    if (jobType == "no-opt") {
      Job1.runV1(spark, dfWifi, dfSchedule, mode)
      val dfEfficiency = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(Commons.getDatasetPath(mode, "output_job1_no-opt"))
      Job2.runV1(spark, dfEfficiency, dfSchedule, dfFeatures, mode)
    } else if (jobType == "opt") {
      Job1.runV2(spark, dfWifi, dfSchedule, mode)
      val dfEfficiency = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(Commons.getDatasetPath(mode, "output_job1_opt"))
      Job2.runV2(spark, dfEfficiency, dfSchedule, dfFeatures, mode)
    } else {
      println(s"Tipo di job non riconosciuto: $jobType. Opzioni valide: 'no-opt', 'opt'.")
    }

    spark.stop()
  }
}
