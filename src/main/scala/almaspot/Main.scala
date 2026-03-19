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
    *   - args(0): path to wifi_logs.csv (default: /home/jovyan/datasets/wifi_logs.csv)
    *   - args(1): path to course_schedule.csv (default: /home/jovyan/datasets/course_schedule.csv)
    *   - args(2): path to room_features.csv (default: /home/jovyan/datasets/room_features.csv)
    *   - args(3): job type to run (default: "all", options: "job1", "job2")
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
    val jobType = if (args.length > 1) args(1) else "all"

    println(s"AlmaSpot Pipeline started in: ${mode.toUpperCase}")

    val pathWifi     = Commons.getDatasetPath(mode, "wifi_logs.csv")
    val pathSchedule = Commons.getDatasetPath(mode, "course_schedule.csv")
    val pathFeatures = Commons.getDatasetPath(mode, "room_features.csv")

    val dfWifi: DataFrame     = spark.read.option("header", "true").option("inferSchema", "true").csv(pathWifi)
    val dfSchedule: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv(pathSchedule)
    val dfFeatures: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv(pathFeatures)

    val dfEfficiency = Job1.run(spark, dfWifi, dfSchedule, jobType)
    dfEfficiency.persist(StorageLevel.MEMORY_AND_DISK)
    Job2.run(spark, dfEfficiency, dfSchedule, dfFeatures)
    dfEfficiency.unpersist()

    spark.stop()
  }
}
