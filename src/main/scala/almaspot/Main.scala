package almaspot

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel

import almaspot.jobs.{Job1, Job2}

object Main {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName("AlmaSpot_BigData_Pipeline")
      // Per testare in locale (fuori dal cluster) decommentare la riga sotto.
      // .master("local[*]")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    // Se non vengono passati argomenti, usa di default i percorsi di Docker
    val pathWifi     = if (args.length > 0) args(0) else "/home/jovyan/datasets/wifi_logs.csv"
    val pathSchedule = if (args.length > 1) args(1) else "/home/jovyan/datasets/course_schedule.csv"
    val pathFeatures = if (args.length > 2) args(2) else "/home/jovyan/datasets/room_features.csv"

    val jobType      = if (args.length > 3) args(3) else "all"

    val dfWifi: DataFrame     = spark.read.option("header", "true").option("inferSchema", "true").csv(pathWifi)
    val dfSchedule: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv(pathSchedule)
    val dfFeatures: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv(pathFeatures)

    Job1.run(spark, dfWifi, dfSchedule, jobType)
    // val dfEfficiency = Job1.run(spark, dfWifi, dfSchedule)
    // dfEfficiency.persist(StorageLevel.MEMORY_AND_DISK)
    // Job2.run(spark, dfEfficiency, dfSchedule, dfFeatures)
    // dfEfficiency.unpersist()

    scala.io.StdIn.readLine()
    spark.stop()
  }
}
