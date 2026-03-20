package almaspot.utils

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, sum}
import org.apache.spark.storage.StorageLevel

/** Utility object for common functions used across different jobs.
  */
object Commons {

  /** Returns the appropriate dataset path based on the specified mode and file name.
    *
    * @param mode
    *   the mode of operation (e.g., "local", "remote", "shared").
    * @param fileName
    *   the name of the dataset file.
    * @return
    *   full path to the dataset based on the mode.
    */
  def getDatasetPath(mode: String, fileName: String): String =
    mode.toLowerCase match {
      case "local" =>
        s"file://${Config.localBaseDir}/$fileName"
      case "remote" =>
        s"s3a://${Config.s3BucketName}/$fileName"
      case "shared" =>
        s"s3a://${Config.s3SharedBucketName}/$fileName"
      case _ =>
        fileName
    }

  /** Utility function to measure the execution time of a DataFrame action and save the results to a CSV file. It also
    * prints the top 10 courses based on occupancy rate or energy waste, depending on the job number.
    *
    * @param df
    *   the DataFrame to be processed and saved.
    * @param mode
    *   the execution mode (e.g., "local", "remote", "shared").
    * @param jobNumber
    *   the identifier for the job (e.g., "1" occupancy, "2" energy waste).
    * @param opt
    *   a boolean flag indicating whether the DataFrame is from an optimized version of the job.
    */
  def getVelocityAndCSV(df: DataFrame, mode: String, jobNumber: String, opt: Boolean): Unit = {
    df.persist(StorageLevel.MEMORY_AND_DISK)

    val start = System.currentTimeMillis()
    df.write.format("noop").mode("overwrite").save()
    val end = System.currentTimeMillis()
    println(f"Job$jobNumber - Tempo di elaborazione: ${(end - start) / 1000.0}%.2f secondi")

    if (jobNumber == "1") {
      println("\nTop 10 corsi meno frequentati:")
      df.orderBy(col("occupancy_rate_pct").asc).show(10)
    } else if (jobNumber == "2") {
      println(s"Corsi fantasma trovati: ${df.count()}")
      // totale con agg(sum) nativo del DataFrame
      val totalWasted = df.agg(sum("wasted_kwh")).first().getAs[Double](0)
      println(f"Spreco energetico totale: $totalWasted%.2f kWh")

      println("\nTop 10 corsi con piu' spreco:")
      df.orderBy(col("wasted_kwh").desc).show(10)
    }

    var out = "";
    if (opt)
      out = "opt"
    else
      out = "no-opt"
    val outputPath = Commons.getDatasetPath(mode, s"output_job${jobNumber}_$out")
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(outputPath)

    df.unpersist()
  }
}
