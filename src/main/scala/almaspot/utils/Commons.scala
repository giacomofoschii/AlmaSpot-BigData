package almaspot.utils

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
}
