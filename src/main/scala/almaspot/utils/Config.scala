package almaspot.utils

/** Configuration object containing constants for dataset paths and bucket names.
  */
object Config {
  val localBaseDir: String = "/home/jovyan/datasets"

  val s3BucketName: String = "almaspot-bigdata/datasets"

  val s3SharedBucketName: String = "almaspot-bigdata/datasets"
}
