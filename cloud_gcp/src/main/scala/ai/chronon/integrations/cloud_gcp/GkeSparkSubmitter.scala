package ai.chronon.integrations.cloud_gcp

import ai.chronon.api.JobStatusType
import ai.chronon.integrations.cloud_k8s.K8sSparkSubmitter
import ai.chronon.spark.submission.JobSubmitterConstants._
import ai.chronon.spark.submission.{JobSubmitter, SparkJob}
import org.slf4j.LoggerFactory

import scala.annotation.tailrec

/** GCP/GKE entry point for running Chronon Spark batch jobs on the Spark Operator instead of the
  * Dataproc Jobs API.
  *
  * Exists because Dataproc runs a launcher process on the cluster master for every submitted job;
  * at our submission volume the master, not the workers, is the capacity limit. Submitting a
  * `SparkApplication` puts the driver in its own pod and removes the master from the path.
  *
  * Auth is ambient: `zipline run` already executes inside a GKE pod, so the fabric8 client picks up
  * the pod's mounted ServiceAccount token (see [[K8sSparkSubmitter]]). That requires the submitting
  * pod to run in the *same* cluster the job should land in.
  */
object GkeSparkSubmitter {
  @transient private lazy val logger = LoggerFactory.getLogger(getClass)

  private val DefaultNamespace = "default"
  // Must match the Chronon assembly's Spark/Scala build (0.6.x => Spark 3.5.3 / Scala 2.12).
  private val DefaultSparkVersion = "3.5.3"

  private val PollIntervalMs = 15000L
  // Generous because batch uploads can legitimately run for hours; the Airflow task timeout is the
  // real bound.
  private val DefaultTimeoutMs = 20 * 60 * 60 * 1000L

  def apply(): K8sSparkSubmitter = {
    val image = sys.env.getOrElse(
      SparkK8sImageEnvVar,
      throw new Exception(
        s"$SparkK8sImageEnvVar not set. It must reference a Spark image matching the Chronon " +
          s"assembly's Spark/Scala build.")
    )

    // Pod sizing and the GCS filesystem settings both come from the job's compiled config
    // (executionInfo.conf, per mode), so they are deliberately not configured here.
    new K8sSparkSubmitter(
      image = image,
      namespace = sys.env.getOrElse(SparkK8sNamespaceEnvVar, DefaultNamespace),
      sparkVersion = sys.env.getOrElse(SparkK8sSparkVersionEnvVar, DefaultSparkVersion),
      serviceAccount = sys.env.get(SparkK8sServiceAccountEnvVar).filter(_.trim.nonEmpty)
    )
  }

  /** Env vars the Chronon job reads at runtime. Mirrors what DataprocSubmitter.main passes, plus
    * the warehouse/artifact settings the batch and KV-upload paths need.
    */
  private[cloud_gcp] def jobEnvVars(env: Map[String, String] = sys.env.toMap): Map[String, String] =
    Seq(
      GcpProjectIdEnvVar,
      GcpRegionEnvVar,
      GcpBigtableInstanceIdEnvVar,
      EnableUploadKVClientEnvVar,
      "CLOUD_PROVIDER",
      "CUSTOMER_ID",
      "WAREHOUSE_BUCKET",
      "DELTA_WAREHOUSE_PATH",
      "ARTIFACT_PREFIX"
    ).flatMap(key => env.get(key).filter(_.trim.nonEmpty).map(key -> _)).toMap

  /** Blocks until the SparkApplication reaches a terminal state, so the caller's exit code is the
    * job result. `zipline run` is invoked from an Airflow task that treats a non-zero exit as
    * failure, and the batch DAG chains upload -> upload2kv on that signal — returning early would
    * let the downstream step read data the upstream job has not written yet.
    */
  @tailrec
  private[cloud_gcp] def waitForTerminalState(submitter: K8sSparkSubmitter,
                                              appName: String,
                                              deadlineMs: Long,
                                              sleepFn: Long => Unit = Thread.sleep,
                                              nowFn: () => Long = () => System.currentTimeMillis()): JobStatusType = {
    val status = submitter.status(appName)
    if (K8sSparkSubmitter.isTerminal(status)) {
      status
    } else if (nowFn() > deadlineMs) {
      throw new RuntimeException(
        s"SparkApplication $appName did not reach a terminal state before the timeout " +
          s"(last status: $status)")
    } else {
      logger.info(s"SparkApplication $appName status=$status; waiting...")
      sleepFn(PollIntervalMs)
      waitForTerminalState(submitter, appName, deadlineMs, sleepFn, nowFn)
    }
  }

  def main(args: Array[String]): Unit = {
    val jobTypeValue = JobSubmitter
      .getArgValue(args, JobTypeArgKeyword)
      .getOrElse(throw new Exception("Missing required argument: " + JobTypeArgKeyword))
    require(
      jobTypeValue.toLowerCase == SparkJobType,
      s"GkeSparkSubmitter only handles Spark jobs; got '$jobTypeValue'. Flink streaming still goes " +
        s"through DataprocSubmitter."
    )

    val jarUri = JobSubmitter
      .getArgValue(args, JarUriArgKeyword)
      .getOrElse(throw new Exception("Missing required argument: " + JarUriArgKeyword))
    val mainClass = JobSubmitter
      .getArgValue(args, MainClassKeyword)
      .getOrElse(throw new Exception("Missing required argument: " + MainClassKeyword))
    val jobId = JobSubmitter
      .getArgValue(args, JobIdArgKeyword)
      .getOrElse(throw new Exception("Missing required argument: " + JobIdArgKeyword))

    val submissionProps = Map(
      MainClass -> mainClass,
      JarURI -> jarUri,
      JobId -> jobId
    ) ++ JobSubmitter.getArgValue(args, AdditionalJarsUriArgKeyword).map(AdditionalJars -> _)

    val submitter = GkeSparkSubmitter()
    val appName = submitter.submit(
      jobType = SparkJob,
      submissionProperties = submissionProps,
      jobProperties = JobSubmitter.getModeConfigProperties(args).getOrElse(Map.empty),
      files = DataprocSubmitter.getDataprocFilesArgs(args),
      labels = Map.empty,
      envVars = jobEnvVars(),
      args = args: _*
    )

    logger.info(s"Submitted SparkApplication $appName")

    val status = waitForTerminalState(submitter, appName, System.currentTimeMillis() + DefaultTimeoutMs)
    if (status != JobStatusType.SUCCEEDED) {
      throw new RuntimeException(s"SparkApplication $appName finished with status $status")
    }
    logger.info(s"SparkApplication $appName succeeded")
  }
}
