package ai.chronon.integrations.cloud_k8s

import ai.chronon.api.JobStatusType
import ai.chronon.spark.submission.JobSubmitterConstants.{AdditionalJars, JarURI, JobId, MainClass}
import ai.chronon.spark.submission.{JobSubmitter, JobType, SparkJob}
import io.fabric8.kubernetes.api.model.GenericKubernetesResource
import io.fabric8.kubernetes.client.dsl.base.CustomResourceDefinitionContext
import io.fabric8.kubernetes.client.{Config, KubernetesClientBuilder}
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._

/** Cloud-agnostic Spark job submitter for Kubernetes clusters running the Spark Operator.
  *
  * Submits a `SparkApplication` CR instead of going through a cloud-managed Spark service. The
  * motivation is that the Dataproc Jobs API starts a launcher process on the cluster master for
  * every job; with hundreds of daily submissions that master becomes a capacity bottleneck and a
  * single point of failure. Here the driver is an ordinary pod.
  *
  * Cloud-specific concerns (container image, namespace, service account, pod sizing) are injected
  * so GCP (GKE), AWS (EKS), and Azure (AKS) can share the CR management logic — the same split
  * [[K8sFlinkSubmitter]] uses.
  *
  * @param image            Spark container image. Must ship a Spark distribution matching the
  *                         Chronon assembly's Spark/Scala build, since the assembly is fetched
  *                         from object storage rather than baked in.
  * @param namespace        Namespace the CR is created in.
  * @param serviceAccount   Driver service account; needs cloud credentials (Workload Identity /
  *                         IRSA) for object storage and KV store access.
  * @param sparkVersion     Reported in `spec.sparkVersion`; informational for the operator.
  * @param serviceAccount   Optional driver service account. Omit to use the namespace's `default`
  *                         SA; set it only when the Spark Operator install requires a dedicated one.
  * @param k8sConfig        Optional fabric8 config. Defaults to in-cluster / kubeconfig
  *                         auto-detection, which resolves the pod's mounted ServiceAccount token
  *                         when the submitter itself runs in the cluster.
  *
  * Pod sizing is NOT a constructor parameter: it is read from the job's own Spark properties
  * (`spark.driver.cores`, `spark.executor.memory`, …), which every compiled Chronon config carries
  * per mode via `executionInfo.conf`. Duplicating it here would let the CR and the Spark context
  * disagree about how big the job is.
  */
class K8sSparkSubmitter(image: String,
                        namespace: String,
                        sparkVersion: String,
                        serviceAccount: Option[String] = None,
                        k8sConfig: Option[Config] = None)
    extends JobSubmitter {

  @transient private lazy val log = LoggerFactory.getLogger(getClass)

  private def k8sClient = new KubernetesClientBuilder()
    .withConfig(k8sConfig.getOrElse(Config.autoConfigure(null)))
    .build()

  override def submit(jobType: JobType,
                      submissionProperties: Map[String, String],
                      jobProperties: Map[String, String],
                      files: List[String],
                      labels: Map[String, String],
                      envVars: Map[String, String],
                      args: String*): String = {
    require(jobType == SparkJob, s"K8sSparkSubmitter only handles Spark jobs, got $jobType")

    val mainClass = submissionProperties.getOrElse(MainClass, throw new RuntimeException("Main class not found"))
    val jarUri = submissionProperties.getOrElse(JarURI, throw new RuntimeException("Jar URI not found"))
    val jobId = submissionProperties.getOrElse(JobId, throw new RuntimeException("No generated job id found"))

    val additionalJars = submissionProperties
      .get(AdditionalJars)
      .map(_.split(",").map(_.trim).filter(_.nonEmpty).toList)
      .getOrElse(List.empty)

    val appName = K8sSparkSubmitter.sanitizeApplicationName(jobId)
    val appArgs = JobSubmitter.getApplicationArgs(jobType, args.toArray).toList

    val resource = buildSparkApplication(
      appName = appName,
      mainClass = mainClass,
      jarUri = jarUri,
      additionalJars = additionalJars,
      files = files,
      sparkConf = jobProperties,
      envVars = envVars,
      labels = labels,
      args = appArgs
    )

    val client = k8sClient
    try {
      client
        .genericKubernetesResources(K8sSparkSubmitter.sparkApplicationCrdContext)
        .inNamespace(namespace)
        .resource(resource)
        .create()
      log.info(s"Created SparkApplication $appName in namespace $namespace")
      appName
    } finally {
      client.close()
    }
  }

  /** The Spark Operator reads driver env from the pod spec, not from Spark properties, so the
    * inherited YARN/K8s-driverEnv expansion would silently drop them. Executors still read
    * `spark.executorEnv.*`, but `spec.executor.env` covers them too, so neither side needs it.
    */
  override def envVarsToSparkProperties(env: Map[String, String]): Map[String, String] = Map.empty

  override def status(jobId: String): JobStatusType = {
    val client = k8sClient
    try {
      val resource = client
        .genericKubernetesResources(K8sSparkSubmitter.sparkApplicationCrdContext)
        .inNamespace(namespace)
        .withName(jobId)
        .get()

      if (resource == null) {
        log.warn(s"SparkApplication $jobId not found in namespace $namespace")
        JobStatusType.UNKNOWN
      } else {
        val state = Option(resource.getAdditionalProperties.get("status"))
          .collect { case m: java.util.Map[_, _] => m }
          .flatMap(s => Option(s.get("applicationState")))
          .collect { case m: java.util.Map[_, _] => m }
          .flatMap(s => Option(s.get("state")))
          .map(_.toString)
          .getOrElse("")
        K8sSparkSubmitter.resolveStatus(state)
      }
    } finally {
      client.close()
    }
  }

  override def kill(jobId: String): Unit = {
    val client = k8sClient
    try {
      client
        .genericKubernetesResources(K8sSparkSubmitter.sparkApplicationCrdContext)
        .inNamespace(namespace)
        .withName(jobId)
        .delete()
      log.info(s"Deleted SparkApplication $jobId in namespace $namespace")
    } finally {
      client.close()
    }
  }

  // The Spark Operator is already running in the cluster; there is no cluster to provision.
  override def isClusterCreateNeeded(isLongRunning: Boolean): Boolean = false

  private[cloud_k8s] def buildSparkApplication(appName: String,
                                               mainClass: String,
                                               jarUri: String,
                                               additionalJars: List[String],
                                               files: List[String],
                                               sparkConf: Map[String, String],
                                               envVars: Map[String, String],
                                               labels: Map[String, String],
                                               args: List[String]): GenericKubernetesResource = {
    // `env` rather than the deprecated `envVars` map, and applied to driver *and* executor:
    // upload-to-kv reads GCP_BIGTABLE_INSTANCE_ID on both sides.
    val envList = envVars.toList
      .sortBy(_._1)
      .map { case (k, v) =>
        Map("name" -> k, "value" -> v).asJava
      }
      .asJava

    // The operator wants cores/memory on the pod spec; the job's own Spark properties are the
    // single source of truth for them, so mirror rather than re-declare. Defaults match what the
    // compiled configs set today, and only apply if a config omits the property.
    val driver = new java.util.HashMap[String, Any]()
    driver.put("cores", Int.box(K8sSparkSubmitter.intProp(sparkConf, "spark.driver.cores", 1)))
    driver.put("memory", sparkConf.getOrElse("spark.driver.memory", "4g"))
    sparkConf.get("spark.driver.memoryOverhead").foreach(driver.put("memoryOverhead", _))
    serviceAccount.foreach(driver.put("serviceAccount", _))
    if (envVars.nonEmpty) driver.put("env", envList)

    val executor = new java.util.HashMap[String, Any]()
    executor.put("cores", Int.box(K8sSparkSubmitter.intProp(sparkConf, "spark.executor.cores", 1)))
    executor.put("memory", sparkConf.getOrElse("spark.executor.memory", "4g"))
    executor.put("instances", Int.box(K8sSparkSubmitter.intProp(sparkConf, "spark.executor.instances", 1)))
    sparkConf.get("spark.executor.memoryOverhead").foreach(executor.put("memoryOverhead", _))
    if (envVars.nonEmpty) executor.put("env", envList)

    val spec = new java.util.HashMap[String, Any]()
    spec.put("type", "Scala")
    spec.put("mode", "cluster")
    spec.put("image", image)
    spec.put("imagePullPolicy", "IfNotPresent")
    spec.put("sparkVersion", sparkVersion)
    spec.put("mainClass", mainClass)
    spec.put("mainApplicationFile", jarUri)
    // Airflow owns retries; an operator-level restart would double-run the job.
    spec.put("restartPolicy", Map("type" -> "Never").asJava)
    spec.put("driver", driver)
    spec.put("executor", executor)

    if (args.nonEmpty) spec.put("arguments", args.asJava)
    if (sparkConf.nonEmpty) spec.put("sparkConf", sparkConf.asJava)

    val deps = new java.util.HashMap[String, Any]()
    if (additionalJars.nonEmpty) deps.put("jars", additionalJars.asJava)
    if (files.nonEmpty) deps.put("files", files.asJava)
    if (!deps.isEmpty) spec.put("deps", deps)

    val resource = new GenericKubernetesResource()
    resource.setApiVersion(s"${K8sSparkSubmitter.CrdGroup}/${K8sSparkSubmitter.CrdVersion}")
    resource.setKind(K8sSparkSubmitter.CrdKind)
    resource.setMetadata(
      new io.fabric8.kubernetes.api.model.ObjectMetaBuilder()
        .withName(appName)
        .withNamespace(namespace)
        .withLabels(labels.map { case (k, v) => k -> K8sSparkSubmitter.sanitizeLabelValue(v) }.asJava)
        .build()
    )
    resource.setAdditionalProperty("spec", spec)
    resource
  }
}

object K8sSparkSubmitter {
  val CrdGroup = "sparkoperator.k8s.io"
  val CrdVersion = "v1beta2"
  val CrdKind = "SparkApplication"
  val CrdPlural = "sparkapplications"

  private[cloud_k8s] def sparkApplicationCrdContext: CustomResourceDefinitionContext =
    new CustomResourceDefinitionContext.Builder()
      .withGroup(CrdGroup)
      .withVersion(CrdVersion)
      .withScope("Namespaced")
      .withPlural(CrdPlural)
      .withKind(CrdKind)
      .build()

  /** Maps `status.applicationState.state` to a Chronon status.
    *
    * SUBMITTED/SUCCEEDING/FAILING are transitional: the operator has not finished reconciling, so
    * they report RUNNING rather than a terminal state to keep callers polling. PENDING_RERUN and
    * INVALIDATING likewise mean work is still in flight. An empty state is a freshly created CR
    * the operator has not picked up yet.
    */
  def resolveStatus(state: String): JobStatusType =
    state.toUpperCase match {
      case ""                  => JobStatusType.PENDING
      case "PENDING_RERUN"     => JobStatusType.PENDING
      case "SUBMITTED"         => JobStatusType.RUNNING
      case "RUNNING"           => JobStatusType.RUNNING
      case "SUCCEEDING"        => JobStatusType.RUNNING
      case "FAILING"           => JobStatusType.RUNNING
      case "INVALIDATING"      => JobStatusType.RUNNING
      case "RESUMING"          => JobStatusType.RUNNING
      case "COMPLETED"         => JobStatusType.SUCCEEDED
      case "FAILED"            => JobStatusType.FAILED
      case "SUBMISSION_FAILED" => JobStatusType.FAILED
      case "SUSPENDING"        => JobStatusType.FAILED
      case "SUSPENDED"         => JobStatusType.FAILED
      case _                   => JobStatusType.UNKNOWN
    }

  def isTerminal(status: JobStatusType): Boolean =
    status == JobStatusType.SUCCEEDED || status == JobStatusType.FAILED

  /** Spark accepts sizes like "2" but also "2000m" for cores; the CR field is an integer, so a
    * non-integer value falls back rather than failing the submission.
    */
  private[cloud_k8s] def intProp(conf: Map[String, String], key: String, default: Int): Int =
    conf.get(key).flatMap(v => scala.util.Try(v.trim.toInt).toOption).getOrElse(default)

  /** Kubernetes object names are DNS-1123 subdomains. 45 chars leaves room for the driver-pod
    * suffix the operator appends.
    */
  def sanitizeApplicationName(raw: String): String = {
    val cleaned = raw.toLowerCase
      .replaceAll("[^a-z0-9-]", "-")
      .replaceAll("^-+|-+$", "")
      .take(45)
      .replaceAll("-+$", "")
    require(cleaned.nonEmpty, s"jobId '$raw' must produce a valid Kubernetes name")
    cleaned
  }

  /** Label values are stricter than annotations: alphanumeric plus `-_.`, max 63 chars. A value
    * that sanitizes to empty is dropped by the caller rather than rejected by the API server.
    */
  def sanitizeLabelValue(raw: String): String =
    raw
      .replaceAll("[^A-Za-z0-9\\-_.]", "_")
      .replaceAll("^[^A-Za-z0-9]+", "")
      .take(63)
      .replaceAll("[^A-Za-z0-9]+$", "")
}
