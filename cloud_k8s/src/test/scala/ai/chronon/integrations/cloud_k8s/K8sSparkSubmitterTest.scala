package ai.chronon.integrations.cloud_k8s

import ai.chronon.api.JobStatusType
import ai.chronon.spark.submission.JobSubmitterConstants._
import ai.chronon.spark.submission.{FlinkJob, SparkJob}
import org.junit.Assert.{assertEquals, assertFalse, assertTrue}
import org.scalatest.flatspec.AnyFlatSpec

import scala.jdk.CollectionConverters._

class K8sSparkSubmitterTest extends AnyFlatSpec {

  private val jarUri = "gs://zipline-artifacts/release/0.6.1/jars/cloud_gcp_lib_deploy.jar"
  private val bigtableJar = "gs://spark-lib/bigtable/spark-bigtable_2.12-0.7.2.jar"
  private val slf4jJar = "gs://zipline-warehouse/assets/slf4j-simple-1.7.30.jar"

  private def submitter(serviceAccount: Option[String] = Some("spark-operator-spark")) =
    new K8sSparkSubmitter(
      image = "asia.gcr.io/airwallex/ml/chronon-spark:3.5.3",
      namespace = "profile-risk",
      sparkVersion = "3.5.3",
      serviceAccount = serviceAccount
    )

  /** Resource properties as the compiled configs carry them (executionInfo.conf per mode). */
  private val resourceConf = Map(
    "spark.driver.cores" -> "1",
    "spark.driver.memory" -> "4g",
    "spark.executor.cores" -> "2",
    "spark.executor.memory" -> "8g",
    "spark.executor.instances" -> "3"
  )

  private def buildCr(envVars: Map[String, String] = Map.empty,
                      additionalJars: List[String] = List.empty,
                      files: List[String] = List.empty,
                      sparkConf: Map[String, String] = Map.empty,
                      labels: Map[String, String] = Map.empty,
                      args: List[String] = List("group-by-upload", "--conf-path=foo"),
                      serviceAccount: Option[String] = Some("spark-operator-spark")) =
    submitter(serviceAccount)
      .buildSparkApplication(
        appName = "chronon-upload-abc123",
        mainClass = "ai.chronon.spark.Driver",
        jarUri = jarUri,
        additionalJars = additionalJars,
        files = files,
        sparkConf = sparkConf,
        envVars = envVars,
        labels = labels,
        args = args
      )

  private def spec(cr: io.fabric8.kubernetes.api.model.GenericKubernetesResource) =
    cr.getAdditionalProperties.get("spec").asInstanceOf[java.util.Map[String, Any]]

  "buildSparkApplication" should "produce a Scala cluster-mode SparkApplication CR" in {
    val cr = buildCr()
    assertEquals("sparkoperator.k8s.io/v1beta2", cr.getApiVersion)
    assertEquals("SparkApplication", cr.getKind)
    assertEquals("chronon-upload-abc123", cr.getMetadata.getName)
    assertEquals("profile-risk", cr.getMetadata.getNamespace)

    val s = spec(cr)
    assertEquals("Scala", s.get("type"))
    assertEquals("cluster", s.get("mode"))
    assertEquals("3.5.3", s.get("sparkVersion"))
    assertEquals("ai.chronon.spark.Driver", s.get("mainClass"))
    assertEquals(jarUri, s.get("mainApplicationFile"))
  }

  it should "never let the operator restart the job" in {
    // Airflow owns retries; an operator restart would double-run the upload.
    val restart = spec(buildCr()).get("restartPolicy").asInstanceOf[java.util.Map[String, Any]]
    assertEquals("Never", restart.get("type"))
  }

  it should "pass application args through in order" in {
    val args = List("group-by-upload", "--conf-path=foo", "--end-date=2026-10-09")
    val s = spec(buildCr(args = args))
    assertEquals(args.asJava, s.get("arguments"))
  }

  it should "put additional jars under deps.jars so the driver resolves them from GCS" in {
    val s = spec(buildCr(additionalJars = List(bigtableJar, slf4jJar)))
    val deps = s.get("deps").asInstanceOf[java.util.Map[String, Any]]
    assertEquals(List(bigtableJar, slf4jJar).asJava, deps.get("jars"))
  }

  it should "omit deps entirely when there are no jars or files" in {
    assertFalse(spec(buildCr()).containsKey("deps"))
  }

  it should "set env on BOTH driver and executor" in {
    // upload-to-kv reads GCP_BIGTABLE_INSTANCE_ID on both sides; driver-only would fail at write
    // time rather than at submission, which is much harder to diagnose.
    val env = Map("GCP_BIGTABLE_INSTANCE_ID" -> "zipline-instance", "GCP_PROJECT_ID" -> "proj-1")
    val s = spec(buildCr(envVars = env))

    val expected = List(
      Map("name" -> "GCP_BIGTABLE_INSTANCE_ID", "value" -> "zipline-instance").asJava,
      Map("name" -> "GCP_PROJECT_ID", "value" -> "proj-1").asJava
    ).asJava

    val driver = s.get("driver").asInstanceOf[java.util.Map[String, Any]]
    val executor = s.get("executor").asInstanceOf[java.util.Map[String, Any]]
    assertEquals(expected, driver.get("env"))
    assertEquals(expected, executor.get("env"))
  }

  it should "mirror pod sizing from the job's own Spark properties" in {
    // The compiled config is the single source of truth for sizing; the CR must agree with the
    // Spark context or the pod would be sized differently from what the job requests.
    val s = spec(buildCr(sparkConf = resourceConf))
    val driver = s.get("driver").asInstanceOf[java.util.Map[String, Any]]
    val executor = s.get("executor").asInstanceOf[java.util.Map[String, Any]]

    assertEquals(1, driver.get("cores"))
    assertEquals("4g", driver.get("memory"))
    assertEquals("spark-operator-spark", driver.get("serviceAccount"))
    assertEquals(2, executor.get("cores"))
    assertEquals("8g", executor.get("memory"))
    assertEquals(3, executor.get("instances"))
  }

  it should "carry memoryOverhead through when the config sets it" in {
    val s = spec(buildCr(sparkConf = resourceConf ++ Map("spark.driver.memoryOverhead" -> "1g")))
    val driver = s.get("driver").asInstanceOf[java.util.Map[String, Any]]
    assertEquals("1g", driver.get("memoryOverhead"))
  }

  it should "omit serviceAccount so the namespace default applies" in {
    val driver = spec(buildCr(serviceAccount = None)).get("driver").asInstanceOf[java.util.Map[String, Any]]
    assertFalse(driver.containsKey("serviceAccount"))
  }

  it should "fall back to safe sizing when the config omits it" in {
    val s = spec(buildCr(sparkConf = Map.empty))
    val driver = s.get("driver").asInstanceOf[java.util.Map[String, Any]]
    val executor = s.get("executor").asInstanceOf[java.util.Map[String, Any]]
    assertEquals(1, driver.get("cores"))
    assertEquals("4g", driver.get("memory"))
    assertEquals(1, executor.get("instances"))
  }

  it should "pass the job's Spark properties through verbatim" in {
    // Includes the GCS filesystem settings every compiled config already carries.
    val conf = Map("spark.hadoop.fs.gs.impl" -> "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
    val s = spec(buildCr(sparkConf = conf))
    assertEquals(conf.asJava, s.get("sparkConf"))
  }

  "intProp" should "fall back rather than fail on a non-integer core setting" in {
    // Spark tolerates "2000m" for cores; the CR field is an int, so a bad parse must not abort
    // the submission.
    assertEquals(1, K8sSparkSubmitter.intProp(Map("k" -> "2000m"), "k", 1))
    assertEquals(4, K8sSparkSubmitter.intProp(Map("k" -> " 4 "), "k", 1))
    assertEquals(1, K8sSparkSubmitter.intProp(Map.empty, "k", 1))
  }

  it should "sanitize label values the API server would reject" in {
    val cr = buildCr(labels = Map("branch" -> "feat/RMLP-3002_spark-k8s"))
    assertEquals("feat_RMLP-3002_spark-k8s", cr.getMetadata.getLabels.get("branch"))
  }

  "envVarsToSparkProperties" should "not emit YARN/driverEnv properties" in {
    // The inherited default would add spark.yarn.appMasterEnv.* / spark.kubernetes.driverEnv.*,
    // which the Spark Operator does not honour for the driver; env goes in the pod spec instead.
    assertTrue(submitter().envVarsToSparkProperties(Map("GCP_PROJECT_ID" -> "p")).isEmpty)
  }

  "submit" should "reject Flink jobs" in {
    // Flink streaming still goes through the Dataproc/Flink-operator path; silently accepting it
    // here would build a Spark CR for a Flink job.
    intercept[IllegalArgumentException] {
      submitter().submit(
        jobType = FlinkJob,
        submissionProperties = Map(MainClass -> "c", JarURI -> jarUri, JobId -> "id"),
        jobProperties = Map.empty,
        files = List.empty,
        labels = Map.empty,
        envVars = Map.empty
      )
    }
  }

  it should "require mainClass, jarUri and jobId" in {
    // Fail before touching the cluster: a CR missing any of these is rejected by the API server
    // with a much less obvious error.
    Seq(
      Map(JarURI -> jarUri, JobId -> "id"),
      Map(MainClass -> "c", JobId -> "id"),
      Map(MainClass -> "c", JarURI -> jarUri)
    ).foreach { props =>
      intercept[RuntimeException] {
        submitter().submit(SparkJob, props, Map.empty, List.empty, Map.empty, Map.empty)
      }
    }
  }

  "isClusterCreateNeeded" should "always be false" in {
    // The Spark Operator is already running; there is no cluster to provision.
    assertFalse(submitter().isClusterCreateNeeded(isLongRunning = false))
    assertFalse(submitter().isClusterCreateNeeded(isLongRunning = true))
  }

  "resolveStatus" should "treat only COMPLETED as success" in {
    assertEquals(JobStatusType.SUCCEEDED, K8sSparkSubmitter.resolveStatus("COMPLETED"))
  }

  it should "treat FAILED and SUBMISSION_FAILED as failures" in {
    assertEquals(JobStatusType.FAILED, K8sSparkSubmitter.resolveStatus("FAILED"))
    assertEquals(JobStatusType.FAILED, K8sSparkSubmitter.resolveStatus("SUBMISSION_FAILED"))
  }

  it should "keep transitional states non-terminal so callers keep polling" in {
    // SUCCEEDING/FAILING are mid-reconcile: reporting them as terminal would race the operator and
    // could let a downstream step start against a half-written table.
    Seq("SUBMITTED", "RUNNING", "SUCCEEDING", "FAILING", "INVALIDATING", "RESUMING").foreach { s =>
      assertEquals(s, JobStatusType.RUNNING, K8sSparkSubmitter.resolveStatus(s))
      assertFalse(s, K8sSparkSubmitter.isTerminal(K8sSparkSubmitter.resolveStatus(s)))
    }
  }

  it should "treat a freshly created CR with no state as pending" in {
    assertEquals(JobStatusType.PENDING, K8sSparkSubmitter.resolveStatus(""))
    assertEquals(JobStatusType.PENDING, K8sSparkSubmitter.resolveStatus("PENDING_RERUN"))
  }

  it should "map unrecognised states to UNKNOWN rather than guessing" in {
    assertEquals(JobStatusType.UNKNOWN, K8sSparkSubmitter.resolveStatus("SOMETHING_NEW"))
  }

  "sanitizeApplicationName" should "produce a DNS-1123 name within the length budget" in {
    val name = K8sSparkSubmitter.sanitizeApplicationName("Chronon_Upload/risk_pa.ts_mid.v1__1")
    assertTrue(name, name.matches("[a-z0-9]([-a-z0-9]*[a-z0-9])?"))
    assertTrue(name.length <= 45)
  }

  it should "not end in a dash after truncation" in {
    val name = K8sSparkSubmitter.sanitizeApplicationName("a" * 44 + "_" + "b" * 20)
    assertTrue(name, !name.endsWith("-"))
    assertTrue(name.length <= 45)
  }

  it should "reject an id that sanitizes to nothing" in {
    intercept[IllegalArgumentException] {
      K8sSparkSubmitter.sanitizeApplicationName("___")
    }
  }
}
