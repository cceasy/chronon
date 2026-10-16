package ai.chronon.integrations.cloud_gcp

import ai.chronon.api.JobStatusType
import ai.chronon.integrations.cloud_k8s.K8sSparkSubmitter
import org.junit.Assert.{assertEquals, assertTrue}
import org.scalatest.flatspec.AnyFlatSpec

class GkeSparkSubmitterTest extends AnyFlatSpec {

  /** Returns the given statuses in order, repeating the last one forever. */
  private class StubSubmitter(statuses: Seq[JobStatusType])
      extends K8sSparkSubmitter(image = "img", namespace = "ns", sparkVersion = "3.5.3") {
    private var calls = 0
    def callCount: Int = calls
    override def status(jobId: String): JobStatusType = {
      val s = statuses(math.min(calls, statuses.length - 1))
      calls += 1
      s
    }
  }

  private def wait(statuses: Seq[JobStatusType],
                   deadlineOffsetMs: Long = 60000L,
                   now: Long = 1000L): (JobStatusType, Int, Int) = {
    val stub = new StubSubmitter(statuses)
    var sleeps = 0
    val status = GkeSparkSubmitter.waitForTerminalState(
      stub,
      "app",
      deadlineMs = now + deadlineOffsetMs,
      sleepFn = _ => sleeps += 1,
      nowFn = () => now
    )
    (status, stub.callCount, sleeps)
  }

  "waitForTerminalState" should "return immediately when already succeeded" in {
    val (status, calls, sleeps) = wait(Seq(JobStatusType.SUCCEEDED))
    assertEquals(JobStatusType.SUCCEEDED, status)
    assertEquals(1, calls)
    assertEquals(0, sleeps)
  }

  it should "poll through transitional states until a terminal one" in {
    // PENDING -> RUNNING -> RUNNING -> COMPLETED is the normal lifecycle of a batch upload.
    val (status, calls, sleeps) = wait(
      Seq(JobStatusType.PENDING, JobStatusType.RUNNING, JobStatusType.RUNNING, JobStatusType.SUCCEEDED))
    assertEquals(JobStatusType.SUCCEEDED, status)
    assertEquals(4, calls)
    assertEquals(3, sleeps)
  }

  it should "return FAILED rather than throwing, so the caller decides the exit code" in {
    val (status, _, _) = wait(Seq(JobStatusType.RUNNING, JobStatusType.FAILED))
    assertEquals(JobStatusType.FAILED, status)
  }

  it should "keep waiting on UNKNOWN instead of treating it as done" in {
    // UNKNOWN can mean a transient API read failure; exiting on it would report success for a job
    // that is still running, and the downstream upload2kv would read a half-written table.
    val (status, calls, _) = wait(Seq(JobStatusType.UNKNOWN, JobStatusType.UNKNOWN, JobStatusType.SUCCEEDED))
    assertEquals(JobStatusType.SUCCEEDED, status)
    assertEquals(3, calls)
  }

  it should "throw once past the deadline" in {
    val ex = intercept[RuntimeException] {
      // now (1000) is already past the deadline (1000 + -1)
      wait(Seq(JobStatusType.RUNNING), deadlineOffsetMs = -1L)
    }
    assertTrue(ex.getMessage, ex.getMessage.contains("did not reach a terminal state"))
    assertTrue(ex.getMessage, ex.getMessage.contains("RUNNING"))
  }

  "jobEnvVars" should "forward the vars the Chronon job reads at runtime" in {
    val env = Map(
      "GCP_PROJECT_ID" -> "proj",
      "GCP_BIGTABLE_INSTANCE_ID" -> "bt",
      "WAREHOUSE_BUCKET" -> "bucket",
      "UNRELATED" -> "ignored"
    )
    val result = GkeSparkSubmitter.jobEnvVars(env)
    assertEquals(Some("proj"), result.get("GCP_PROJECT_ID"))
    assertEquals(Some("bt"), result.get("GCP_BIGTABLE_INSTANCE_ID"))
    assertEquals(Some("bucket"), result.get("WAREHOUSE_BUCKET"))
    assertEquals(None, result.get("UNRELATED"))
  }

  it should "drop blank values rather than setting empty env vars" in {
    val result = GkeSparkSubmitter.jobEnvVars(Map("GCP_PROJECT_ID" -> "p", "GCP_REGION" -> "   "))
    assertEquals(Some("p"), result.get("GCP_PROJECT_ID"))
    assertEquals(None, result.get("GCP_REGION"))
  }
}
