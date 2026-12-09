/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.service.util

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import play.api.libs.json.{JsObject, JsString, Json}

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit

class SlurmRestClientSpec extends AnyFlatSpec with Matchers {

  private type Request = (String, String, Option[String])

  /** A client answering from a canned response, recording what it was asked. */
  private def clientAnswering(
      answer: => UnixSocketHttpResponse
  ): (SlurmRestClient, () => List[Request]) = {
    var requests = List.empty[Request]
    val client = new SlurmRestClient(
      (method, path, body, _) => {
        requests = requests :+ ((method, path, body))
        answer
      },
      "v0.0.42"
    )
    (client, () => requests)
  }

  private def ok(body: String) = UnixSocketHttpResponse(200, body)

  /** A job's directory as the prolog leaves it, with a stand-in for the container behind its pipes. */
  private class FakeUnit {
    private val units: Path = Files.createTempDirectory("slurm-unit-spec")
    val dir: Path = Files.createDirectory(units.resolve("7"))

    def makePipes(): Unit =
      exitOf(
        new ProcessBuilder("mkfifo", s"$dir/environment", s"$dir/output", s"$dir/status").start()
      ) shouldBe 0

    /** Saves the environment it is given, writes a line, and reports `status`, if any. */
    def startContainer(status: Option[Int]): java.lang.Process = {
      val container = new ProcessBuilder(
        "bash",
        "-c",
        s"""cd '$dir'; exec 5<>environment 1<>output 6<>status; touch ready
           |while IFS= read -r -d '' record <&5 && [ -n "$$record" ]; do
           |  printf '%s\\0' "$$record" >> received
           |done
           |echo from the unit${status.fold("")(code => s"; echo $code >&6")}""".stripMargin
      ).start()
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
      while (!Files.exists(dir.resolve("ready")) && System.nanoTime() < deadline) Thread.sleep(20)
      Files.exists(dir.resolve("ready")) shouldBe true
      container
    }

    def startJob(
        forwarded: Seq[String],
        env: Seq[(String, String)] = Seq("A" -> "1"),
        jobId: String = "7"
    ): java.lang.Process = {
      val script = SlurmJobRequest.script(forwarded, units.toString)
      val builder = new ProcessBuilder("bash", "-c", script)
        .redirectErrorStream(true)
        .redirectOutput(units.resolve("log").toFile)
      builder.environment().clear()
      (env ++ Seq("PATH" -> "/usr/bin:/bin", "SLURM_JOB_ID" -> jobId)).foreach {
        case (name, value) => builder.environment().put(name, value)
      }
      builder.start()
    }

    def log: String = Files.readString(units.resolve("log"))
    def received: Seq[String] = Files.readString(dir.resolve("received")).split('\u0000').toSeq
  }

  private def exitOf(process: java.lang.Process): Int = {
    process.waitFor(10, TimeUnit.SECONDS) shouldBe true
    process.exitValue()
  }

  // Trimmed from what slurmrestd 24.11 returned to these same calls.
  private val invalidJobBody =
    """{"jobs":[],"errors":[{"description":"Unable to query JobId=999999","error_number":2017,
      |"error":"Invalid job id specified","source":"_handle_job_get"}],"warnings":[]}""".stripMargin
  private val runningJobBody =
    """{"jobs":[{"job_id":4,"job_state":["RUNNING"],"batch_host":"node-1","nodes":"node-1",
      |"state_reason":"None","state_description":""}],"errors":[],"warnings":[]}""".stripMargin
  private val submitRefusedBody =
    """{"errors":[{"description":"Batch job submission failed","error_number":2000,
      |"error":"Invalid partition name specified","source":"slurm_submit_batch_job()"}],
      |"warnings":[]}""".stripMargin

  "submitJob" should "POST the body to the configured API version and return the job id" in {
    val (client, requests) = clientAnswering(ok("""{"job_id":12,"errors":[],"warnings":[]}"""))
    val body = Json.obj("job" -> Json.obj("name" -> "x"))

    client.submitJob(body) shouldBe 12L

    requests() shouldBe List(("POST", "/slurm/v0.0.42/job/submit", Some(Json.stringify(body))))
  }

  it should "report what Slurm said when it refuses the job" in {
    val (client, _) = clientAnswering(UnixSocketHttpResponse(500, submitRefusedBody))
    val thrown = the[SlurmRequestFailure] thrownBy client.submitJob(Json.obj())
    thrown.getMessage should include("Invalid partition name specified")
    thrown.getResponse.getStatus shouldBe 502
  }

  it should "fail on a 200 that carries errors and no job id" in {
    val (client, _) = clientAnswering(ok(submitRefusedBody))
    an[SlurmRequestFailure] should be thrownBy client.submitJob(Json.obj())
  }

  it should "fail on a 200 whose body is not JSON" in {
    val (client, _) = clientAnswering(ok("<html>"))
    an[SlurmRequestFailure] should be thrownBy client.submitJob(Json.obj())
  }

  it should "explain a 401 as the uid mismatch it is under rest_auth/local" in {
    val (client, _) = clientAnswering(UnixSocketHttpResponse(401, "Authentication failure"))
    val thrown = the[SlurmRequestFailure] thrownBy client.submitJob(Json.obj())
    thrown.getMessage should include("rejected")
    thrown.getResponse.getStatus shouldBe 503
  }

  it should "answer 503 when the socket cannot be reached" in {
    val (client, _) = clientAnswering(throw new IOException("Connection refused"))
    val thrown = the[SlurmRequestFailure] thrownBy client.submitJob(Json.obj())
    thrown.getResponse.getStatus shouldBe 503
  }

  // The body holds the unit's database password and the user's token.
  it should "never repeat the submitted body or the transport's detail in its message" in {
    val secret = "s3cret-token"
    val (client, _) = clientAnswering(UnixSocketHttpResponse(500, submitRefusedBody))
    val thrown = the[SlurmRequestFailure] thrownBy client.submitJob(
      Json.obj("job" -> Json.obj("environment" -> Json.arr(s"TOKEN=$secret")))
    )
    thrown.getMessage should not include secret

    val (unreachable, _) = clientAnswering(throw new IOException("/var/run/secret/path"))
    val unreachableThrown = the[SlurmRequestFailure] thrownBy unreachable.submitJob(Json.obj())
    unreachableThrown.getMessage should not include "/var/run/secret/path"
  }

  "lookupJob" should "parse a running job" in {
    val (client, requests) = clientAnswering(ok(runningJobBody))
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("RUNNING"), Some("node-1"), None)
    )
    requests() shouldBe List(("GET", "/slurm/v0.0.42/job/4", None))
  }

  it should "read every state flag, and treat blank hosts and a None reason as absent" in {
    val (client, _) = clientAnswering(
      ok(
        """{"jobs":[{"job_state":["PENDING","CONFIGURING"],"batch_host":"",
          |"state_reason":"None"}]}""".stripMargin
      )
    )
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("PENDING", "CONFIGURING"), None, None)
    )
  }

  it should "carry the reason a job is waiting" in {
    val (client, _) = clientAnswering(
      ok("""{"jobs":[{"job_state":["PENDING"],"state_reason":"Resources"}]}""")
    )
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("PENDING"), None, Some("Resources"))
    )
  }

  // API versions before v0.0.40 report the state as a single string.
  it should "accept a state reported as a string" in {
    val (client, _) = clientAnswering(ok("""{"jobs":[{"job_state":"RUNNING"}]}"""))
    client.lookupJob(4L) shouldBe SlurmJobFound(SlurmJobSnapshot(Set("RUNNING"), None, None))
  }

  it should "report a job Slurm says does not exist as gone" in {
    val (client, _) = clientAnswering(UnixSocketHttpResponse(404, invalidJobBody))
    client.lookupJob(999999L) shouldBe SlurmJobGone
  }

  // A wrong api-version answers 404 too. Reading that as "gone" would retire every running unit.
  it should "not mistake a 404 for an unknown URL as a vanished job" in {
    val (client, _) = clientAnswering(
      UnixSocketHttpResponse(404, "Unable to find requested URL")
    )
    client.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
  }

  it should "not mistake a 404 carrying other errors as a vanished job" in {
    val (client, _) = clientAnswering(
      UnixSocketHttpResponse(404, """{"jobs":[],"errors":[{"error_number":1,"error":"x"}]}""")
    )
    client.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
  }

  it should "not read an empty job list as gone" in {
    val (client, _) = clientAnswering(ok("""{"jobs":[],"errors":[]}"""))
    client.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
  }

  it should "report an unreachable socket as unavailable rather than failing the listing" in {
    val (client, _) = clientAnswering(throw new IOException("Connection refused"))
    client.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
  }

  it should "report a server error and a malformed body as unavailable" in {
    val (serverError, _) = clientAnswering(UnixSocketHttpResponse(500, "{}"))
    serverError.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
    val (malformed, _) = clientAnswering(ok("not json"))
    malformed.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
    val (noState, _) = clientAnswering(ok("""{"jobs":[{"job_id":4}]}"""))
    noState.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
  }

  private def cancelResult(code: Int, message: String) =
    ok(s"""{"status":[{"error":{"string":"$message","code":$code,"message":"$message"}}],
         |"errors":[],"warnings":[]}""".stripMargin)

  "cancelJob" should "DELETE the job" in {
    val (client, requests) = clientAnswering(ok("""{"status":[],"errors":[],"warnings":[]}"""))
    client.cancelJob(4L)
    requests() shouldBe List(("DELETE", "/slurm/v0.0.42/job/4", None))
  }

  // Slurm answers 200 and puts these in the per-job status list.
  it should "treat a job that is gone or already over as cancelled" in {
    val (gone, _) = clientAnswering(cancelResult(2017, "Invalid job id specified"))
    noException should be thrownBy gone.cancelJob(4L)
    val (over, _) = clientAnswering(cancelResult(2021, "Job/step already completing or completed"))
    noException should be thrownBy over.cancelJob(4L)
  }

  it should "fail when Slurm refuses, so the unit is not marked terminated with a live job" in {
    val (refused, _) = clientAnswering(cancelResult(1, "Access/permission denied"))
    val thrown = the[SlurmRequestFailure] thrownBy refused.cancelJob(4L)
    thrown.getMessage should include("Access/permission denied")

    val (serverError, _) = clientAnswering(UnixSocketHttpResponse(500, "{}"))
    an[SlurmRequestFailure] should be thrownBy serverError.cancelJob(4L)

    val (unreachable, _) = clientAnswering(throw new IOException("Connection refused"))
    an[SlurmRequestFailure] should be thrownBy unreachable.cancelJob(4L)
  }

  "SlurmJobRequest.build" should "keep what the administrator wrote and add the unit's env" in {
    val template =
      """{"job":{"partition":"gpu","cpus_per_task":4,"environment":["PATH=/usr/bin"],
        |"script":"#!/bin/bash\nrun"},"extra":1}""".stripMargin

    val built =
      SlurmJobRequest.build(template, 9, Map("A" -> "1", "B" -> 2), Map("ID" -> "9"))

    (built \ "extra").as[Int] shouldBe 1
    val job = (built \ "job").as[JsObject]
    (job \ "partition").as[String] shouldBe "gpu"
    (job \ "cpus_per_task").as[Int] shouldBe 4
    (job \ "script").as[String] shouldBe "#!/bin/bash\nrun"
    (job \ "environment").as[Seq[String]] should contain theSameElementsAs Seq(
      "A=1",
      "B=2",
      "PATH=/usr/bin",
      "ID=9"
    )
  }

  // The manager's addresses are cluster-internal, and do not resolve from a Slurm node.
  it should "let the administrator's environment override the unit's" in {
    val built = SlurmJobRequest.build(
      """{"job":{"environment":["STORAGE_JDBC_URL=jdbc:postgresql://db.hpc:5432/x"]}}""",
      9,
      Map("STORAGE_JDBC_URL" -> "jdbc:postgresql://texera-postgresql:5432/x"),
      Map.empty
    )
    (built \ "job" \ "environment").as[Seq[String]] shouldBe Seq(
      "STORAGE_JDBC_URL=jdbc:postgresql://db.hpc:5432/x"
    )
  }

  // The chart puts the addresses it publishes ahead of the administrator's entries, which relies on
  // this to leave the administrator's in charge.
  it should "keep the last entry for a name the job JSON repeats" in {
    val built = SlurmJobRequest.build(
      """{"job":{"environment":["STORAGE_S3_ENDPOINT=http://published","STORAGE_S3_ENDPOINT=http://own"]}}""",
      9,
      Map.empty,
      Map.empty
    )
    (built \ "job" \ "environment").as[Seq[String]] shouldBe Seq(
      "STORAGE_S3_ENDPOINT=http://own"
    )
  }

  it should "not let the administrator's environment override the unit's identity" in {
    val built = SlurmJobRequest.build(
      """{"job":{"environment":["USER_JWT_TOKEN=shared"]}}""",
      9,
      Map.empty,
      Map("USER_JWT_TOKEN" -> "owner")
    )
    (built \ "job" \ "environment").as[Seq[String]] shouldBe Seq("USER_JWT_TOKEN=owner")
  }

  it should "keep a value holding '=' whole" in {
    val built = SlurmJobRequest.build(
      """{"job":{"environment":["OPTS=-Da=b -Dc=d"]}}""",
      9,
      Map.empty,
      Map.empty
    )
    (built \ "job" \ "environment").as[Seq[String]] shouldBe Seq("OPTS=-Da=b -Dc=d")
  }

  it should "name the job after the unit, unless the administrator named it" in {
    val named =
      SlurmJobRequest.build("""{"job":{"name":"mine"}}""", 9, Map.empty, Map.empty)
    (named \ "job" \ "name").get shouldBe JsString("mine")
    val unnamed = SlurmJobRequest.build("""{"job":{}}""", 9, Map.empty, Map.empty)
    (unnamed \ "job" \ "name").get shouldBe JsString("texera-computing-unit-9")
  }

  it should "hand over all but the node's variables, unless the administrator wrote a script" in {
    val own = SlurmJobRequest.build("""{"job":{"script":"mine"}}""", 9, Map.empty, Map.empty)
    (own \ "job" \ "script").get shouldBe JsString("mine")

    val generated = SlurmJobRequest.build(
      """{"job":{"environment":["PATH=/usr/bin","JAVA_HOME=/opt/jdk","JAVA_OPTS=-Xmx1g"]}}""",
      9,
      Map("STORAGE_JDBC_URL" -> "jdbc:x"),
      Map("TEXERA_CU_ID" -> 9)
    )
    (generated \ "job" \ "script").get shouldBe JsString(
      SlurmJobRequest.script(Seq("JAVA_OPTS", "STORAGE_JDBC_URL", "TEXERA_CU_ID"))
    )
  }

  // Requeued, a job reports its lost container's address until its next prolog runs.
  it should "not let Slurm requeue the job, unless the administrator did" in {
    val default = SlurmJobRequest.build("""{"job":{}}""", 9, Map.empty, Map.empty)
    (default \ "job" \ "requeue").as[Boolean] shouldBe false
    val chosen = SlurmJobRequest.build("""{"job":{"requeue":true}}""", 9, Map.empty, Map.empty)
    (chosen \ "job" \ "requeue").as[Boolean] shouldBe true
  }

  it should "reject JSON an administrator could only have meant differently" in {
    Seq(
      "",
      "   ",
      "not json",
      "[]",
      "{}",
      """{"job":[]}""",
      """{"job":{"environment":"A=b"}}""",
      """{"job":{"environment":[1]}}""",
      """{"job":{"environment":["NO_EQUALS"]}}""",
      """{"job":{"environment":["=value"]}}""",
      """{"job":{"environment":["TWO WORDS=value"]}}""",
      """{"job":{"environment":["$(reboot)=value"]}}"""
    ).foreach { template =>
      withClue(s"'$template': ") {
        an[InvalidSlurmJobJson] should be thrownBy SlurmJobRequest.build(
          template,
          9,
          Map.empty,
          Map.empty
        )
      }
    }
  }

  "SlurmJobRequest.script" should "hand over the named variables whole, and relay output and status" in {
    val unit = new FakeUnit
    unit.makePipes()
    unit.startContainer(status = Some(3))
    val awkward = "two\nlines 'and' \"quotes\" $(exit 9) %s \\0"
    val job = unit.startJob(
      Seq("A", "SECRET"),
      Seq("A" -> "1", "SECRET" -> awkward, "OTHER" -> "x")
    )

    exitOf(job) shouldBe 3
    unit.log shouldBe "from the unit\n"
    unit.received shouldBe Seq("A=1", s"SECRET=$awkward")
  }

  // A container killed outright writes no status.
  it should "fail when the container ends without a status" in {
    val unit = new FakeUnit
    unit.makePipes()
    unit.startContainer(status = None)
    exitOf(unit.startJob(Seq("A"))) shouldBe 1
    unit.log should include("killed")
  }

  // Opening a pipe with nobody at its other end blocks, which would leave the job holding its node
  // until its time limit.
  it should "fail rather than wait for a container that is already gone" in {
    val unit = new FakeUnit
    unit.makePipes()
    exitOf(unit.startJob(Seq("A"))) shouldBe 1
    unit.log should include("killed")
  }

  it should "fail with the prolog's reason when there is no container" in {
    val unit = new FakeUnit
    Files.writeString(unit.dir.resolve("error"), "no image on this node\n")
    exitOf(unit.startJob(Seq("A"))) shouldBe 1
    unit.log shouldBe "no image on this node\n"
  }

  it should "name the prolog when the node has none" in {
    val unit = new FakeUnit
    exitOf(unit.startJob(Seq("A"), jobId = "8")) shouldBe 1
    unit.log should include("prolog")
  }

  private def running(nodeAddress: Option[String] = None, containerAddress: Option[String] = None) =
    SlurmJobSnapshot(Set("RUNNING"), Some("n2"), None, nodeAddress, containerAddress)

  "SlurmUnitAddress.resolve" should "substitute the node into the template" in {
    SlurmUnitAddress.resolve("{node}:8085", running()) shouldBe Some("n2:8085")
    SlurmUnitAddress.resolve("{node}.hpc.example.edu:9000", running(Some("10.0.0.2"))) shouldBe
      Some("n2.hpc.example.edu:9000")
  }

  it should "substitute the node's or container's address, and give none until it is known" in {
    val known = running(Some("10.0.0.2"), Some("10.1.0.64"))
    SlurmUnitAddress.resolve("{address}:8085", known) shouldBe Some("10.0.0.2:8085")
    SlurmUnitAddress.resolve("{container}:8085", known) shouldBe Some("10.1.0.64:8085")
    SlurmUnitAddress.resolve("{address}:8085", running()) shouldBe None
    SlurmUnitAddress.resolve("{container}:8085", running(Some("10.0.0.2"))) shouldBe None
  }

  "SlurmUnitAddress.published" should "accept only an address, alone" in {
    SlurmUnitAddress.published("texera-cu-address=10.1.0.64") shouldBe Some("10.1.0.64")
    Seq(
      "",
      "10.1.0.64",
      "texera-cu-address=",
      "texera-cu-address=evil.example",
      "texera-cu-address=10.1.0.64:80/x",
      "note texera-cu-address=10.1.0.64"
    ).foreach(comment => SlurmUnitAddress.published(comment) shouldBe None)
  }

  // A job's user can set its comment, but not its AdminComment.
  "lookupJob" should "read the container's address from the job's AdminComment alone" in {
    val (client, requests) = clientAnswering(
      ok(
        """{"jobs":[{"job_state":["RUNNING"],"batch_host":"node-1","state_reason":"None",
          |"comment":"texera-cu-address=10.9.9.9",
          |"admin_comment":"texera-cu-address=10.1.0.64"}]}""".stripMargin
      )
    )
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("RUNNING"), Some("node-1"), None, None, Some("10.1.0.64"))
    )
    requests() should have length 1
  }

  private val nodeBody =
    """{"nodes":[{"name":"node-1","hostname":"node-1","address":"10.0.0.21","state":["ALLOCATED"]}],
      |"errors":[],"warnings":[]}""".stripMargin

  /** A client that looks up nodes, answering each path from `answers`. */
  private def routingClient(
      answers: PartialFunction[String, UnixSocketHttpResponse]
  ): (SlurmRestClient, () => List[(String, Seq[(String, String)])]) = {
    var requests = List.empty[(String, Seq[(String, String)])]
    val client = new SlurmRestClient(
      (_, path, _, headers) => {
        requests = requests :+ ((path, headers))
        answers.applyOrElse(path, (_: String) => fail(s"unexpected request for $path"))
      },
      "v0.0.42",
      nodeAddresses = true
    )
    (client, () => requests)
  }

  "lookupJob with node addresses" should "add the address of a running job's node" in {
    val (client, requests) = routingClient {
      case "/slurm/v0.0.42/job/4"       => ok(runningJobBody)
      case "/slurm/v0.0.42/node/node-1" => ok(nodeBody)
    }
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("RUNNING"), Some("node-1"), None, Some("10.0.0.21"))
    )
    requests().map(_._1) shouldBe List("/slurm/v0.0.42/job/4", "/slurm/v0.0.42/node/node-1")
  }

  it should "ask about the node with the job's own credentials" in {
    val (client, requests) = routingClient {
      case "/slurm/v0.0.42/job/4"       => ok(runningJobBody)
      case "/slurm/v0.0.42/node/node-1" => ok(nodeBody)
    }
    client.lookupJob(4L, credentials())
    requests().map(_._2).distinct shouldBe List(credentials().get.headers)
  }

  it should "not ask about a node before the job has one" in {
    val (client, requests) = routingClient {
      case "/slurm/v0.0.42/job/4" =>
        ok("""{"jobs":[{"job_state":["PENDING"],"batch_host":"","state_reason":"Priority"}]}""")
    }
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("PENDING"), None, Some("Priority"))
    )
    requests() should have length 1
  }

  // A failed job keeps its batch_host. Its node may be gone, and asking would hide the failure.
  it should "not ask about the node of a job that is no longer running" in {
    val (client, requests) = routingClient {
      case "/slurm/v0.0.42/job/4" =>
        ok("""{"jobs":[{"job_state":["FAILED"],"batch_host":"node-1","state_reason":"None"}]}""")
    }
    client.lookupJob(4L) shouldBe SlurmJobFound(
      SlurmJobSnapshot(Set("FAILED"), Some("node-1"), None)
    )
    requests() should have length 1
  }

  // Found without an address, the job would count as Running with nowhere to route its user, and
  // the address the unit already holds would be cleared.
  it should "report the job as unavailable when its node's address cannot be read" in {
    val failures = Seq(
      UnixSocketHttpResponse(500, "{}"),
      ok("not json"),
      ok("""{"nodes":[],"errors":[]}"""),
      ok("""{"nodes":[{"name":"node-1","address":" "}]}""")
    )
    failures.foreach { failure =>
      val (client, _) = routingClient {
        case "/slurm/v0.0.42/job/4"       => ok(runningJobBody)
        case "/slurm/v0.0.42/node/node-1" => failure
      }
      client.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
    }
    val (unreachable, _) = routingClient {
      case "/slurm/v0.0.42/job/4"       => ok(runningJobBody)
      case "/slurm/v0.0.42/node/node-1" => throw new IOException("Connection refused")
    }
    unreachable.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
  }

  it should "report a refused token on the node lookup as unusable" in {
    val (client, _) = routingClient {
      case "/slurm/v0.0.42/job/4"       => ok(runningJobBody)
      case "/slurm/v0.0.42/node/node-1" => tokenRefused
    }
    client.lookupJob(4L, credentials()) shouldBe SlurmTokenUnusable
  }

  // The name goes into the request line of a hand-written HTTP request.
  it should "not put a node name that is not a host name into a request" in {
    val (client, requests) = routingClient {
      case "/slurm/v0.0.42/job/4" =>
        ok("""{"jobs":[{"job_state":["RUNNING"],"batch_host":"node-1 HTTP/1.1\r\nX: y"}]}""")
    }
    client.lookupJob(4L) shouldBe a[SlurmJobUnavailable]
    requests() should have length 1
  }

  private def credentials(userName: String = "alice", token: String = "aaa.bbb.ccc") =
    SlurmCredentials.parse(Some(userName), Some(token))

  private val tokenRefused = UnixSocketHttpResponse(
    511,
    """{"errors":[{"error_number":1007,"error":"Protocol authentication error"}]}"""
  )

  private def recording(answer: UnixSocketHttpResponse) = {
    var seen = List.empty[Seq[(String, String)]]
    val client = new SlurmRestClient(
      (_, _, _, headers) => {
        seen = seen :+ headers
        answer
      },
      "v0.0.42"
    )
    (client, () => seen)
  }

  "SlurmCredentials.parse" should "mean no credentials when both are blank" in {
    SlurmCredentials.parse(None, None) shouldBe None
    SlurmCredentials.parse(Some("  "), Some("")) shouldBe None
  }

  it should "require both" in {
    an[InvalidSlurmCredentials] should be thrownBy SlurmCredentials.parse(Some("alice"), None)
    an[InvalidSlurmCredentials] should be thrownBy SlurmCredentials.parse(None, Some("a.b.c"))
  }

  // Both go verbatim into headers of a hand-written HTTP request.
  it should "refuse anything that could add a header or smuggle a request" in {
    Seq(
      ("alice\r\nX-Injected: 1", "a.b.c"),
      ("alice", "a.b.c\r\nX-Injected: 1"),
      ("alice\nX-Injected: 1", "a.b.c"),
      ("al ice", "a.b.c"),
      ("alice", "a b c")
    ).foreach {
      case (userName, token) =>
        an[InvalidSlurmCredentials] should be thrownBy
          SlurmCredentials.parse(Some(userName), Some(token))
    }
  }

  it should "not repeat what was entered when refusing it" in {
    val secret = "not a token"
    val thrown = the[InvalidSlurmCredentials] thrownBy
      SlurmCredentials.parse(Some("alice"), Some(secret))
    thrown.getMessage should not include secret
  }

  it should "keep the token out of its string form" in {
    credentials().get.toString should not include "aaa.bbb.ccc"
  }

  "the client" should "send credentials on every kind of request" in {
    val expected = Seq("X-SLURM-USER-NAME" -> "alice", "X-SLURM-USER-TOKEN" -> "aaa.bbb.ccc")
    val (client, seen) = recording(UnixSocketHttpResponse(200, """{"job_id":1,"status":[]}"""))
    client.submitJob(Json.obj("job" -> Json.obj()), credentials())
    client.lookupJob(1, credentials())
    client.cancelJob(1, credentials())
    seen() shouldBe Seq(expected, expected, expected)
  }

  it should "send no headers without credentials" in {
    val (client, seen) = recording(UnixSocketHttpResponse(200, """{"job_id":1,"status":[]}"""))
    client.submitJob(Json.obj("job" -> Json.obj()))
    client.lookupJob(1)
    client.cancelJob(1)
    seen().flatten shouldBe empty
  }

  // Real answers: slurmrestd passes the token through, and slurmctld refuses it.
  it should "report a refused token on submit, as what it is" in {
    val (client, _) = recording(tokenRefused)
    a[SlurmTokenRejected] should be thrownBy
      client.submitJob(Json.obj("job" -> Json.obj()), credentials())
  }

  it should "report a refused token on cancel, as what it is" in {
    val (client, _) = recording(tokenRefused)
    a[SlurmTokenRejected] should be thrownBy client.cancelJob(1, credentials())
  }

  // Reading this as a gone job would retire a unit whose job is still running.
  it should "not take a refused token to mean the job is gone" in {
    val (client, _) = recording(tokenRefused)
    client.lookupJob(1, credentials()) shouldBe SlurmTokenUnusable
  }
}
