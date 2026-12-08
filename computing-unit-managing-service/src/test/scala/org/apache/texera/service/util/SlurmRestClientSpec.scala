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
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.CollectionHasAsScala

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

  private val container =
    SlurmUnitContainer.parse("docker", "registry.example/cu:1", "IfNotPresent")

  /**
    * Runs a generated script against a stand-in for the runtime on PATH, which logs each call. Its
    * `run` lives for FAKE_RUN_SECONDS, or until an `rm` removes it as the runtime would, and then
    * exits with FAKE_EXIT. It also records the SECRET it saw, which the container would receive.
    */
  private class FakeRuntime(runtime: String) {
    val dir: Path = Files.createTempDirectory("slurm-runtime-spec")
    Files.writeString(
      dir.resolve(runtime),
      """#!/bin/bash
        |d=$(dirname "$0")
        |printf '%s\n' "$*" >> "$d/calls"
        |case "$1" in
        |  run)
        |    printf '%s' "${SECRET-unset}" > "$d/secret"
        |    sleep "${FAKE_RUN_SECONDS:-0}" & echo $! > "$d/pid"
        |    wait
        |    exit "${FAKE_EXIT:-0}" ;;
        |  rm)
        |    [ -f "$d/pid" ] && kill "$(cat "$d/pid")" 2>/dev/null
        |    exit 0 ;;
        |esac
        |""".stripMargin
    )
    dir.resolve(runtime).toFile.setExecutable(true)

    def start(script: String, env: (String, String)*): java.lang.Process = {
      val builder = new ProcessBuilder("bash", "-c", script)
        .redirectErrorStream(true)
        .redirectOutput(dir.resolve("out").toFile)
      builder.environment().clear()
      builder.environment().put("PATH", s"$dir:/usr/bin:/bin")
      env.foreach { case (name, value) => builder.environment().put(name, value) }
      builder.start()
    }

    def calls: Seq[String] =
      if (Files.exists(dir.resolve("calls"))) Files.readAllLines(dir.resolve("calls")).asScala.toSeq
      else Seq.empty

    def secretSeen: String = Files.readString(dir.resolve("secret"))

    def awaitRunning(): Unit = {
      val deadline = System.nanoTime() + 10.seconds.toNanos
      while (!Files.exists(dir.resolve("pid")) && System.nanoTime() < deadline) Thread.sleep(50)
      Files.exists(dir.resolve("pid")) shouldBe true
    }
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
      SlurmJobRequest.build(template, 9, Map("A" -> "1", "B" -> 2), Map("ID" -> "9"), container)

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
      Map.empty,
      container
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
      Map.empty,
      container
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
      Map("USER_JWT_TOKEN" -> "owner"),
      container
    )
    (built \ "job" \ "environment").as[Seq[String]] shouldBe Seq("USER_JWT_TOKEN=owner")
  }

  it should "keep a value holding '=' whole" in {
    val built = SlurmJobRequest.build(
      """{"job":{"environment":["OPTS=-Da=b -Dc=d"]}}""",
      9,
      Map.empty,
      Map.empty,
      container
    )
    (built \ "job" \ "environment").as[Seq[String]] shouldBe Seq("OPTS=-Da=b -Dc=d")
  }

  it should "name the job after the unit, unless the administrator named it" in {
    val named =
      SlurmJobRequest.build("""{"job":{"name":"mine"}}""", 9, Map.empty, Map.empty, container)
    (named \ "job" \ "name").get shouldBe JsString("mine")
    val unnamed = SlurmJobRequest.build("""{"job":{}}""", 9, Map.empty, Map.empty, container)
    (unnamed \ "job" \ "name").get shouldBe JsString("texera-computing-unit-9")
  }

  it should "run the unit's container with all but the node's variables, unless the administrator wrote a script" in {
    val own = SlurmJobRequest.build(
      """{"job":{"script":"mine"}}""",
      9,
      Map.empty,
      Map.empty,
      throw new AssertionError("an administrator's script needs no container")
    )
    (own \ "job" \ "script").get shouldBe JsString("mine")

    val generated = SlurmJobRequest.build(
      """{"job":{"environment":["PATH=/usr/bin","JAVA_HOME=/opt/jdk","JAVA_OPTS=-Xmx1g"]}}""",
      9,
      Map("STORAGE_JDBC_URL" -> "jdbc:x"),
      Map("TEXERA_CU_ID" -> 9),
      container
    )
    (generated \ "job" \ "script").get shouldBe JsString(
      SlurmJobRequest.script(9, container, Seq("JAVA_OPTS", "STORAGE_JDBC_URL", "TEXERA_CU_ID"))
    )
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
          Map.empty,
          container
        )
      }
    }
  }

  "SlurmJobRequest.script" should "run the image on the node's network, in the job's allocation" in {
    val docker = new FakeRuntime("docker")
    val script = SlurmJobRequest.script(9, container, Seq("A", "SECRET"))
    val run = docker.start(
      script,
      "SLURM_CPUS_ON_NODE" -> "4",
      "SLURM_MEM_PER_NODE" -> "3000",
      "SECRET" -> "s3cr3t",
      "FAKE_EXIT" -> "3"
    )

    exitOf(run) shouldBe 3
    docker.calls shouldBe Seq(
      "rm -f texera-cu-9",
      "run --rm --name texera-cu-9 --network host --pull missing --label org.apache.texera.cuid=9 " +
        "--cpus 4 --memory 3000m -e A -e SECRET registry.example/cu:1",
      "rm -f texera-cu-9"
    )
    docker.secretSeen shouldBe "s3cr3t"
  }

  it should "derive the memory from a per-CPU request, and leave out limits Slurm did not set" in {
    val script = SlurmJobRequest.script(9, container, Seq.empty)
    val perCpu = new FakeRuntime("docker")
    exitOf(perCpu.start(script, "SLURM_CPUS_ON_NODE" -> "2", "SLURM_MEM_PER_CPU" -> "500"))
    perCpu.calls(1) should include("--cpus 2 --memory 1000m registry")
    val unset = new FakeRuntime("docker")
    exitOf(unset.start(script))
    unset.calls(1) should endWith("--label org.apache.texera.cuid=9 registry.example/cu:1")
  }

  // dockerd keeps a container whose client was killed, with the ports the node's next unit needs.
  it should "remove the container when Slurm stops the job" in {
    val docker = new FakeRuntime("docker")
    val run = docker.start(
      SlurmJobRequest.script(9, container, Seq.empty),
      "SLURM_CPUS_ON_NODE" -> "4",
      "FAKE_RUN_SECONDS" -> "60"
    )
    docker.awaitRunning()

    run.destroy()

    exitOf(run) shouldBe 143
    docker.calls.last shouldBe "rm -f texera-cu-9"
  }

  it should "leave the limits to the job's cgroup under podman, and pass the image as one word" in {
    val podman = new FakeRuntime("podman")
    val odd = SlurmUnitContainer.parse("podman", "reg/cu:1 $(touch pwned)'", "Always")
    exitOf(podman.start(SlurmJobRequest.script(9, odd, Seq("A")), "SLURM_CPUS_ON_NODE" -> "4"))
    podman.calls(1) shouldBe
      "run --rm --name texera-cu-9 --network host --pull always --label org.apache.texera.cuid=9 " +
        "-e A reg/cu:1 $(touch pwned)'"
    Files.exists(podman.dir.resolve("pwned")) shouldBe false
  }

  "SlurmUnitContainer.parse" should "take Kubernetes' pull policies" in {
    Seq("Always" -> "always", "IfNotPresent" -> "missing", "Never" -> "never").foreach {
      case (policy, flag) =>
        SlurmUnitContainer.parse(" docker ", " img ", policy).pullFlag shouldBe flag
    }
  }

  it should "refuse a runtime, image or pull policy it cannot use" in {
    an[InvalidSlurmUnitContainer] should be thrownBy SlurmUnitContainer.parse(
      "lxc",
      "img",
      "Always"
    )
    an[InvalidSlurmUnitContainer] should be thrownBy SlurmUnitContainer.parse(
      "docker",
      " ",
      "Always"
    )
    an[InvalidSlurmUnitContainer] should be thrownBy
      SlurmUnitContainer.parse("docker", "img", "always")
  }

  "SlurmUnitAddress.resolve" should "substitute the node into the template" in {
    SlurmUnitAddress.resolve("{node}:8085", "node-1", None) shouldBe Some("node-1:8085")
    SlurmUnitAddress.resolve("{node}.hpc.example.edu:9000", "n2", Some("10.0.0.2")) shouldBe
      Some("n2.hpc.example.edu:9000")
  }

  it should "substitute the node's address, and give none until it is known" in {
    SlurmUnitAddress.resolve("{address}:8085", "n2", Some("10.0.0.2")) shouldBe
      Some("10.0.0.2:8085")
    SlurmUnitAddress.resolve("{address}:8085", "n2", None) shouldBe None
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
