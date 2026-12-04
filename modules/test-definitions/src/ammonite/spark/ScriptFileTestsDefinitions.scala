package ammonite.spark

import java.lang.management.ManagementFactory
import java.util.concurrent.TimeUnit

import utest._

import scala.collection.JavaConverters._
import scala.concurrent.duration.{Duration, DurationInt}

/** Runs actual Ammonite scripts (`amm foo.sc`), in a separate JVM
  *
  * Unlike the REPL, Ammonite doesn't provide a `ReplAPI` to scripts, so ammonite-spark goes through
  * different code paths there. The JVM running the scripts has the classpath passed via
  * `AMMSPARK_AMMONITE_CLASSPATH`, which should contain Ammonite itself (`ammonite.AmmoniteMain`).
  */
class ScriptFileTestsDefinitions(
  sparkVersion: String,
  master: String,
  conf: (String, String)*
) extends TestSuite {

  Init.setupLog4j(sparkVersion)

  private def timeout: Duration = 15.minutes

  private lazy val ammoniteClassPath =
    Option(System.getenv("AMMSPARK_AMMONITE_CLASSPATH")).getOrElse {
      sys.error("AMMSPARK_AMMONITE_CLASSPATH not set")
    }

  private def javaOptions: Seq[String] = {
    // --add-opens and such, that Spark needs on Java >= 9
    val fromCurrentJvm = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toVector
      .filter(arg => arg.startsWith("--add-opens") || arg == "-XX:+IgnoreUnrecognizedVMOptions")
    // set by Init.setupLog4j, so that the Spark logs go to a spark.log file
    val log4jProps = Seq("log4j.configurationFile", "log4j.configuration")
      .flatMap(key => sys.props.get(key).map(value => s"-D$key=$value"))
    Seq("-Xmx1g") ++ fromCurrentJvm ++ log4jProps
  }

  /** Runs a script, made of the passed blocks, with `amm --class-based`
    *
    * @return
    *   the key / values the script printed, on lines like `RESULT key=value`
    */
  private def runScript(name: String, blocks: String*): Map[String, String] = {
    val dir    = os.temp.dir(prefix = "ammonite-spark-script-tests", deleteOnExit = true)
    val script = dir / s"$name.sc"
    val out    = dir / "stdout.txt"
    val err    = dir / "stderr.txt"
    os.write(script, blocks.mkString("\n@\n"))

    val command = Seq(
      (os.Path(sys.props("java.home")) / "bin" / "java").toString
    ) ++ javaOptions ++ Seq(
      "-cp",
      ammoniteClassPath,
      "ammonite.AmmoniteMain",
      "--home",
      (dir / "amm-home").toString,
      "--class-based",
      "--tmp-output-directory",
      script.toString
    )
    val proc     = os.proc(command).spawn(cwd = dir, stdout = out, stderr = err)
    val finished = proc.wrapped.waitFor(timeout.toMillis, TimeUnit.MILLISECONDS)
    if (!finished)
      proc.wrapped.destroyForcibly()

    def output =
      s"""Script:
         |${os.read(script)}
         |
         |Standard output:
         |${if (os.exists(out)) os.read(out) else ""}
         |Standard error:
         |${if (os.exists(err)) os.read(err) else ""}""".stripMargin

    if (!finished)
      throw new Exception(s"Script $name didn't complete within $timeout\n$output")
    val exitCode = proc.wrapped.exitValue()
    if (exitCode != 0)
      throw new Exception(s"Script $name exited with code $exitCode\n$output")

    val prefix = "RESULT "
    val results = os.read.lines(out)
      .filter(_.startsWith(prefix))
      .map(_.stripPrefix(prefix))
      .map { line =>
        line.split("=", 2) match {
          case Array(key, value) => key -> value
          case _                 => sys.error(s"Malformed result line '$line'\n$output")
        }
      }
      .toMap
    if (results.isEmpty)
      throw new Exception(s"No result found in the output of script $name\n$output")
    results
  }

  val tests = Tests {

    test("single block") {
      val results = runScript(
        "single",
        Init.scriptInit(master, sparkVersion, conf) +
          """val n = sc.parallelize(1 to 100, 4).map(_ + 1).sum().toLong
            |println(s"RESULT n=$n")
            |
            |import spark.implicits._
            |val ds = Seq(1, 2, 3).toDS().map(_ * 10).collect().toList
            |println(s"RESULT ds=${ds.mkString(",")}")
            |
            |spark.stop()
            |""".stripMargin
      )
      val expected = Map(
        "n"  -> "5150",
        "ds" -> "10,20,30"
      )
      assert(results == expected)
    }

    test("multiple blocks") {
      val results = runScript(
        "multi",
        Init.scriptImports(sparkVersion),
        Init.scriptSession(master, sparkVersion, conf),
        // things defined in earlier blocks, and used from jobs in later ones
        """case class Foo(i: Int)
          |val incr: Int => Int = _ + 1
          |""".stripMargin,
        """val foos = sc.parallelize(1 to 5, 2).map(Foo(_)).map(f => f.copy(i = incr(f.i))).collect()
          |println(s"RESULT foos=${foos.map(_.i).mkString(",")}")
          |""".stripMargin,
        """import spark.implicits._
          |val ds = Seq(1, 2, 3).toDS().map(_ * 10).collect().toList
          |println(s"RESULT ds=${ds.mkString(",")}")
          |""".stripMargin,
        // dependency added after the SparkSession was created (in scripts, Ammonite ignores
        // `//> using` directives found after Scala code, so `import $ivy` is needed here)
        """import $ivy.`org.jsoup:jsoup:1.17.2`""",
        // Ammonite doesn't let ammonite-spark know about new dependencies in scripts,
        // so these have to be passed to Spark manually via sync()
        """AmmoniteSparkSession.sync()
          |val jsoupJarSent = sc.listJars().exists(_.contains("jsoup"))
          |println(s"RESULT jsoupJarSent=$jsoupJarSent")
          |val texts = sc.parallelize(Seq("<p>a</p>", "<p>b</p>"), 2)
          |  .map(org.jsoup.Jsoup.parse(_).text())
          |  .collect()
          |println(s"RESULT texts=${texts.mkString(",")}")
          |""".stripMargin,
        "spark.stop()"
      )
      val expected = Map(
        "foos"         -> "2,3,4,5,6",
        "ds"           -> "10,20,30",
        "jsoupJarSent" -> "true",
        "texts"        -> "a,b"
      )
      assert(results == expected)
    }

  }

}
