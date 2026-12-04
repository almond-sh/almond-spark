package ammonite.spark

import java.util.jar.JarOutputStream

import ammonite.spark.fromammonite.TestRepl
import utest._

// Checks that JARs passed by users via spark.jars aren't discarded by ammonite-spark
// (https://github.com/almond-sh/almond-spark/issues/149)
class UserJarsTestsDefinitions(sparkVersion: String, master: String, conf: (String, String)*)
    extends TestSuite {

  Init.setupLog4j(sparkVersion)

  private val userJar = {
    val dir = os.temp.dir(prefix = "ammonite-spark-user-jars", deleteOnExit = true)
    val f   = dir / "user-provided-test.jar"
    val os0 = os.write.outputStream(f)
    try new JarOutputStream(os0).close()
    finally os0.close()
    f
  }

  val check = new TestRepl

  check.session(
    Init.init(master, sparkVersion, conf :+ ("spark.jars" -> userJar.toString))
  )

  override def utestAfterAll() =
    check.session(Init.end)

  val tests = Tests {

    test("user-provided spark.jars are kept") {
      check.session(
        """
            @ val jars = sc.listJars()

            @ assert(jars.exists(_.endsWith("/user-provided-test.jar")), jars.toString)

            @ assert(jars.exists(_.contains("ammonite-spark")), jars.toString)
         """
      )
    }

  }

}
