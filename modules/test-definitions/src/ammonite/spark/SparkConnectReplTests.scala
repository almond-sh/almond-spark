package ammonite.spark

import ammonite.compiler.iface.CodeWrapper
import ammonite.spark.fromammonite.TestRepl
import ammonite.spark.fromspark.ExtendedCodeClassWrapper
import utest._

import scala.util.Properties.versionNumberString

/** The Spark Connect counterpart of [[SparkReplTests]].
  *
  * Most of `SparkReplTests` doesn't port: `sc.parallelize`, accumulators, broadcast variables and
  * `sc.getRDDStorageInfo` all need an RDD API, which Connect doesn't have. What's left, and what
  * matters here, is that classes compiled at the prompt and JARs loaded in the session make it to
  * the server.
  */
class SparkConnectReplTests(
  val clientSparkVersion: String,
  val serverSparkVersion: String,
  val remote: String,
  val conf: (String, String)*
) extends TestSuite {

  private def is212 = versionNumberString.startsWith("2.12.")

  Init.setupLog4j(clientSparkVersion)

  // enabled once the Connect client is loaded, see ExtendedCodeClassWrapper
  private val wrapper = new ExtendedCodeClassWrapper

  val check: TestRepl = new TestRepl {
    override def codeWrapper: CodeWrapper = wrapper
  }

  check.session(ConnectInit.init(remote, clientSparkVersion, conf))
  wrapper.enabled = true

  override def utestAfterAll() =
    check.session(ConnectInit.end)

  def sparkSession(code: String): Unit =
    check.session(code)

  def inputUrlOpt: Option[String] =
    Option(Thread.currentThread().getContextClassLoader.getResource("input.txt"))
      .map(_.toURI.toASCIIString)

  val tests = Tests {

    // Beware that indentation of the session snippets is super sensitive.
    // All snippets should have the exact same indentation.

    test("smoke") {
      sparkSession(
        """
            @ val count = spark.range(10).count()
            count: Long = 10L

            @ val sqlRes = spark.sql("select 1 + 1 as n").collect().map(_.getInt(0)).toList
            sqlRes: List[Int] = List(2)
         """
      )
    }

    test("server version") {
      // The session talks to the server, not to a Spark embedded in the Ammonite process - which
      // is what makes the client / server version skew cross value meaningful.
      sparkSession(
        s"""
            @ val version = spark.version
            version: String = "$serverSparkVersion"
         """
      )
    }

    test("REPL defined case class through an encoder") {
      val fieldNamePart = if (is212) "" else "n = "
      sparkSession(
        s"""
            @ import spark.implicits._
            import spark.implicits._

            @ case class Foo(n: Int)
            defined class Foo

            @ val foos = Seq(Foo(1), Foo(2)).toDS().collect().toList
            foos: List[Foo] = List(Foo(${fieldNamePart}1), Foo(${fieldNamePart}2))
         """
      )
    }

    // The Connect counterpart of the "external vars" test of SparkReplTests: the closure of the
    // UDF captures the command wrapper the var lives in, so the class of that wrapper has to make
    // it to the server, and a new one has to be sent once the var is re-assigned.
    test("UDF over a REPL defined var") {
      sparkSession(
        """
            @ import org.apache.spark.sql.functions._
            import org.apache.spark.sql.functions._

            @ var v = 7
            v: Int = 7

            @ def addV = udf((x: Int) => x + v)
            defined function addV

            @ val res1 = spark.range(1, 4).select(addV(col("id").cast("int"))).collect().map(_.getInt(0)).sum
            res1: Int = 27

            @ v = 10

            @ val res2 = spark.range(1, 4).select(addV(col("id").cast("int"))).collect().map(_.getInt(0)).sum
            res2: Int = 36
         """
      )
    }

    test("UDF over a REPL defined class and function") {
      sparkSession(
        """
            @ import org.apache.spark.sql.functions._
            import org.apache.spark.sql.functions._

            @ class C {
            @   def foo = 5
            @ }
            defined class C

            @ def double(x: Int) = x + x
            defined function double

            @ def f = udf((x: Int) => double(x) + (new C).foo)
            defined function f

            @ val res = spark.range(1, 4).select(f(col("id").cast("int"))).collect().map(_.getInt(0)).sum
            res: Int = 27
         """
      )
    }

    // The Connect counterpart of the algebird test of SparkReplTests: a dependency loaded after
    // the session was created has to be uploaded to the server for the UDF below to run there.
    // commons-math3 has no dependencies of its own, and isn't one of the Connect client ones.
    test("dependency loaded after the session was created") {
      sparkSession(
        """
            @ import org.apache.spark.sql.functions._
            import org.apache.spark.sql.functions._

            @ //> using dep org.apache.commons:commons-math3:3.6.1

            @ import org.apache.commons.math3.util.ArithmeticUtils
            import org.apache.commons.math3.util.ArithmeticUtils

            @ def gcdWith12 = udf((x: Int) => ArithmeticUtils.gcd(x, 12))
            defined function gcdWith12

            @ val res = spark.range(1, 7).select(gcdWith12(col("id").cast("int"))).collect().map(_.getInt(0)).toList
            res: List[Int] = List(1, 2, 3, 4, 1, 6)
         """
      )
    }

    test("interacting with files") {
      inputUrlOpt match {
        case None =>
          println("input file not available, not running test")
        case Some(inputUrl) =>
          sparkSession(
            s"""
            @ val lineCount = spark.read.text("$inputUrl").count()
            lineCount: Long = 3L

            @ val words = spark.read.text("$inputUrl").collect().map(_.getString(0).split(" ").length).sorted.toList
            words: List[Int] = List(1, 2, 3)
            """
          )
      }
    }

    // https://github.com/apache/spark/blob/3d5c61e5fd24f07302e39b5d61294da79aa0c2f9/repl/src/test/scala/org/apache/spark/repl/ReplSuite.scala#L240-L259
    test("spark-shell should shadow val/def definitions correctly") {
      sparkSession(
        """
            @ def myMethod() = "first definition"
            defined function myMethod

            @ val tmp = myMethod(); val out = tmp
            tmp: String = "first definition"
            out: String = "first definition"

            @ def myMethod() = "second definition"
            defined function myMethod

            @ val tmp = myMethod(); val out = s"$tmp aabbcc"
            tmp: String = "second definition"
            out: String = "second definition aabbcc"

            @ val a = 1
            a: Int = 1

            @ val b = a; val c = b
            b: Int = 1
            c: Int = 1

            @ val a = 2
            a: Int = 2

            @ val b = a; val c = b
            b: Int = 2
            c: Int = 2

            @ val res = s"!!$b!!"
            res: String = "!!2!!"
        """
      )
    }

    // SparkConnectClient.execute asks every registered ClassFinder for classes on every single
    // action, and uploads whatever it gets back - Spark's own AmmoniteClassFinder hands it the
    // whole session each time. Check ours only ever hands out the classes of the commands that
    // ran since the previous action.
    test("classes are only uploaded once") {
      val filler = (1 to 30)
        .map(n => s"            @ val filler$n = spark.range($n).count()")
        .mkString("\n\n")

      sparkSession(filler)

      sparkSession(
        """
            @ val uploadedBefore = sparkBuilder.uploadedClassCount

            @ val extraCount = spark.range(1).count()
            extraCount: Long = 1L

            @ val uploaded = sparkBuilder.uploadedClassCount - uploadedBefore

            @ val res = uploaded >= 0 && uploaded < 20
            res: Boolean = true
        """
      )
    }

    // Pins down what the Connect session does with sparkContext: up to Spark 3.5 it simply isn't
    // there, from Spark 4 on it is declared on the abstract SparkSession of spark-sql-api and
    // throws a SparkUnsupportedOperationException.
    test("no SparkContext") {
      if (clientSparkVersion.split('.').head.toInt >= 4)
        sparkSession(
          """
            @ val exceptionClass = scala.util.Try(spark.sparkContext).failed.get.getClass.getName
            exceptionClass: String = "org.apache.spark.SparkUnsupportedOperationException"
        """
        )
      else
        sparkSession(
          """
            @ val sc = spark.sparkContext
            error: value sparkContext is not a member
        """
        )
    }

    test("interrupting interrupts running operations") {
      // Ctrl-C in the REPL stops the thread running user code, then runs the post-interrupt
      // hooks. Here, the query runs in the background, and we run the hooks ourselves - several
      // times, as we can't tell from the client when the server started running the query.
      sparkSession(
        """
            @ import org.apache.spark.sql.functions._
            import org.apache.spark.sql.functions._

            @ import scala.concurrent.{Await, Future}, scala.concurrent.duration.DurationInt

            @ def slow = udf { (x: Long) => Thread.sleep(120000L); x }
            defined function slow

            @ val job = Future {
            @   spark.range(0, 4, 1, 4).select(slow(col("id"))).collect()
            @ }(scala.concurrent.ExecutionContext.global)

            @ val deadline = System.currentTimeMillis() + 60000L

            @ while (!job.isCompleted && System.currentTimeMillis() < deadline) {
            @   interp.postInterruptHooks().foreach(_._2())
            @   Thread.sleep(500L)
            @ }

            @ val error = scala.util.Try(Await.result(job, 10.seconds)).failed.toOption.map(_.getMessage)

            @ val interrupted = error.exists(_.contains("OPERATION_CANCELED"))
            interrupted: Boolean = true
        """
      )
    }

  }

}
