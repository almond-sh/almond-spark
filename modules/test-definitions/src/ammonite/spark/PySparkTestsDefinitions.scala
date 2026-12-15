package ammonite.spark

import ammonite.spark.fromammonite.TestRepl
import utest._

/** PySpark using the SparkSession created from Scala, via `AmmoniteSparkSession.initPySpark`
  *
  * Python code runs in `%%python` commands, that ammonite-scalapy handles. Their results are
  * checked via the Scala values they bind (`-o`), that Ammonite prints, as what Python prints goes
  * straight to the standard output.
  *
  * Needs a Python environment with the PySpark version matching `sparkVersion`, at `VIRTUAL_ENV`
  * (ammonite-scalapy points ScalaPy at its Python).
  */
class PySparkTestsDefinitions(sparkVersion: String, master: String) extends TestSuite {

  Init.setupLog4j(sparkVersion)

  private def scalapyVersion         = "0.5.2"
  private def ammoniteScalapyVersion = "0.16.0"

  val check: TestRepl = new TestRepl

  check.session(Init.init(master, sparkVersion, Nil))

  check.session(
    s"""
            @ //> using dep me.shadaj::scalapy-core:$scalapyVersion

            @ //> using dep sh.almond::ammonite-scalapy:$ammoniteScalapyVersion

            @ almond.scalapy.Ammonite.initPython()

            @ AmmoniteSparkSession.initPySpark(spark)
    """
  )

  override def utestAfterAll() =
    check.session(Init.end)

  val tests = Tests {

    test("same session") {
      check.session(
        """
            @ %%python -o appId:String,version:String
            @ appId = sc.applicationId
            @ version = spark.version

            @ val sameApp = appId == sc.applicationId
            sameApp: Boolean = true

            @ val sameVersion = version == spark.version
            sameVersion: Boolean = true
        """
      )
    }

    test("dataframes") {
      check.session(
        """
            @ %%python -o total:Long
            @ df = spark.range(10).selectExpr("id * 2 AS d")
            @ total = df.groupBy().sum("d").collect()[0][0]
            total: Long = 90L
        """
      )
    }

    test("python functions") {
      // these run in Python workers, launched by the executors
      check.session(
        """
            @ %%python -o squares:Long,plusOne:Long
            @ from pyspark.sql.functions import udf
            @ squares = sc.parallelize(range(10), 4).map(lambda x: x * x).sum()
            @ plus_one = udf(lambda x: x + 1, "long")
            @ plusOne = spark.range(10).select(plus_one("id").alias("n")).groupBy().sum("n").collect()[0][0]
            squares: Long = 285L
            plusOne: Long = 55L
        """
      )
    }

    test("accumulators") {
      // their updates are sent by the executors to a server in the Python of the driver
      check.session(
        """
            @ %%python -o accumulated:Long
            @ acc = sc.accumulator(0)
            @ sc.parallelize(range(10), 4).foreach(lambda x: acc.add(x))
            @ accumulated = acc.value
            accumulated: Long = 45L
        """
      )
    }

    test("tables") {
      check.session(
        """
            @ spark.range(5).createOrReplaceTempView("from_scala")

            @ %%python -o fromScala:Long
            @ fromScala = spark.table("from_scala").count()
            @ spark.range(7).createOrReplaceTempView("from_python")
            fromScala: Long = 5L

            @ val fromPython = spark.table("from_python").count()
            fromPython: Long = 7L
        """
      )
    }

    test("errors") {
      check.fail(
        "%%python\nspark.sql(\"SELECT * FROM does_not_exist\")",
        _.contains("AnalysisException")
      )
    }

    test("python threads") {
      check.session(
        """
            @ %%python -o fromThread:Long
            @ import threading
            @ results = []
            @ thread = threading.Thread(target=lambda: results.append(spark.range(3).count()))
            @ thread.start()
            @ thread.join()
            @ fromThread = results[0]
            fromThread: Long = 3L
        """
      )
    }

    test("new session") {
      // a new session of the same SparkContext, bound to other names
      check.session(
        """
            @ val other = spark.newSession()

            @ other.range(2).createOrReplaceTempView("only_in_other")

            @ AmmoniteSparkSession.initPySpark(other, sessionName = "other", contextName = "otherSc")

            @ %%python -o sameContext:Boolean,inOther:Long,inSpark:Boolean
            @ sameContext = otherSc is sc
            @ inOther = other.table("only_in_other").count()
            @ inSpark = spark.catalog.tableExists("only_in_other")
            sameContext: Boolean = true
            inOther: Long = 2L
            inSpark: Boolean = false
        """
      )
    }

    test("new spark context") {
      // the Python SparkContext of the former session is replaced by one for the new session
      check.session(
        s"""
            @ spark.stop()

            @ val spark = AmmoniteSparkSession.builder().appName("pyspark-tests-2").master("$master").getOrCreate()

            @ AmmoniteSparkSession.initPySpark(spark)

            @ %%python -o appName:String,squares:Long
            @ appName = sc.appName
            @ squares = sc.parallelize(range(4)).map(lambda x: x * x).sum()
            appName: String = "pyspark-tests-2"
            squares: Long = 14L
        """
      )
    }
  }
}
