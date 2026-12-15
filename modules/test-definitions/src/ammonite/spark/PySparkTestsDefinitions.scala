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

            @ import spark.implicits._

            @ import org.apache.spark.sql.PySparkInterop._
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

    test("broadcasts") {
      check.session(
        """
            @ %%python -o fromBroadcast:Long
            @ values = sc.broadcast([10, 20, 30])
            @ fromBroadcast = sc.parallelize(range(3), 3).map(lambda i: values.value[i]).sum()
            fromBroadcast: Long = 60L
        """
      )
    }

    test("scala values in python") {
      check.session(
        """
            @ val numbers = Seq(3L, 1L, 2L)

            @ val label = "abc"

            @ val factor = 10

            @ %%python -i numbers,label,factor -o total:Long,labels:String
            @ df = spark.createDataFrame([(n, label) for n in numbers], "n LONG, label STRING")
            @ total = df.selectExpr(f"sum(n * {factor})").collect()[0][0]
            @ labels = ",".join(sorted(set(r.label for r in df.collect())))
            total: Long = 60L
            labels: String = "abc"
        """
      )
    }

    test("python values in scala") {
      check.session(
        """
            @ %%python -o ids:Seq[Long],counts:Map[String, Long]
            @ ids = [r.id for r in spark.range(5).collect()]
            @ keys = spark.createDataFrame([("a",), ("b",), ("a",)], "k STRING")
            @ counts = {r.k: r["count"] for r in keys.groupBy("k").count().collect()}

            @ val idsSum = spark.createDataset(ids).selectExpr("sum(value)").collect()(0).getLong(0)
            idsSum: Long = 10L

            @ val aCount = counts("a")
            aCount: Long = 2L
        """
      )
    }

    test("dataframes from scala") {
      check.session(
        """
            @ case class Point(x: Int, y: Int)
            defined class Point

            @ val points = Seq(Point(1, 2), Point(3, 4)).toDS()

            @ val people = Seq(("alice", 30), ("bob", 25)).toDF("name", "age")

            @ %%python -i people,points -o older:String,pointSum:Long,areDataFrames:Boolean
            @ from pyspark.sql import DataFrame
            @ areDataFrames = isinstance(people, DataFrame) and isinstance(points, DataFrame)
            @ older = people.filter("age > 26").collect()[0]["name"]
            @ pointSum = points.selectExpr("sum(x + y)").collect()[0][0]
            older: String = "alice"
            pointSum: Long = 10L
            areDataFrames: Boolean = true
        """
      )
    }

    test("dataframes from python") {
      check.session(
        """
            @ %%python -o adults:DataFrame
            @ people = spark.createDataFrame(
            @     [("alice", 30), ("bob", 17), ("carol", 41)],
            @     "name STRING, age LONG"
            @ )
            @ adults = people.filter("age >= 18")

            @ val adultList = adults.orderBy("name").as[(String, Long)].collect().toList
            adultList: List[(String, Long)] = List(("alice", 30L), ("carol", 41L))
        """
      )
    }

    test("dataframes round trip") {
      // the Python UDF that Python adds is run by a job started from Scala
      check.session(
        """
            @ val base = spark.range(5).toDF("n")

            @ %%python -i base -o withSquares:DataFrame
            @ from pyspark.sql.functions import udf
            @ square = udf(lambda x: x * x, "long")
            @ withSquares = base.withColumn("sq", square("n"))

            @ val squaresSum = withSquares.selectExpr("sum(sq)").collect()(0).getLong(0)
            squaresSum: Long = 30L

            @ val explicitly = PySparkInterop.fromPython(PySparkInterop.toPython(base)).count()
            explicitly: Long = 5L
        """
      )
    }

    test("not a dataframe") {
      check.fail(
        "%%python -o notADataFrame:DataFrame\nnotADataFrame = 42",
        _.contains("Cannot convert 'notADataFrame' (int) to DataFrame")
      )
    }

    test("udfs") {
      check.session(
        """
            @ val twice = spark.udf.register("scala_twice", (x: Long) => x * 2)

            @ %%python -o viaScalaUdf:Long
            @ from pyspark.sql.functions import expr
            @ twice = spark.range(5).select(expr("scala_twice(id)").alias("t"))
            @ viaScalaUdf = twice.groupBy().sum("t").collect()[0][0]
            @ spark.udf.register("py_plus_one", lambda x: x + 1, "long")
            viaScalaUdf: Long = 20L

            @ val viaPythonUdf = spark.sql("SELECT sum(py_plus_one(id)) FROM range(10)").collect()(0).getLong(0)
            viaPythonUdf: Long = 55L
        """
      )
    }

    test("pandas") {
      // Arrow batches go through sockets between the JVM and Python
      check.session(
        """
            @ %%python -o pandasSum:Long,fromPandas:Long
            @ import pandas as pd
            @ from pyspark.sql.functions import pandas_udf
            @ spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
            @ pandasSum = int(spark.range(5).toPandas()["id"].sum())
            @ fromPandas = spark.createDataFrame(pd.DataFrame({"x": [1, 2, 3]})).count()
            @ @pandas_udf("long")
            @ def times_three(s: pd.Series) -> pd.Series:
            @     return s * 3
            @ spark.udf.register("times_three", times_three)
            pandasSum: Long = 10L
            fromPandas: Long = 3L

            @ val viaPandasUdf = spark.sql("SELECT sum(times_three(id)) FROM range(4)").collect()(0).getLong(0)
            viaPandasUdf: Long = 18L
        """
      )
    }

    test("configuration") {
      check.session(
        """
            @ spark.conf.set("ammonite.spark.test.fromScala", "scala-value")

            @ %%python -o fromScala:String
            @ fromScala = spark.conf.get("ammonite.spark.test.fromScala")
            @ spark.conf.set("ammonite.spark.test.fromPython", "python-value")
            fromScala: String = "scala-value"

            @ val fromPython = spark.conf.get("ammonite.spark.test.fromPython")
            fromPython: String = "python-value"
        """
      )
    }

    test("caching") {
      check.session(
        """
            @ spark.range(100).createOrReplaceTempView("to_cache")

            @ spark.catalog.cacheTable("to_cache")

            @ %%python -o cachedInPython:Boolean
            @ cachedInPython = spark.catalog.isCached("to_cache")
            @ spark.catalog.uncacheTable("to_cache")
            cachedInPython: Boolean = true

            @ val stillCached = spark.catalog.isCached("to_cache")
            stillCached: Boolean = false
        """
      )
    }

    test("files") {
      check.session(
        """
            @ val dataDir = java.nio.file.Files.createTempDirectory("pyspark-tests").toString

            @ spark.range(4).selectExpr("id", "id * id AS sq").write.json(dataDir + "/from_scala")

            @ %%python -i dataDir -o fromScalaSum:Long
            @ fromScalaSum = spark.read.json(dataDir + "/from_scala").groupBy().sum("sq").collect()[0][0]
            @ spark.range(3).selectExpr("id * 10 AS n").write.parquet(dataDir + "/from_python")
            fromScalaSum: Long = 14L

            @ val fromPythonSum = spark.read.parquet(dataDir + "/from_python").selectExpr("sum(n)").collect()(0).getLong(0)
            fromPythonSum: Long = 30L
        """
      )
    }

    test("global temp views") {
      check.session(
        """
            @ spark.range(6).createOrReplaceGlobalTempView("shared_globally")

            @ %%python -o fromOtherSession:Long
            @ fromOtherSession = spark.newSession().table("global_temp.shared_globally").count()
            fromOtherSession: Long = 6L
        """
      )
    }

    test("job groups") {
      // the JVM thread Python uses gets the job group Python sets
      check.session(
        """
            @ %%python
            @ sc.setJobGroup("pyspark-tests-group", "Started from Python")
            @ spark.range(10).count()
            @ sc.setJobGroup("other-group", "Started from Python too")

            @ val pythonJobs = sc.statusTracker.getJobIdsForGroup("pyspark-tests-group").nonEmpty
            pythonJobs: Boolean = true
        """
      )
    }

    test("streaming") {
      // foreachBatch has the JVM call Python back, via the Py4J callback server
      check.session(
        """
            @ val streamDir = java.nio.file.Files.createTempDirectory("pyspark-tests-stream").toString

            @ Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("n", "s").write.json(streamDir + "/input")

            @ %%python -i streamDir -o batchRows:Long
            @ batch_counts = []
            @ def on_batch(df, batch_id):
            @     batch_counts.append(df.count())
            @ stream = spark.readStream.schema("n LONG, s STRING").json(streamDir + "/input")
            @ query = (
            @     stream.writeStream.foreachBatch(on_batch)
            @     .option("checkpointLocation", streamDir + "/checkpoint")
            @     .trigger(availableNow=True)
            @     .start()
            @ )
            @ query.awaitTermination()
            @ memory_query = (
            @     stream.writeStream.format("memory").queryName("streamed_from_python")
            @     .trigger(availableNow=True)
            @     .start()
            @ )
            @ memory_query.awaitTermination()
            @ batchRows = sum(batch_counts)
            batchRows: Long = 3L

            @ val streamedSum = spark.table("streamed_from_python").selectExpr("sum(n)").collect()(0).getLong(0)
            streamedSum: Long = 6L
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
