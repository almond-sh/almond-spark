package org.apache.spark.sql

import me.shadaj.scalapy.interpreter.PyValue
import me.shadaj.scalapy.py
import me.shadaj.scalapy.readwrite.{Reader, Writer}
import org.apache.spark.sql.ammonitesparkinternals.PySparkGateway

/** Passes DataFrames between Scala and PySpark, once [[AmmoniteSparkSession.initPySpark]] was
  * called
  *
  * Import its content to pass Scala DataFrames and Datasets to `%%python` cells with `-i`, and to
  * get PySpark DataFrames back as Scala DataFrames with `-o name:DataFrame`:
  * {{{
  *   @ import org.apache.spark.sql.PySparkInterop._
  *
  *   @ val df = spark.range(10).toDF("n")
  *
  *   @ %%python -i df -o doubled:DataFrame
  *     doubled = df.selectExpr("n * 2 AS n")
  *
  *   @ doubled.count()
  * }}}
  *
  * The same JVM objects are used on both sides, nothing gets copied. This needs ScalaPy, and is
  * kept apart from [[AmmoniteSparkSession]], so that the latter doesn't refer to ScalaPy classes.
  */
object PySparkInterop {

  /** A PySpark DataFrame wrapping `ds` (as a DataFrame) */
  def toPython(ds: Dataset[_]): py.Dynamic =
    PySparkGateway.toPython(ds)

  /** The DataFrame a PySpark DataFrame wraps */
  def fromPython(df: py.Any): DataFrame =
    PySparkGateway.fromPython(df)

  /** Converts Datasets to PySpark DataFrames, like for `%%python -i` */
  implicit def datasetWriter[T]: Writer[Dataset[T]] =
    new Writer[Dataset[T]] {
      override def write(ds: Dataset[T]): PyValue =
        Writer.anyWriter[py.Any].write(toPython(ds))
    }

  /** Converts PySpark DataFrames to DataFrames, like for `%%python -o name:DataFrame` */
  implicit val dataFrameReader: Reader[DataFrame] =
    new Reader[DataFrame] {
      override def read(value: PyValue): DataFrame =
        fromPython(py.Any.populateWith(value))
    }
}
