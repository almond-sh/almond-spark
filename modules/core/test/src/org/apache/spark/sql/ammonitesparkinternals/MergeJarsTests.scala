package org.apache.spark.sql.ammonitesparkinternals

import utest._

object MergeJarsTests extends TestSuite {
  val tests = Tests {

    test("no user JARs") {
      val dir      = os.temp.dir(prefix = "ammonite-spark-tests")
      val computed = Seq(dir / "a.jar", dir / "b.jar").map(_.toNIO.toUri)
      try {
        val merged = AmmoniteSparkSessionBuilder.mergeJars("", computed)
        assert(merged == computed.map(_.toASCIIString))
      }
      finally os.remove.all(dir)
    }

    test("keep user JARs first") {
      val dir = os.temp.dir(prefix = "ammonite-spark-tests")
      try {
        val computed = Seq(dir / "a.jar", dir / "b.jar").map(_.toNIO.toUri)
        val userJars = "https://example.com/app_1.jar, https://example.com/app_2.jar,"
        val merged   = AmmoniteSparkSessionBuilder.mergeJars(userJars, computed)
        val expected = Seq(
          "https://example.com/app_1.jar",
          "https://example.com/app_2.jar"
        ) ++ computed.map(_.toASCIIString)
        assert(merged == expected)
      }
      finally os.remove.all(dir)
    }

    test("don't duplicate JARs also passed by users") {
      val dir = os.temp.dir(prefix = "ammonite-spark-tests")
      try {
        os.write(dir / "a.jar", "")
        os.write(dir / "b.jar", "")
        val computed = Seq(dir / "a.jar", dir / "b.jar").map(_.toNIO.toUri)
        // user passes a.jar as a plain path rather than as a URI
        val userJars = s"${dir / "a.jar"},https://example.com/app.jar"
        val merged   = AmmoniteSparkSessionBuilder.mergeJars(userJars, computed)
        val expected = Seq(
          (dir / "a.jar").toString,
          "https://example.com/app.jar",
          computed(1).toASCIIString
        )
        assert(merged == expected)
      }
      finally os.remove.all(dir)
    }
  }
}
