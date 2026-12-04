package org.apache.spark.sql.ammonitesparkinternals

import java.io.File

import utest._

object AmmoniteSparkSessionBuilderTests extends TestSuite {
  val tests = Tests {

    test("pretty dir") {
      val sep  = File.separator
      val home = s"${sep}home${sep}alex"
      assert(AmmoniteSparkSessionBuilder.prettyDir(home, home) == "~")
      assert(AmmoniteSparkSessionBuilder.prettyDir(s"$home${sep}foo", home) == s"~${sep}foo")
      assert(
        AmmoniteSparkSessionBuilder.prettyDir(s"${home}ander${sep}foo", home) ==
          s"${home}ander${sep}foo"
      )
      assert(
        AmmoniteSparkSessionBuilder.prettyDir(s"${sep}other${sep}foo", home) ==
          s"${sep}other${sep}foo"
      )
    }

    test("parse conf") {
      val content =
        """# comment
          |spark.foo  bar
          |spark.equals=value
          |spark.colon: other value
          |
          |  spark.spaces   with spaces  
          |""".stripMargin
      val conf = AmmoniteSparkSessionBuilder.parseConf(content).toMap
      val expected = Map(
        "spark.foo"    -> "bar",
        "spark.equals" -> "value",
        "spark.colon"  -> "other value",
        "spark.spaces" -> "with spaces"
      )
      assert(conf == expected)
    }
  }
}
