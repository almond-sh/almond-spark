package org.apache.spark.sql.almondinternals

import java.io.File
import java.nio.file.Files

import utest._

object SendLogTests extends TestSuite {
  val tests = Tests {

    test("replace home") {
      val sep  = File.separator
      val home = s"${sep}home${sep}alex"
      assert(SendLog.replaceHome(home, home) == "~")
      assert(SendLog.replaceHome(s"$home${sep}foo", home) == s"~${sep}foo")
      assert(
        SendLog.replaceHome(s"Reading $home${sep}a and $home${sep}b", home) ==
          s"Reading ~${sep}a and ~${sep}b"
      )
      assert(
        SendLog.replaceHome(s"${home}ander${sep}foo", home) == s"${home}ander${sep}foo"
      )
    }

    test("create log file and its parent directories") {
      val dir = Files.createTempDirectory("almond-spark-tests")
      val f   = dir.resolve("a").resolve("b").resolve("spark.log")
      try {
        SendLog.createIfNeeded(f.toFile)
        assert(Files.isRegularFile(f))
      }
      finally {
        Files.deleteIfExists(f)
        Files.deleteIfExists(f.getParent)
        Files.deleteIfExists(f.getParent.getParent)
        Files.deleteIfExists(dir)
      }
    }
  }
}
