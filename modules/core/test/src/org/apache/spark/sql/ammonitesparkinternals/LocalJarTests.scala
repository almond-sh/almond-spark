package org.apache.spark.sql.ammonitesparkinternals

import java.io.ByteArrayOutputStream
import java.net.URI
import java.util.zip.{ZipEntry, ZipOutputStream}

import utest._

object LocalJarTests extends TestSuite {

  private def zip(entries: (String, Array[Byte])*): Array[Byte] = {
    val baos = new ByteArrayOutputStream
    val zos  = new ZipOutputStream(baos)
    for ((name, content) <- entries) {
      zos.putNextEntry(new ZipEntry(name))
      zos.write(content)
      zos.closeEntry()
    }
    zos.close()
    baos.toByteArray
  }

  private val embeddedDir = "coursier/bootstrap/launcher/jars"

  val tests = Tests {

    test("jar file names") {
      val nested = new URI(s"jar:file:/a/launcher.jar!/$embeddedDir/scala-library-2.13.18.jar!/")
      assert(AmmoniteSparkSessionBuilder.jarFileName(nested) == "scala-library-2.13.18.jar")
      val file = new URI("file:/a/b/foo-sources.jar")
      assert(AmmoniteSparkSessionBuilder.jarFileName(file) == "foo-sources.jar")
      assert(AmmoniteSparkSessionBuilder.isSourcesJar(file))
      assert(!AmmoniteSparkSessionBuilder.isSourcesJar(nested))
      assert(
        AmmoniteSparkSessionBuilder.isSourcesJar(
          new URI(s"jar:file:/a/l.jar!/$embeddedDir/x-sources.jar!/")
        )
      )
    }

    test("scala JARs") {
      assert(
        AmmoniteSparkSessionBuilder.scalaJarPrefix("scala-library-2.13.18.jar") == Some(
          "scala-library-"
        )
      )
      assert(
        AmmoniteSparkSessionBuilder.scalaJarPrefix("scala-reflect-2.12.20.jar") == Some(
          "scala-reflect-"
        )
      )
      assert(
        AmmoniteSparkSessionBuilder.scalaJarPrefix("scala-library-2.13.18-sources.jar").isEmpty
      )
      assert(AmmoniteSparkSessionBuilder.scalaJarPrefix("scala3-library_3-3.3.6.jar").isEmpty)
      assert(AmmoniteSparkSessionBuilder.scalaJarPrefix("launcher.jar").isEmpty)
    }

    test("copy JARs embedded in other JARs") {
      val dir = os.temp.dir(prefix = "ammonite-spark-tests")
      try {
        val deepest = zip("deepest.txt" -> "deepest".getBytes("UTF-8"))
        val inner = zip(
          "inner.txt"           -> "inner".getBytes("UTF-8"),
          "lib/deepest-1.0.jar" -> deepest
        )
        // Like coursier launchers, with a shell preamble before the ZIP content
        val launcher = dir / "launcher dir" / "launcher.jar"
        os.write(
          launcher,
          "#!/usr/bin/env sh\nexec java -jar \"$0\" \"$@\"\n".getBytes("UTF-8") ++
            zip(s"$embeddedDir/inner-1.0.jar" -> inner),
          createFolders = true
        )
        val launcherUri = launcher.toNIO.toUri.toASCIIString

        val innerUri  = new URI(s"jar:$launcherUri!/$embeddedDir/inner-1.0.jar!/")
        val innerCopy = AmmoniteSparkSessionBuilder.localJar(innerUri)
        assert(innerCopy.exists(_.getScheme == "file"))
        val innerPath = os.Path(java.nio.file.Paths.get(innerCopy.get))
        assert(innerPath.last == "inner-1.0.jar")
        assert(os.read.bytes(innerPath).sameElements(inner))
        // Copied only once
        assert(AmmoniteSparkSessionBuilder.localJar(innerUri) == innerCopy)

        val deepestUri =
          new URI(s"jar:$launcherUri!/$embeddedDir/inner-1.0.jar!/lib/deepest-1.0.jar!/")
        val deepestPath = AmmoniteSparkSessionBuilder.localJar(deepestUri)
          .map(uri => os.Path(java.nio.file.Paths.get(uri)))
        assert(deepestPath.exists(_.last == "deepest-1.0.jar"))
        assert(os.read.bytes(deepestPath.get).sameElements(deepest))

        // The launcher itself
        assert(
          AmmoniteSparkSessionBuilder.localJar(new URI(s"jar:$launcherUri!/")) ==
            Some(new URI(launcherUri))
        )

        val missing = new URI(s"jar:$launcherUri!/$embeddedDir/nope.jar!/")
        assert(AmmoniteSparkSessionBuilder.localJar(missing).isEmpty)

        val file = new URI("file:/a/b.jar")
        assert(AmmoniteSparkSessionBuilder.localJar(file) == Some(file))
      }
      finally os.remove.all(dir)
    }
  }
}
