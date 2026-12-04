package org.apache.spark.sql.ammonitesparkinternals

import java.io.ByteArrayOutputStream
import java.net.URI
import java.util.zip.{ZipEntry, ZipOutputStream}

import scala.collection.JavaConverters._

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

  private def readAll(is: java.io.InputStream): Array[Byte] =
    try {
      val baos = new ByteArrayOutputStream
      val buf  = new Array[Byte](8192)
      Iterator.continually(is.read(buf)).takeWhile(_ >= 0).foreach(baos.write(buf, 0, _))
      baos.toByteArray
    }
    finally is.close()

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

    test("strip JARs embedded in launchers") {
      val dir = os.temp.dir(prefix = "ammonite-spark-tests")
      try {
        val kept = Seq(
          "META-INF/MANIFEST.MF" -> "Manifest-Version: 1.0\n".getBytes("UTF-8"),
          "coursier/bootstrap/launcher/Launcher.class" -> Array[Byte](1, 2, 3),
          "scala/Predef.class"                         -> Array[Byte](4, 5, 6),
          // not under coursier/bootstrap/launcher/jars/, kept
          "lib/other.jar" -> zip("a.txt" -> Array[Byte](7))
        )
        val launcher = dir / "launcher.jar"
        os.write(
          launcher,
          "#!/usr/bin/env sh\nexec java -jar \"$0\" \"$@\"\n".getBytes("UTF-8") ++
            zip(kept ++ Seq(s"$embeddedDir/kernel-1.0.jar" -> zip("b.txt" -> Array[Byte](8))): _*)
        )
        val launcherUri = launcher.toNIO.toUri

        val stripped = AmmoniteSparkSessionBuilder.withoutEmbeddedJars(launcherUri)
        assert(stripped != launcherUri)
        val strippedPath = os.Path(java.nio.file.Paths.get(stripped))
        assert(strippedPath.last == "launcher.jar")
        // Done only once
        assert(AmmoniteSparkSessionBuilder.withoutEmbeddedJars(launcherUri) == stripped)

        val zipFile = new java.util.zip.ZipFile(strippedPath.toIO)
        val content =
          try
            zipFile.entries().asScala.toVector.map { e =>
              e.getName -> readAll(zipFile.getInputStream(e))
            }
          finally zipFile.close()
        assert(content.map(_._1) == kept.map(_._1))
        for (((_, expected), (_, actual)) <- kept.zip(content))
          assert(actual.sameElements(expected))

        // JARs without embedded JARs are left as is
        val plain = dir / "plain.jar"
        os.write(plain, zip(kept: _*))
        val plainUri = plain.toNIO.toUri
        assert(AmmoniteSparkSessionBuilder.withoutEmbeddedJars(plainUri) == plainUri)
        val notAJar = dir / "not-a-jar"
        os.write(notAJar, "foo")
        assert(
          AmmoniteSparkSessionBuilder.withoutEmbeddedJars(
            notAJar.toNIO.toUri
          ) == notAJar.toNIO.toUri
        )
        val missing = (dir / "missing.jar").toNIO.toUri
        assert(AmmoniteSparkSessionBuilder.withoutEmbeddedJars(missing) == missing)
      }
      finally os.remove.all(dir)
    }

    test("strip JARs embedded in a real hybrid launcher") {
      // Optional, as this requires generating a launcher with coursier, like
      //   cs bootstrap -r jitpack --hybrid sh.almond:scala-kernel_2.13.16:0.14.5 \
      //     --shared sh.almond:scala-kernel-api_2.13.16 -o almond-hybrid
      sys.env.get("AMMONITE_SPARK_TEST_HYBRID_LAUNCHER") match {
        case None => "skipped"
        case Some(path) =>
          val launcher = os.Path(path, os.pwd)
          val stripped = os.Path(
            java.nio.file.Paths.get(
              AmmoniteSparkSessionBuilder.withoutEmbeddedJars(launcher.toNIO.toUri)
            )
          )
          val zipFile = new java.util.zip.ZipFile(stripped.toIO)
          val names =
            try zipFile.entries().asScala.map(_.getName).toSet
            finally zipFile.close()
          assert(names.contains("almond/api/JupyterApi.class"))
          assert(names.contains("scala/Predef.class"))
          assert(!names.exists(_.startsWith(embeddedDir + "/")))
          s"${os.size(launcher)} -> ${os.size(stripped)} bytes"
      }
    }
  }
}
