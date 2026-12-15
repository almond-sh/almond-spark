package ammsparkbuild

import org.apache.commons.compress.archivers.tar.TarArchiveInputStream
import org.apache.commons.compress.compressors.gzip.GzipCompressorInputStream

import java.nio.charset.StandardCharsets

import scala.util.Using

object SparkHome {

  private def distribUrl(sparkVersion: String, hadoopVersion: String): String =
    "https://github.com/scala-cli/lightweight-spark-distrib/releases/download/v0.1.0/" +
      s"spark-$sparkVersion-bin-hadoop$hadoopVersion.tgz.tgz"

  private def mavenCentralUrl = "https://repo1.maven.org/maven2/"
  private def gcsMirrorUrl    = "https://maven-central.storage-download.googleapis.com/maven2/"

  private[ammsparkbuild] def download(url: String): os.Path = {
    val cache    = coursier.cache.FileCache()
    val artifact = coursier.util.Artifact(url)
    cache.file(artifact).run.unsafeRun(true)(using cache.ec) match {
      case Left(err)   => throw new Exception(s"Error downloading $url: ${err.describe}", err)
      case Right(file) => os.Path(file)
    }
  }

  // Build a local Spark distribution and return its SPARK_HOME.
  // Download a lightweight Spark distrib, run its jar-fetching script, then
  // drop Spark's REPL jar in favour of our stubs.
  // If useGcsMirror is true, the JARs that the distrib lists with Maven Central URLs are
  // downloaded from Google's Maven Central mirror instead. COURSIER_REPOSITORIES doesn't
  // apply to those, as they're downloaded from fixed URLs.
  def createDistributionUnder(
    workingDir: os.Path,
    sparkVersion: String,
    hadoopVersion: String,
    extraJars: Seq[os.Path],
    useGcsMirror: Boolean
  ): os.Path = {
    val archive = download(distribUrl(sparkVersion, hadoopVersion))

    os.proc("tar", "-zxf", archive)
      .call(cwd = workingDir, stdin = os.Inherit, stdout = os.Inherit)

    val sparkDir = os.list(workingDir)
      .filter(os.isDir)
      .find(_.last.startsWith(s"spark-$sparkVersion-"))
      .getOrElse(sys.error(s"No spark-$sparkVersion-* directory found after extracting $archive"))

    if (useGcsMirror) {
      val jarUrls = sparkDir / "fetch-jars" / "jar-urls"
      os.write.over(jarUrls, os.read(jarUrls).replace(mavenCentralUrl, gcsMirrorUrl))
    }

    // The lightweight distrib only ships a script that downloads the actual jars.
    // That's a bash script, that we can't run on Windows, where we download the
    // jars ourselves instead.
    if (scala.util.Properties.isWin)
      fetchJars(sparkDir)
    else
      os.proc(sparkDir / "fetch-jars.sh")
        .call(cwd = sparkDir, stdin = os.Inherit, stdout = os.Inherit)

    // Drop Spark's own REPL jar and use our stubs in its place.
    for (jar <- os.list(sparkDir / "jars") if jar.last.startsWith("spark-repl_"))
      os.remove(jar)
    val presentJars = os.list(sparkDir / "jars").map(_.last).toSet
    for (jar <- extraJars if !presentJars.contains(jar.last))
      os.copy.into(jar, sparkDir / "jars")

    sparkDir
  }

  // Does what the fetch-jars.sh script of the lightweight distribs does, except for
  // the generation of the YARN shuffle service JAR, that isn't needed by our tests:
  // download the JARs listed in fetch-jars/jar-urls, and put them where that file says.
  private def fetchJars(sparkDir: os.Path): Unit = {
    // Each line looks like https://…/scala-library-2.12.8.jar->jars/scala-library-2.12.8.jar
    val entries = os.read.lines(sparkDir / "fetch-jars" / "jar-urls")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { line =>
        line.split("->", 2) match {
          case Array(url, dest) => (url.trim, os.SubPath(dest.trim))
          case _                => sys.error(s"Malformed line in fetch-jars/jar-urls: $line")
        }
      }
    val cache = coursier.cache.FileCache()
    val tasks = entries.map {
      case (url, dest) =>
        cache.file(coursier.util.Artifact(url)).run.map(res => (url, dest, res))
    }
    val results = coursier.util.Task.gather.gather(tasks).unsafeRun(true)(using cache.ec)
    for ((url, dest, res) <- results)
      res match {
        case Left(err) => throw new Exception(s"Error downloading $url: ${err.describe}", err)
        case Right(file) =>
          os.copy(os.Path(file), sparkDir / dest, replaceExisting = true, createFolders = true)
      }
    System.err.println(s"Fetched ${results.length} JARs under $sparkDir")
  }

  def scalaVersionFromSparkDistribVersion(
    sparkVersion: String,
    hadoopVersion: String
  ): String = {
    // Fetch the Spark distrib like above, but don't unpack it: instead, look at the URL list that
    // fetch-jars.sh reads, find the scala-library URL in it, and get the version from that URL
    val archive     = download(distribUrl(sparkVersion, hadoopVersion))
    val jarUrlsPath = "fetch-jars/jar-urls"
    // This is called from the build definition itself, where reading files is only
    // allowed from a watched value.
    val jarUrls = mill.api.BuildCtx.withFilesystemCheckerDisabled {
      Using.resource(
        new TarArchiveInputStream(new GzipCompressorInputStream(os.read.inputStream(archive)))
      ) { tis =>
        Iterator.continually(tis.getNextEntry)
          .takeWhile(_ != null)
          .find(_.getName.endsWith("/" + jarUrlsPath))
          .map(_ => new String(tis.readAllBytes(), StandardCharsets.UTF_8))
          .getOrElse(sys.error(s"No */$jarUrlsPath entry found in $archive"))
      }
    }

    // Each line looks like https://…/scala-library-2.12.8.jar->jars/scala-library-2.12.8.jar
    val versions = jarUrls
      .linesIterator
      .map(_.split("->", 2).head.trim)
      .filter(_.nonEmpty)
      .map(_.split('/').last)
      .filter(_.startsWith("scala-library-"))
      .filter(_.endsWith(".jar"))
      .map(_.stripPrefix("scala-library-").stripSuffix(".jar"))
      .toVector
      .distinct
    assert(
      versions.nonEmpty,
      s"No scala-library URL found in $jarUrlsPath of $archive"
    )
    assert(
      versions.length == 1,
      s"Found too many scala-library URLs in $jarUrlsPath of $archive: $versions"
    )
    val v = versions.head
    assert(
      !v.startsWith("2.11."),
      s"Invalid Scala version for $sparkVersion: $v"
    )
    v
  }
}
