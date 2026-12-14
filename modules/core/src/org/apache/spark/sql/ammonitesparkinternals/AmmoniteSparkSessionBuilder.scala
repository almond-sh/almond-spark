package org.apache.spark.sql.ammonitesparkinternals

import java.io.File
import java.net.{InetAddress, URI, URL, URLClassLoader}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import ammonite.interp.api.InterpAPI
import ammonite.repl.api.ReplAPI
import coursier.cputil.ClassPathUtil
import coursierapi.Dependency
import org.apache.spark.SparkContext
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd}
import org.apache.spark.sql.SparkSession
import org.apache.spark.ui.ConsoleProgressBar

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

object AmmoniteSparkSessionBuilder {

  private[ammonitesparkinternals] def prettyDir(
    dir: String,
    home: String = sys.props("user.home")
  ): String = {
    val home0 = home.stripSuffix(File.separator)
    if (home0.nonEmpty && dir == home0)
      "~"
    else if (home0.nonEmpty && dir.startsWith(home0 + File.separator))
      "~" + dir.stripPrefix(home0)
    else
      dir
  }

  /** Escapes `s`, so that it can be put in HTML text or attribute values */
  private[sql] def htmlEscape(s: String): String =
    s.replace("&", "&amp;")
      .replace("<", "&lt;")
      .replace(">", "&gt;")
      .replace("\"", "&quot;")
      .replace("'", "&#39;")

  /** The value of an environment variable, if it's set and not empty */
  private def envVar(name: String): Option[String] =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty)

  /** Parses the content of a Spark configuration file, like spark-defaults.conf
    *
    * Like Spark does, this reads it as a Java properties file, so that keys and values can be
    * separated by whitespace, '=', or ':'.
    */
  private[ammonitesparkinternals] def parseConf(content: String): Seq[(String, String)] = {
    val props = new java.util.Properties
    props.load(new java.io.StringReader(content))
    props
      .stringPropertyNames()
      .asScala
      .toVector
      .sorted
      .map(k => k -> props.getProperty(k).trim)
  }

  private def confEnvVars: Seq[String] = {

    val sparkBinaryVersion =
      org.apache.spark.SPARK_VERSION
        .split('.')
        .take(2)
        .mkString(".")

    Seq(
      "SPARK_CONF_DEFAULTS",
      s"SPARK_CONF_DEFAULTS_${sparkBinaryVersion.filter(_ != '.')}"
    )
  }

  def shouldPassToSpark(classpathEntry: URL): Boolean = {
    val isJarFile = classpathEntry.getProtocol == "file" &&
      classpathEntry.getPath.endsWith(".jar") &&
      !classpathEntry.getPath.endsWith("-sources.jar")
    // Should be useful in almond, if one generates a launcher for it with the --standalone or --hybrid
    // options (to embed the dependencies in the launcher).
    // Since https://github.com/coursier/coursier/pull/1024 in coursier, these embedded dependencies should have URLs
    // like jar:file:/…, with possible multiple '!/' in them. These are copied to temporary files
    // by localJar before being passed to Spark.
    val isJarInJar = classpathEntry.getProtocol == "jar" &&
      classpathEntry.getFile.endsWith(".jar!/") &&
      !classpathEntry.getPath.endsWith("-sources.jar!/")
    isJarFile || isJarInJar
  }

  /** The file name of the JAR `uri` points at, for file:… URIs or jar:…!/ ones */
  private[ammonitesparkinternals] def jarFileName(uri: URI): String = {
    val s = uri.toString.stripSuffix("!/")
    s.substring(s.lastIndexOf('/') + 1)
  }

  private[ammonitesparkinternals] def isSourcesJar(uri: URI): Boolean =
    jarFileName(uri).endsWith("-sources.jar")

  private val scalaJarPrefixes = Seq("scala-library-", "scala-reflect-", "scala-compiler-")

  /** The Scala JAR prefix ("scala-library-", …) of a JAR file name, if it's a Scala (non-sources)
    * JAR
    */
  private[ammonitesparkinternals] def scalaJarPrefix(fileName: String): Option[String] =
    if (fileName.endsWith(".jar") && !fileName.endsWith("-sources.jar"))
      scalaJarPrefixes.find(fileName.startsWith)
    else
      None

  private val extractedJarsLock = new Object
  private val extractedJars     = new scala.collection.mutable.HashMap[URI, URI]
  private var extractedJarsDir0 = Option.empty[Path]

  private def deleteRecursively(path: Path): Unit = {
    val stream = Files.walk(path)
    val paths =
      try stream.iterator().asScala.toVector
      finally stream.close()
    // Children come after their parents in Files.walk, so delete in reverse order
    for (p <- paths.reverseIterator)
      Files.deleteIfExists(p)
  }

  private def extractedJarsDir(): Path =
    extractedJarsDir0.getOrElse {
      val dir = Files.createTempDirectory("ammonite-spark-jars-")
      Runtime.getRuntime.addShutdownHook(
        new Thread("ammonite-spark-jars-cleanup") {
          override def run(): Unit =
            try deleteRecursively(dir)
            catch {
              case NonFatal(_) =>
            }
        }
      )
      extractedJarsDir0 = Some(dir)
      dir
    }

  private def decodeEntryName(raw: String): String =
    try new URI("entry:/" + raw).getPath.stripPrefix("/")
    catch {
      case _: java.net.URISyntaxException => raw
    }

  /** A URI pointing at a local file with the same content as the JAR `uri` points at
    *
    * Hadoop and Spark can't read jar:… URIs, like jar:file:/…/launcher.jar!/…/foo.jar!/, that point
    * at JARs embedded in other JARs. These are found in the class path of launchers generated by
    * coursier with --standalone or --hybrid (see
    * https://github.com/almond-sh/almond-spark/issues/118 and
    * https://github.com/almond-sh/almond-spark/issues/520). This copies such JARs to temporary
    * files (removed when the JVM exits), keeping their file names, and returns the URIs of the
    * latter. Other URIs are returned as is.
    *
    * @return
    *   `None` if `uri` can't be copied (a warning is printed in that case)
    */
  private[ammonitesparkinternals] def localJar(uri: URI): Option[URI] =
    if (uri.getScheme != "jar") Some(uri)
    else {
      // Typically file:/…/launcher.jar!/coursier/bootstrap/launcher/jars/foo.jar!/
      val parts = uri.getRawSchemeSpecificPart.split("!/", -1).toList.filter(_.nonEmpty)
      parts match {
        case Nil => None
        case outer :: entries =>
          try {
            val outerUri = new URI(outer)
            if (entries.isEmpty)
              // jar:file:/…/foo.jar!/ points at foo.jar itself
              Some(outerUri)
            else
              extractedJarsLock.synchronized {
                extractedJars.get(uri) match {
                  case Some(extracted) => Some(extracted)
                  case None =>
                    val extracted =
                      extractNestedJar(Paths.get(outerUri), entries.map(decodeEntryName))
                    extractedJars(uri) = extracted
                    Some(extracted)
                }
              }
          }
          catch {
            case NonFatal(e) =>
              System.err.println(
                s"Warning: can't copy $uri to a local file, not passing it to Spark ($e)"
              )
              None
          }
      }
    }

  /** Where to write a temporary JAR named `fileName`, derived from what `key` identifies
    *
    * This keeps the JAR file name, which Spark and YARN show, and which keepJars predicates or the
    * Scala JAR detection rely on. A sub-directory per key avoids clashes.
    */
  private def tempJarPath(key: String, fileName: String): Path = {
    val digest = java.security.MessageDigest.getInstance("SHA-1")
      .digest(key.getBytes(StandardCharsets.UTF_8))
    val subDir = digest.take(8).map(b => f"${b & 0xff}%02x").mkString
    extractedJarsDir().resolve(subDir).resolve(fileName)
  }

  /** Writes `dest` via `write`, so that `dest` either doesn't exist or is complete */
  private def writeAtomically(dest: Path)(write: Path => Unit): Unit = {
    Files.createDirectories(dest.getParent)
    val tmp = dest.resolveSibling(dest.getFileName.toString + ".part")
    write(tmp)
    Files.move(tmp, dest, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
  }

  // Where launchers generated by coursier with --standalone or --hybrid put the JARs they embed
  private val embeddedJarsPrefix = "coursier/bootstrap/launcher/jars/"

  private def isEmbeddedJar(entryName: String): Boolean =
    entryName.startsWith(embeddedJarsPrefix) && entryName.endsWith(".jar")

  private val lightweightJars = new scala.collection.mutable.HashMap[URI, URI]

  /** A URI pointing at a copy of the JAR `uri` points at, without the JARs embedded in it by
    * coursier, if it has any
    *
    * Launchers generated by coursier with --hybrid have the classes of their first class loader
    * (the almond API, Scala, Ammonite, …) at their root, and embed the JARs of the other class
    * loaders (the kernel internals) under coursier/bootstrap/launcher/jars/. Executors only need
    * the former. Rather than sending the whole launcher (~100 MB for almond) to Spark, this writes
    * a copy of it without the embedded JARs (nor the shell preamble) to a temporary file (removed
    * when the JVM exits), keeping its file name, and returns the URI of the latter. Other URIs are
    * returned as is, like `uri` if the copy fails (a warning is printed in that case).
    */
  private[ammonitesparkinternals] def withoutEmbeddedJars(uri: URI): URI =
    // Not checking for a .jar extension: when users run a launcher directly, its preamble runs
    // 'java -jar' on the launcher itself, whose name has none
    if (uri.getScheme != "file")
      uri
    else
      extractedJarsLock.synchronized {
        lightweightJars.getOrElseUpdate(
          uri,
          try {
            val path = Paths.get(uri)
            if (!Files.isRegularFile(path)) uri
            else {
              val zipFile = new java.util.zip.ZipFile(path.toFile)
              try {
                val hasEmbeddedJars =
                  zipFile.entries().asScala.exists(e => isEmbeddedJar(e.getName))
                if (hasEmbeddedJars) {
                  val dest = tempJarPath(
                    "without-embedded-jars:" + path.toAbsolutePath,
                    path.getFileName.toString
                  )
                  writeAtomically(dest) { tmp =>
                    val zos = new java.util.zip.ZipOutputStream(
                      new java.io.BufferedOutputStream(Files.newOutputStream(tmp), 1024 * 1024)
                    )
                    // Favouring speed: this runs when the session is created
                    zos.setLevel(java.util.zip.Deflater.BEST_SPEED)
                    try {
                      val buf  = new Array[Byte](64 * 1024)
                      val seen = new scala.collection.mutable.HashSet[String]
                      for {
                        entry <- zipFile.entries().asScala
                        if !isEmbeddedJar(entry.getName) && seen.add(entry.getName)
                      } {
                        val newEntry = new java.util.zip.ZipEntry(entry.getName)
                        newEntry.setTime(entry.getTime)
                        zos.putNextEntry(newEntry)
                        if (!entry.isDirectory) {
                          val is = zipFile.getInputStream(entry)
                          try
                            Iterator.continually(is.read(buf))
                              .takeWhile(_ >= 0)
                              .foreach(zos.write(buf, 0, _))
                          finally is.close()
                        }
                        zos.closeEntry()
                      }
                    }
                    finally zos.close()
                  }
                  dest.toUri
                }
                else
                  uri
              }
              finally zipFile.close()
            }
          }
          catch {
            case _: java.util.zip.ZipException =>
              // not a JAR
              uri
            case NonFatal(e) =>
              System.err.println(
                s"Warning: can't strip the JARs embedded in $uri, passing it as is to Spark ($e)"
              )
              uri
          }
        )
      }

  private def extractNestedJar(outer: java.nio.file.Path, entries: List[String]): URI = {
    val dest = tempJarPath(
      (outer.toAbsolutePath.toString +: entries).mkString("!/"),
      entries.last.split('/').last
    )
    val zipFile = new java.util.zip.ZipFile(outer.toFile)
    try {
      val firstEntry = Option(zipFile.getEntry(entries.head)).getOrElse {
        throw new java.io.FileNotFoundException(s"${entries.head} not found in $outer")
      }
      val stream = entries.tail.foldLeft[java.io.InputStream](zipFile.getInputStream(firstEntry)) {
        (is, name) =>
          val zis = new java.util.zip.ZipInputStream(is)
          Iterator.continually(zis.getNextEntry)
            .takeWhile(_ != null)
            .find(_.getName == name)
            .getOrElse(throw new java.io.FileNotFoundException(s"$name not found in $outer"))
          zis
      }
      writeAtomically(dest) { tmp =>
        Files.copy(stream, tmp, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
      }
    }
    finally zipFile.close()
    dest.toUri
  }

  // The JVM application class loader exposes the launch class path via its URLs up
  // to Java 8, but stopped being a URLClassLoader in Java 9+. The logic below walks
  // the class loaders the way class-path-inspector does, so that we can still gather
  // the base jars (e.g. the Ammonite / pprint jars the REPL closures need on the
  // executors) on recent JVMs.
  // Based on https://github.com/alexarchambault/class-path-inspector/blob/2f99036618e2b1e1939e557bf0f438b4978fccac/classpath/Inspector.scala

  private lazy val builtinClassLoaderClass =
    try Class.forName("jdk.internal.loader.BuiltinClassLoader")
    catch {
      case _: ClassNotFoundException => null
    }

  private lazy val isBuiltinClassLoader: ClassLoader => Boolean =
    if (builtinClassLoaderClass == null)
      _ => false
    else
      cl => builtinClassLoaderClass.isInstance(cl)

  private lazy val tryGetUrls: ClassLoader => Option[Array[URL]] = {

    // To work fine, this requires
    //   --add-opens java.base/jdk.internal.loader=ALL-UNNAMED

    // originally based on https://stackoverflow.com/questions/49557431/how-to-safely-access-the-urls-of-all-resource-files-in-the-classpath-in-java-9

    val clazz =
      try Class.forName("jdk.internal.loader.URLClassPath")
      catch {
        case _: ClassNotFoundException => null
      }

    val noop = (_: ClassLoader) => None

    if (builtinClassLoaderClass != null && clazz != null) {
      val ucpField =
        try {
          val f = builtinClassLoaderClass.getDeclaredField("ucp")
          f.setAccessible(true)
          f
        }
        catch {
          case _: NoSuchFieldException =>
            null
          case e: Exception
              if e.getClass.getName == "java.lang.reflect.InaccessibleObjectException" =>
            null
        }
      val getURLs =
        try {
          val m = clazz.getMethod("getURLs")
          m.setAccessible(true)
          m
        }
        catch {
          case _: NoSuchMethodException =>
            null
          case e: Exception
              if e.getClass.getName == "java.lang.reflect.InaccessibleObjectException" =>
            null
        }

      if (ucpField != null && getURLs != null)
        (cl: ClassLoader) =>
          // Returning None upon errors, so that callers fall back to java.class.path
          try Option(ucpField.get(cl)).map(getURLs.invoke(_).asInstanceOf[Array[URL]])
          catch {
            case _: IllegalAccessException                      => None
            case _: java.lang.reflect.InvocationTargetException => None
          }
      else
        noop
    }
    else
      noop
  }

  /** Adds a directory to the class path of the Ammonite session
    *
    * Goes through `cp(java.net.URL)`, whose signature is the same in Ammonite 3.0 and 3.1, unlike
    * `cp(os.Path)` in 3.0, that became `cp(java.nio.file.Path)` in 3.1.
    */
  private def addToClassPath(interpApi: InterpAPI, dir: String): Unit =
    interpApi.load.cp(absolutePath(dir).toUri.toURL)

  private def absolutePath(path: String): Path =
    Paths.get(path).toAbsolutePath.normalize

  private def jarsIn(dir: Path): Seq[Path] =
    if (Files.isDirectory(dir)) {
      val stream = Files.list(dir)
      try
        stream.iterator().asScala
          .filter(_.getFileName.toString.toLowerCase(java.util.Locale.ROOT).endsWith(".jar"))
          .toVector
          .sortBy(_.getFileName.toString)
      finally stream.close()
    }
    else Nil

  private[ammonitesparkinternals] def expandClassPathEntry(entry: String): Seq[Path] = {
    // The JVM expands "dir/*" class path entries (or "dir\*" on Windows) to the JARs of "dir",
    // and "*" to the JARs of the current directory.
    // We also accept "dir/*.jar", which means the same.
    val wildcardDirOpt =
      if (entry == "*" || entry == "*.jar") Some("")
      else
        Seq("/*", "/*.jar", File.separator + "*", File.separator + "*.jar")
          .distinct
          .collectFirst {
            case suffix if entry.endsWith(suffix) => entry.stripSuffix(suffix)
          }
    wildcardDirOpt match {
      case Some("")  => jarsIn(absolutePath(""))
      case Some(dir) => jarsIn(absolutePath(dir))
      case None =>
        val path = absolutePath(entry)
        if (Files.exists(path)) Seq(path)
        else Nil
    }
  }

  private def expandClassPath(input: String): Seq[Path] =
    input
      .split(File.pathSeparator)
      .toSeq
      .filter(_.nonEmpty)
      .flatMap(expandClassPathEntry)

  /** The class path of `cl` and of its parents, the class path of `cl` first */
  def classPathUrls(cl: ClassLoader): Seq[URL] =
    if (cl == null)
      Nil
    else {
      val urls: Seq[URL] = cl match {
        case ucl: java.net.URLClassLoader =>
          ucl.getURLs.toSeq
        case _ =>
          val viaBuiltinOpt =
            if (isBuiltinClassLoader(cl))
              tryGetUrls(cl).map(_.toSeq)
            else
              None
          viaBuiltinOpt
            .orElse {
              if (cl.getClass.getName == "jdk.internal.loader.ClassLoaders$AppClassLoader")
                Some {
                  expandClassPath(sys.props.getOrElse("java.class.path", ""))
                    .map(_.toUri.toURL)
                }
              else
                None
            }
            .getOrElse(Nil)
      }

      urls ++ classPathUrls(cl.getParent)
    }

  @deprecated("Use classPathUrls instead", "0.16.2")
  def classpath(cl: ClassLoader): Stream[java.net.URL] =
    classPathUrls(cl).toStream

  private lazy val javaDirs = {
    val l = Seq(sys.props("java.home")) ++
      sys.props.get("java.ext.dirs")
        .toSeq
        .flatMap(_.split(File.pathSeparator))
        .filter(_.nonEmpty) ++
      sys.props.get("java.endorsed.dirs")
        .toSeq
        .flatMap(_.split(File.pathSeparator))
        .filter(_.nonEmpty)
    l.map(_.stripSuffix(File.separator) + File.separator)
  }

  def isJdkJar(uri: URI): Boolean =
    uri.getScheme == "file" && {
      val path = new File(uri).getAbsolutePath
      javaDirs.exists(path.startsWith)
    }

  def trySetProgressBars(sc: SparkContext, value: Option[ConsoleProgressBar]): Boolean = {
    def attempt(methodName: String): Boolean =
      try {
        val method = classOf[org.apache.spark.SparkContext]
          .getDeclaredMethod(
            methodName,
            classOf[Option[Any]]
          )
        method.setAccessible(true)
        method.invoke(sc, value)
        true
      }
      catch {
        case _: NoSuchMethodException =>
          false
      }

    attempt("org$apache$spark$SparkContext$$_progressBar_$eq") || attempt("_progressBar_$eq")
  }

  def tryGetProgressBars(sc: SparkContext): Option[Option[ConsoleProgressBar]] = {
    def attempt(methodName: String): Option[Option[ConsoleProgressBar]] =
      try {
        val method = classOf[org.apache.spark.SparkContext].getDeclaredMethod(methodName)
        method.setAccessible(true)
        Some(method.invoke(sc).asInstanceOf[Option[ConsoleProgressBar]])
      }
      catch {
        case _: NoSuchMethodException =>
          None
      }

    attempt("org$apache$spark$SparkContext$$_progressBar").orElse(attempt("_progressBar"))
  }

  def forceProgressBars(sc: SparkContext): Boolean =
    sc.progressBar.nonEmpty || trySetProgressBars(sc, Some(new ConsoleProgressBar(sc)))

  def disableProgressBars(sc: SparkContext): Boolean =
    sc.progressBar.isEmpty || {
      val former = sc.progressBar
      val done   = trySetProgressBars(sc, None)
      // Stop the timer of the former progress bar, which keeps printing things otherwise
      if (done)
        former.foreach(_.stop())
      done
    }

  /** The class paths of the Ammonite class loaders at the bottom of the hierarchy of `cl` */
  def userAddedClassPathUrls(cl: ClassLoader): Seq[Seq[URL]] =
    cl match {
      case cl: URLClassLoader if cl.getClass.getName == "ammonite.runtime.SpecialClassLoader" =>
        cl.getURLs.toSeq +: userAddedClassPathUrls(cl.getParent)
      case _ =>
        Nil
    }

  @deprecated("Use userAddedClassPathUrls instead", "0.16.2")
  def userAddedClassPath(cl: ClassLoader): Stream[Seq[URL]] =
    userAddedClassPathUrls(cl).toStream

  /** The SparkSession that SparkSession.Builder#getOrCreate would return, if any */
  private[sql] def existingSession(): Option[SparkSession] =
    SparkSession.getActiveSession
      .filter(!_.sparkContext.isStopped)
      .orElse(SparkSession.getDefaultSession.filter(!_.sparkContext.isStopped))

  /** Resolves symbolic links in `uri` if it points at a local file
    *
    * So that two URIs pointing at the same file have the same normalized URI.
    */
  private def normalize(uri: URI): URI =
    if (uri.getScheme == "file") {
      val path = Paths.get(uri)
      if (Files.exists(path))
        path.toRealPath().toUri
      else
        uri
    }
    else
      uri

  private def jarKey(entry: String): String = {
    val uriOpt =
      try {
        val uri = new URI(entry)
        if (uri.getScheme == null) Some(Paths.get(entry).toAbsolutePath.toUri)
        else Some(uri)
      }
      catch {
        case _: Exception => None
      }
    uriOpt
      .flatMap { uri =>
        try Some(normalize(uri).toASCIIString)
        catch {
          case _: Exception => None
        }
      }
      .getOrElse(entry)
  }

  /** Merges JARs passed by users via `spark.jars` with those computed by ammonite-spark
    *
    * User-provided entries come first, as is. Computed JARs that point at a file already listed by
    * users are left out.
    */
  private[ammonitesparkinternals] def mergeJars(
    userJars: String,
    computedJars: Seq[URI]
  ): Seq[String] = {
    val userJars0 = userJars.split(',').toSeq.map(_.trim).filter(_.nonEmpty).distinct
    val seen      = scala.collection.mutable.HashSet[String]() ++ userJars0.map(jarKey)
    val computed  = computedJars.map(_.toASCIIString).filter(s => seen.add(jarKey(s)))
    userJars0 ++ computed
  }
}

class AmmoniteSparkSessionBuilder(implicit
  interpApi: InterpAPI,
  replApi: ReplAPI
) extends SparkSession.Builder {

  override def toString = "AmmoniteSparkSessionBuilder"

  import AmmoniteSparkSessionBuilder.normalize

  def printLine(line: String, htmlLine: String = null): Unit =
    println(line)

  private val options0: scala.collection.Map[String, String] = {

    def optionsField(cls: Class[_]): Option[java.lang.reflect.Field] =
      if (cls == null)
        None
      else
        cls.getDeclaredFields
          .find(f => f.getName == "options" || f.getName.endsWith("$$options"))
          .orElse(optionsField(cls.getSuperclass))

    def optionsViaReflection(): Option[scala.collection.mutable.Map[String, String]] =
      optionsField(classOf[SparkSession.Builder]).map { f =>
        f.setAccessible(true)
        f.get(this).asInstanceOf[scala.collection.mutable.Map[String, String]]
      }

    optionsViaReflection()
      .getOrElse {
        printLine(
          "Warning: can't read SparkSession Builder options (options field not found)",
          "Warning: can't read <code>SparkSession</code> <code>Builder</code> options (<code>options</code> field not found)"
        )
        Map.empty[String, String]
      }
  }

  private def init(): Unit = {

    for {
      envVar <- AmmoniteSparkSessionBuilder.confEnvVars
      path   <- AmmoniteSparkSessionBuilder.envVar(envVar)
    } {
      printLine(
        s"Loading spark conf from ${AmmoniteSparkSessionBuilder.prettyDir(path)}",
        s"Loading spark conf from <code>${AmmoniteSparkSessionBuilder.htmlEscape(AmmoniteSparkSessionBuilder.prettyDir(path))}</code>"
      )
      loadConf(path)
    }

    config("spark.submit.deployMode", "client")

    for (master0 <- AmmoniteSparkSessionBuilder.envVar("SPARK_MASTER"))
      master(master0)
  }

  init()

  def loadConf(path: String, ignore: Set[String] = Set()): this.type = {

    val content = new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.UTF_8)

    // Same format as spark-defaults.conf
    val extraProps = AmmoniteSparkSessionBuilder.parseConf(content)

    for ((k, v) <- extraProps if !ignore(k))
      config(k, v)

    this
  }

  // At most one of these is true. The last call to progressBars or disableProgressBars wins.
  private var forceProgressBars0   = false
  private var disableProgressBars0 = false

  def progressBars(force: Boolean = true): this.type = {
    forceProgressBars0 = force
    if (force)
      disableProgressBars0 = false
    this
  }

  def disableProgressBars(disable: Boolean = true): this.type = {
    disableProgressBars0 = disable
    if (disable)
      forceProgressBars0 = false
    this
  }

  private var sendSparkYarnJars0 = true
  private var sendSparkJars0     = true
  private var ignoreJars0        = Set.empty[URI]
  private var sendSourceJars0    = false
  private var keepJars0          = Seq.empty[URI => Boolean]

  def sendSparkYarnJars(force: Boolean = true): this.type = {
    sendSparkYarnJars0 = force
    this
  }

  def sendSparkJars(force: Boolean = true): this.type = {
    sendSparkJars0 = force
    this
  }

  def ignoreJars(ignore: Set[URI]): this.type = {
    ignoreJars0 = ignoreJars0 ++ ignore
    this
  }

  def sendSourceJars(send: Boolean): this.type = {
    sendSourceJars0 = send
    this
  }

  def keepJars(keep: URI => Boolean): this.type = {
    keepJars0 = keepJars0 :+ keep
    this
  }

  var classServerOpt = Option.empty[AmmoniteClassServer]

  private def isYarn(): Boolean =
    options0.get("spark.master").exists(_.startsWith("yarn"))

  private def hiveSupport(): Boolean =
    options0.get("spark.sql.catalogImplementation").contains("hive")

  private def host(): String =
    options0.get("spark.driver.host")
      .orElse(AmmoniteSparkSessionBuilder.envVar("HOST"))
      .getOrElse(InetAddress.getLocalHost.getHostAddress)

  private def bindAddress(): String =
    options0.getOrElse("spark.driver.bindAddress", host())

  private def loadExtraDependencies(): Unit = {

    var deps = List.empty[(String, Dependency)]

    if (hiveSupport() && !SparkDependencies.sparkHiveFound())
      deps = ("spark-hive", SparkDependencies.sparkHiveDependency) :: deps

    if (!SparkDependencies.sparkExecutorClassLoaderFound())
      deps = ("spark-stubs", SparkDependencies.stubsDependency) :: deps

    if (isYarn() && !SparkDependencies.sparkYarnFound())
      deps = ("spark-yarn", SparkDependencies.sparkYarnDependency) :: deps

    if (isYarn() && !SparkDependencies.yarnAmIpFilterFound())
      deps = ("hadoop-yarn-server-web-proxy", SparkDependencies.yarnWebProxyDependency) :: deps

    if (deps.nonEmpty) {
      printLine(
        s"Loading ${deps.map(_._1).mkString(", ")}",
        s"Loading ${deps.map("<code>" + _._1 + "</code>").mkString(", ")}"
      )
      interpApi.load.ivy(deps.map(_._2): _*)
    }
  }

  override def getOrCreate(): SparkSession =
    AmmoniteSparkSessionBuilder.existingSession() match {
      case Some(_) =>
        // Spark's getOrCreate returns the existing session in that case. Don't start
        // another class server, or register hooks and listeners a second time.
        printLine("Using already created SparkSession")
        super.getOrCreate()
      case None =>
        createSession()
    }

  private def createSession(): SparkSession = {

    loadExtraDependencies()

    val (sessionJars, cp) = Option(replApi) match {
      case None =>
        def firstNonSpecialClassLoader(cl: ClassLoader): Option[ClassLoader] =
          if (cl == null)
            None
          else if (cl.getClass.getName == "ammonite.runtime.SpecialClassLoader")
            firstNonSpecialClassLoader(cl.getParent)
          else
            Some(cl)

        val cl = Thread.currentThread().getContextClassLoader

        val sessionJars0 = AmmoniteSparkSessionBuilder.userAddedClassPathUrls(cl).flatten
          .filter(AmmoniteSparkSessionBuilder.shouldPassToSpark)
          .map(_.toURI)

        val firstNonSpecialClassLoader0 = firstNonSpecialClassLoader(cl).getOrElse {
          sys.error(s"No base class loader found in the hierarchy of $cl")
        }
        val cp = AmmoniteSparkSessionBuilder.classPathUrls(firstNonSpecialClassLoader0)

        (sessionJars0, cp)

      case Some(replApi0) =>
        val sessionJars0 = replApi0
          .sess
          .frames
          .flatMap(_.classpath)
          .filter(AmmoniteSparkSessionBuilder.shouldPassToSpark)
          .map(_.toURI)

        val cp = AmmoniteSparkSessionBuilder.classPathUrls(
          replApi0
            .sess
            .frames
            .last
            .classloader
            .getParent
        )

        (sessionJars0, cp)
    }

    val baseJars = cp
      .map(_.toURI)
      // assuming the JDK on the YARN machines already have those
      .filter(u => !AmmoniteSparkSessionBuilder.isJdkJar(u))
      .toVector

    val jars = (baseJars ++ sessionJars).distinct

    val (sparkJars, sparkDistClassPath) = AmmoniteSparkSessionBuilder.envVar("SPARK_HOME") match {
      case None =>
        printLine("Getting spark JARs")
        val sparkJars0 =
          SparkDependencies.sparkJars(interpApi.repositories(), interpApi.resolutionHooks, Nil)
        (sparkJars0, Nil)
      case Some(sparkHome) =>
        // Use the Scala JARs already loaded in Ammonite, rather than those of the Spark
        // distribution, when they're on the class path as separate JARs. With launchers
        // generated by coursier with --hybrid, they're merged in the launcher JAR itself.
        // We keep those of the Spark distribution in that case, so that the YARN
        // containers get a Scala library.
        val fromBaseCp = jars
          .filter(uri =>
            AmmoniteSparkSessionBuilder.scalaJarPrefix(
              AmmoniteSparkSessionBuilder.jarFileName(uri)
            ).nonEmpty
          )
          .flatMap(uri => AmmoniteSparkSessionBuilder.localJar(uri).toSeq)
        val fromBaseCpPrefixes = fromBaseCp
          .flatMap { uri =>
            AmmoniteSparkSessionBuilder.scalaJarPrefix(AmmoniteSparkSessionBuilder.jarFileName(uri))
          }
          .toSet
        val fromSparkDistrib = {
          val stream = Files.list(Paths.get(sparkHome).resolve("jars"))
          try stream.iterator().asScala.toVector
          finally stream.close()
        }
          .filter { p =>
            AmmoniteSparkSessionBuilder.scalaJarPrefix(p.getFileName.toString)
              .forall(!fromBaseCpPrefixes(_))
          }
          .map(_.toAbsolutePath.toUri)

        val sparkDistClassPath = AmmoniteSparkSessionBuilder.envVar("SPARK_DIST_CLASSPATH")
          .toList
          .flatMap(ClassPathUtil.classPath(_))

        (fromBaseCp ++ fromSparkDistrib, sparkDistClassPath)
    }

    // Respect spark.yarn.jars if users set it themselves
    if (sendSparkYarnJars0 && isYarn() && !options0.contains("spark.yarn.jars"))
      config("spark.yarn.jars", sparkJars.map(_.toASCIIString).mkString(","))

    lazy val sparkJarFileSet =
      (sparkJars.iterator ++ sparkDistClassPath.map(_.toUri).iterator ++ ignoreJars0.iterator)
        .map(normalize)
        .toSet

    def toBeSent(jars: Seq[URI]): Seq[URI] = {
      def isSparkJar(uri: URI) = sparkJarFileSet.contains(normalize(uri))
      val jars0 =
        if (sendSourceJars0) jars
        else jars.filter(uri => !AmmoniteSparkSessionBuilder.isSourcesJar(uri))
      // Checking isSparkJar both before and after copying JARs embedded in other JARs
      // to local files, and stripping the JARs embedded in launchers, so that ignoreJars
      // can be passed either URI
      val nonSparkJars = jars0
        .filter(!isSparkJar(_))
        .flatMap(uri => AmmoniteSparkSessionBuilder.localJar(uri).toSeq)
        .map(AmmoniteSparkSessionBuilder.withoutEmbeddedJars)
        .filter(!isSparkJar(_))
        .distinct
      keepJars0.foldLeft(nonSparkJars)(_.filter(_))
    }

    if (sendSparkJars0) {
      // Don't discard JARs that users passed themselves via spark.jars, append ours to them
      // (see https://github.com/almond-sh/almond-spark/issues/149)
      val userJars = options0.get("spark.jars")
        .orElse(sys.props.get("spark.jars"))
        .getOrElse("")
      val allJars = AmmoniteSparkSessionBuilder.mergeJars(userJars, toBeSent(jars))
      config("spark.jars", allJars.mkString(","))
    }

    val session =
      try {
        if (interpApi != null)
          interpApi._compilerManager.outputDir match {
            case None =>
              if (replApi != null) {
                val classServer = new AmmoniteClassServer(
                  host(),
                  bindAddress(),
                  // 0 lets the server pick an available port itself
                  options0.get("spark.repl.class.port").fold(0)(_.toInt),
                  replApi.sess.frames
                )
                classServerOpt = Some(classServer)

                config("spark.repl.class.uri", classServer.uri.toString)

                System.err.println(
                  "Warning: Ammonite output directory not specified upon launch. " +
                    "Relying on the spark.repl.class.uri property, which might have issues in tight network environments."
                )
              }

            case Some(outputDir) =>
              config("spark.repl.class.outputDir", outputDir.toAbsolutePath.toString)
          }

        if (!options0.contains("spark.ui.port"))
          config("spark.ui.port", AmmoniteClassServer.availablePortFrom(4040).toString)

        if (isYarn() && !options0.contains("spark.yarn.queue"))
          for (queue <- AmmoniteSparkSessionBuilder.envVar("SPARK_YARN_QUEUE"))
            config("spark.yarn.queue", queue)

        def coreSiteFound =
          Thread.currentThread().getContextClassLoader.getResource("core-site.xml") != null

        def hiveSiteFound =
          Thread.currentThread().getContextClassLoader.getResource("hive-site.xml") != null

        if (isYarn() && !coreSiteFound) {

          val hadoopConfDirOpt = AmmoniteSparkSessionBuilder.envVar("HADOOP_CONF_DIR")
            .orElse(AmmoniteSparkSessionBuilder.envVar("YARN_CONF_DIR"))
            .orElse(Some(new File("/etc/hadoop/conf")).filter(_.isDirectory).map(_.getAbsolutePath))

          hadoopConfDirOpt match {
            case None =>
              printLine(
                "Warning: core-site.xml not found in the classpath, and no hadoop conf found via HADOOP_CONF_DIR, " +
                  "YARN_CONF_DIR, or at /etc/hadoop/conf",
                "Warning: <code>core-site.xml</code> not found in the classpath, and no hadoop conf found via <code>HADOOP_CONF_DIR</code>, " +
                  "<code>YARN_CONF_DIR</code>, or at <code>/etc/hadoop/conf</code>"
              )
            case Some(dir) =>
              printLine(
                s"Adding Hadoop conf dir ${AmmoniteSparkSessionBuilder.prettyDir(dir)} to classpath",
                s"Adding Hadoop conf dir <code>${AmmoniteSparkSessionBuilder.htmlEscape(AmmoniteSparkSessionBuilder.prettyDir(dir))}</code> to classpath"
              )
              AmmoniteSparkSessionBuilder.addToClassPath(interpApi, dir)
          }
        }

        if (hiveSupport() && !hiveSiteFound) {

          val hiveConfDirOpt = AmmoniteSparkSessionBuilder.envVar("HIVE_CONF_DIR")

          hiveConfDirOpt match {
            case None =>
              printLine(
                "Warning: hive-site.xml not found in the classpath, and no Hive conf found via HIVE_CONF_DIR",
                "Warning: <code>hive-site.xml</code> not found in the classpath, and no Hive conf found via <code>HIVE_CONF_DIR</code>"
              )
            case Some(dir) =>
              printLine(
                s"Adding Hive conf dir ${AmmoniteSparkSessionBuilder.prettyDir(dir)} to classpath",
                s"Adding Hive conf dir <code>${AmmoniteSparkSessionBuilder.htmlEscape(AmmoniteSparkSessionBuilder.prettyDir(dir))}</code> to classpath"
              )
              AmmoniteSparkSessionBuilder.addToClassPath(interpApi, dir)
          }
        }

        if (disableProgressBars0)
          config("spark.ui.showConsoleProgress", false)

        printLine("Creating SparkSession")
        super.getOrCreate()
      }
      catch {
        case NonFatal(e) =>
          // Don't leak the class server if anything goes wrong
          for (s <- classServerOpt) {
            s.stop()
            classServerOpt = None
          }
          throw e
      }

    if (interpApi != null) {
      interpApi.beforeExitHooks += { v =>
        if (!session.sparkContext.isStopped)
          session.sparkContext.stop()
        v
      }

      // Interrupting the code being run (Ctrl-C in the Ammonite REPL, interrupting a cell in
      // Almond) stops the thread that waits for the Spark jobs it started, but not the jobs
      // themselves. Like spark-shell upon Ctrl-C, we cancel them.
      // There's only one SparkContext per JVM: if a hook was added for a former session, we
      // replace it.
      val postInterruptHookName = "ammonite-spark-cancel-jobs"
      interpApi.removePostInterruptHook(postInterruptHookName)
      interpApi.addPostInterruptHook(
        postInterruptHookName,
        { () =>
          val sc = session.sparkContext
          if (!sc.isStopped && sc.statusTracker.getActiveJobIds().nonEmpty)
            sc.cancelAllJobs()
        }
      )
    }

    session.sparkContext.addSparkListener(
      new SparkListener {
        override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd) =
          for (s <- classServerOpt) {
            s.stop()
            classServerOpt = None
          }
      }
    )

    if (forceProgressBars0)
      AmmoniteSparkSessionBuilder.forceProgressBars(session.sparkContext)
    if (disableProgressBars0)
      AmmoniteSparkSessionBuilder.disableProgressBars(session.sparkContext)

    // Send JARs added later on in the session (via //> using dep, interp.load.cp, …) to Spark
    if (sendSparkJars0)
      for (api <- Option(replApi))
        api.sess.frames.head.addHook {
          new ammonite.util.Frame.Hook {
            def addClasspath(additional: Seq[URL]): Unit =
              if (!session.sparkContext.isStopped) {
                val toBeSent0 = toBeSent(
                  additional
                    // directories and such can't be passed to SparkContext#addJar
                    .filter(AmmoniteSparkSessionBuilder.shouldPassToSpark)
                    .map(_.toURI)
                )
                for (uri <- toBeSent0)
                  session.sparkContext.addJar(uri.toASCIIString)
              }
          }
        }

    session
  }
}
