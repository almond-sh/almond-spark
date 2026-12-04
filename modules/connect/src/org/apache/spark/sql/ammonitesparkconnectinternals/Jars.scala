package org.apache.spark.sql.ammonitesparkconnectinternals

import java.io.File
import java.net.{URI, URL}
import java.nio.file.{Files, Paths}

/** Class path utilities.
  *
  * Deliberately duplicated from `ammonitesparkinternals` in the core module rather than shared:
  * ammonite-spark-connect must never end up on the same class path as ammonite-spark, as the
  * Connect client and classic `spark-sql` both define `org.apache.spark.sql.SparkSession`.
  */
object Jars {

  def shouldPassToSpark(classpathEntry: URL): Boolean = {
    val isJarFile = classpathEntry.getProtocol == "file" &&
      classpathEntry.getPath.endsWith(".jar")
    // Should be useful in almond, if one generates a launcher for it with the --standalone option
    // (to embed the dependencies in the launcher). Since
    // https://github.com/coursier/coursier/pull/1024 in coursier, these embedded dependencies
    // should have URLs like jar:file:/…, with possible multiple '!/' in them.
    val isJarInJar = classpathEntry.getProtocol == "jar" &&
      classpathEntry.getFile.endsWith(".jar!/")
    isJarFile || isJarInJar
  }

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
    l.map(_.stripSuffix("/") + "/")
  }

  def isJdkJar(uri: URI): Boolean =
    uri.getScheme == "file" && {
      val path = new File(uri).getAbsolutePath
      javaDirs.exists(path.startsWith)
    }

  def isSourceJar(uri: URI): Boolean = {
    val s = uri.toASCIIString
    s.endsWith("-sources.jar") || s.endsWith("-sources.jar!/")
  }

  /** Resolves symbolic links in `uri` if it points at a local file
    *
    * So that two URIs pointing at the same file have the same normalized URI.
    */
  def normalize(uri: URI): URI =
    if (uri.getScheme == "file")
      try {
        val path = Paths.get(uri)
        if (Files.exists(path)) path.toRealPath().toUri
        else uri
      }
      catch {
        case _: IllegalArgumentException | _: java.io.IOException =>
          uri
      }
    else
      uri

  // The JVM application class loader exposes the launch class path via its URLs up to Java 8, but
  // stopped being a URLClassLoader in Java 9+. The logic below walks the class loaders the way
  // class-path-inspector does, so that we can still gather the base JARs (e.g. the Ammonite /
  // pprint JARs the REPL closures need on the Connect server) on recent JVMs.
  // Based on https://github.com/alexarchambault/class-path-inspector/blob/2f99036618e2b1e1939e557bf0f438b4978fccac/classpath/Inspector.scala

  private lazy val builtinClassLoaderClass =
    try Class.forName("jdk.internal.loader.BuiltinClassLoader")
    catch {
      case _: ClassNotFoundException => null
    }

  private lazy val isBuiltinClassLoader: ClassLoader => Boolean =
    if (builtinClassLoaderClass == null) _ => false
    else cl => builtinClassLoaderClass.isInstance(cl)

  private lazy val tryGetUrls: ClassLoader => Option[Array[URL]] = {

    // To work fine, this requires
    //   --add-opens java.base/jdk.internal.loader=ALL-UNNAMED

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
        try clazz.getMethod("getURLs")
        catch {
          case _: NoSuchMethodException => null
        }

      if (ucpField != null && getURLs != null)
        (cl: ClassLoader) =>
          Option(ucpField.get(cl)).map(getURLs.invoke(_).asInstanceOf[Array[URL]])
      else
        noop
    }
    else
      noop
  }

  private def expandClassPathEntry(entry: String): Seq[java.io.File] =
    if (entry.endsWith("/*")) {
      val dir = new File(entry.stripSuffix("/*"))
      Option(dir.listFiles()).toSeq.flatten
    }
    else if (entry.endsWith("/*.jar")) {
      val dir = new File(entry.stripSuffix("/*.jar"))
      Option(dir.listFiles()).toSeq.flatten.filter(_.getName.endsWith(".jar"))
    }
    else {
      val f = new File(entry)
      if (f.exists()) Seq(f)
      else Nil
    }

  private def expandClassPath(input: String): Seq[java.io.File] =
    input
      .split(File.pathSeparator)
      .toSeq
      .filter(_.nonEmpty)
      .flatMap(expandClassPathEntry)

  /** All the JARs a class loader and its parents can load classes from */
  def classPath(cl: ClassLoader): Vector[URL] =
    if (cl == null) Vector.empty
    else {
      val urls = cl match {
        case ucl: java.net.URLClassLoader =>
          ucl.getURLs.toVector
        case _ =>
          val viaBuiltinOpt =
            if (isBuiltinClassLoader(cl)) tryGetUrls(cl).map(_.toVector)
            else None
          viaBuiltinOpt
            .orElse {
              if (cl.getClass.getName == "jdk.internal.loader.ClassLoaders$AppClassLoader")
                Some {
                  expandClassPath(sys.props.getOrElse("java.class.path", ""))
                    .toVector
                    .map(_.getAbsoluteFile.toURI.toURL)
                }
              else
                None
            }
            .getOrElse(Vector.empty)
      }

      urls ++ classPath(cl.getParent)
    }
}
