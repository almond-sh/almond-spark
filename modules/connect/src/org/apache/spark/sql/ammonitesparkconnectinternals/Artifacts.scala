package org.apache.spark.sql.ammonitesparkconnectinternals

import java.lang.reflect.{Constructor, Method}
import java.nio.file.{Path, Paths}

/** Builds Spark Connect class artifacts reflectively.
  *
  * `Artifact` is the one type of the Connect client API that actually moved between Spark lines -
  * `org.apache.spark.sql.connect.client.Artifact` in Spark 3.4 / 3.5,
  * `org.apache.spark.sql.Artifact` in Spark 4.x. ammonite-spark-connect is compiled against the 3.5
  * client and never mentions that type by name, so that the very same artifact links against both
  * lines.
  */
final class Artifacts(loader: ClassLoader) {

  private val artifactClass: Class[_] = {
    def load(names: List[String]): Class[_] =
      names match {
        case Nil =>
          throw new NoClassDefFoundError(
            "No Spark Connect Artifact class found (tried " +
              Artifacts.artifactClassNames.mkString(", ") +
              "). Is spark-connect-client-jvm loaded in the session?"
          )
        case name :: rest =>
          try Class.forName(name, false, loader)
          catch {
            case _: ClassNotFoundException => load(rest)
          }
      }
    load(Artifacts.artifactClassNames)
  }

  private val localDataClass: Class[_] =
    Class.forName(artifactClass.getName + "$LocalData", false, loader)

  private val inMemoryConstructor: Constructor[_] =
    Class.forName(artifactClass.getName + "$InMemory", false, loader)
      .getConstructor(classOf[Array[Byte]])

  private val newClassArtifactMethod: Method =
    artifactClass.getMethod("newClassArtifact", classOf[Path], localDataClass)

  /** The path a class artifact gets under the Connect server class directory
    *
    * Same computation as Spark's own `AmmoniteClassFinder`.
    */
  private def classPath(className: String): Path = {
    val parts    = className.split('.')
    val fileName = parts.last + ".class"
    if (parts.length == 1) Paths.get(fileName)
    else Paths.get(parts.head, parts.tail.init.toSeq :+ fileName: _*)
  }

  /** A class artifact for the class named `className`, whose byte code is `bytes` */
  def newClassArtifact(className: String, bytes: Array[Byte]): AnyRef =
    newClassArtifactMethod.invoke(
      null,
      classPath(className),
      inMemoryConstructor.newInstance(bytes).asInstanceOf[AnyRef]
    )
}

object Artifacts {
  private def artifactClassNames = List(
    // Spark 4.x
    "org.apache.spark.sql.Artifact",
    // Spark 3.4 / 3.5
    "org.apache.spark.sql.connect.client.Artifact"
  )
}
