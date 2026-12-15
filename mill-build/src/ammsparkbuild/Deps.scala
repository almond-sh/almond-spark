package ammsparkbuild

import mill.scalalib.*

object Deps {
  // Since 3.1, Ammonite modules are cross-versioned against the Scala binary version
  // (ammonite-repl_2.13) rather than the full one (ammonite-repl_2.13.11)
  def ammonite         = mvn"sh.almond.ammonite::ammonite:${Versions.ammonite}"
  def ammoniteCompiler = mvn"sh.almond.ammonite::ammonite-compiler:${Versions.ammonite}"
  def ammoniteReplApi  = mvn"sh.almond.ammonite::ammonite-repl-api:${Versions.ammonite}"
  def ammoniteRepl     = mvn"sh.almond.ammonite::ammonite-repl:${Versions.ammonite}"

  /** All the modules of the Ammonite and Almond snapshots we get, including those we only depend on
    * transitively, pinned to the snapshot builds we use (see [[Snapshots]])
    */
  def snapshotModules =
    Seq(
      "ammonite",
      "ammonite-compiler",
      "ammonite-repl",
      "ammonite-repl-api",
      "ammonite-terminal",
      "ammonite-util"
    ).map(name => mvn"sh.almond.ammonite::$name:${Versions.ammonite}") ++
      Seq(
        mvn"sh.almond.ammonite::ammonite-debugger:${Versions.ammoniteDebugger}",
        mvn"sh.almond.ammonite::ammonite-directives:${Versions.ammoniteDirectives}",
        almondApi,
        scalaKernelApi
      )

  def classPathUtil = mvn"io.get-coursier::class-path-util:0.1.4"
  def jsoniterScalaCore =
    mvn"com.github.plokhotnyuk.jsoniter-scala::jsoniter-scala-core:${Versions.jsoniterScala}"
  def jsoniterScalaMacros =
    mvn"com.github.plokhotnyuk.jsoniter-scala::jsoniter-scala-macros:${Versions.jsoniterScala}"
  def log4j2       = mvn"org.apache.logging.log4j:log4j-core:2.17.2"
  def slf4jLog4j12 = mvn"org.slf4j:slf4j-log4j12:2.0.20"
  def log4jCore(version: String) =
    mvn"org.apache.logging.log4j:log4j-core:$version"
  def log4jSlf4jImpl(version: String) =
    mvn"org.apache.logging.log4j:log4j-slf4j-impl:$version"
  def log4jSlf4j2Impl(version: String) =
    mvn"org.apache.logging.log4j:log4j-slf4j2-impl:$version"
  def slf4jApi(version: String) = mvn"org.slf4j:slf4j-api:$version"
  def scalaKernelApi            = mvn"sh.almond::scala-kernel-api:${Versions.almond}"
  def almondApi                 = mvn"sh.almond::api:${Versions.almond}"
  // Compile-time only: users that want PySpark load ScalaPy themselves, typically along with
  // almond-scalapy or ammonite-scalapy
  def scalapy   = mvn"me.shadaj::scalapy-core:0.5.2"
  def scalatags = mvn"com.lihaoyi::scalatags:0.13.1"
  // The Spark Connect client ammonite-spark-connect is compiled against. Only the 3.5 line is
  // built for both Scala 2.12 and 2.13, and the types it exposes that Spark 4 moved
  // (Artifact, the session and builder classes) are all accessed reflectively.
  def sparkConnectClient =
    mvn"org.apache.spark::spark-connect-client-jvm:${Versions.sparkConnectClient}"
  def sparkConnectServer(sparkVersion: String) =
    mvn"org.apache.spark::spark-connect:$sparkVersion"
  def sparkSql(sv: String) = {
    val ver =
      if (sv.startsWith("2.12.")) "2.4.0"
      else "3.2.0"
    mvn"org.apache.spark::spark-sql:$ver"
  }
  def utest = mvn"com.lihaoyi::utest:0.9.5"

  // Compile-time only, provided by Ammonite at runtime (Ammonite 3.0.10 ships 0.11.5,
  // and 3.1.1 ships 0.11.10)
  def osLib = mvn"com.lihaoyi::os-lib:0.11.10"
}
