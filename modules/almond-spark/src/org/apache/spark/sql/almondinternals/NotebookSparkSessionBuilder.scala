package org.apache.spark.sql.almondinternals

import java.io.File
import java.lang.{Boolean => JBoolean}

import almond.api.JupyterApi
import almond.interpreter.api.{CommHandler, OutputHandler}
import almond.display.Display.html
import ammonite.interp.api.InterpAPI
import ammonite.repl.api.ReplAPI
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.ammonitesparkinternals.AmmoniteSparkSessionBuilder

import scala.util.Try
import scala.util.control.NonFatal

class NotebookSparkSessionBuilder(implicit
  interpApi: InterpAPI,
  replApi: ReplAPI,
  publish: OutputHandler,
  commHandler: CommHandler,
  jupyterApi: JupyterApi
) extends AmmoniteSparkSessionBuilder {

  override def toString = "NotebookSparkSessionBuilder"

  override def printLine(line: String, htmlLine: String = null): Unit =
    if (htmlLine == null)
      publish.html(AmmoniteSparkSessionBuilder.htmlEscape(line) + System.lineSeparator())
    else
      publish.html(htmlLine)

  disableProgressBars(true)

  private var progress0 = true
  private var keep0     = false
  private var useBars0  = true

  private var logsInDeveloperConsoleOpt = Option.empty[Boolean]
  private var logsInKernelOutputOpt     = Option.empty[Boolean]

  private def defaultLogsInKernelOutput() =
    Option(System.getenv("ALMOND_SPARK_LOGS_IN_KERNEL_OUTPUT"))
      .exists(v => v == "1" || v == "true")

  /** Configures the progress of Spark stages shown in cell outputs
    *
    * @param enable
    *   whether to show the progress of Spark stages
    * @param keep
    *   whether to keep it once stages are done (it's wiped a few seconds after they complete
    *   otherwise)
    * @param useBars
    *   whether to show progress bars, or only text with the percentage of completed tasks
    */
  def progress(
    enable: Boolean = true,
    keep: Boolean = false,
    useBars: Boolean = true
  ): this.type = {
    progress0 = enable
    keep0 = keep
    useBars0 = useBars
    this
  }

  def logsInDeveloperConsole(enable: JBoolean = null): this.type = {
    logsInDeveloperConsoleOpt = Option[JBoolean](enable).map[Boolean](x => x)
    this
  }

  def logsInKernelOutput(enable: JBoolean = null): this.type = {
    logsInKernelOutputOpt = Option[JBoolean](enable).map[Boolean](x => x)
    this
  }

  override def getOrCreate(): SparkSession =
    if (AmmoniteSparkSessionBuilder.existingSession().nonEmpty)
      // Spark's getOrCreate returns the existing session in that case. Don't send logs
      // or register listeners a second time.
      super.getOrCreate()
    else
      createNotebookSession()

  private def createNotebookSession(): SparkSession = {

    lazy val defaultLogFileOpt = NotebookSparkSessionBuilder.logFile(classOf[SparkSession])

    val logFileOpt = logsInDeveloperConsoleOpt match {
      case Some(false) =>
        None
      case Some(true) =>
        val fileOpt = defaultLogFileOpt
        if (fileOpt.isEmpty)
          Console.err.println(
            "Warning: cannot determine log file, logs won't be sent to developer console."
          )
        fileOpt
      case None =>
        defaultLogFileOpt
    }

    var sendLogOpt          = Option.empty[SendLog]
    var sendLogToConsoleOpt = Option.empty[SendLogToConsole]

    try {
      sendLogOpt = logFileOpt.map { f =>
        SendLog.start(f)
      }

      if (logsInKernelOutputOpt.contains(true) && defaultLogFileOpt.isEmpty)
        Console.err.println(
          "Warning: cannot determine log file, logs won't be sent to the kernel console."
        )
      if (logsInKernelOutputOpt.getOrElse(defaultLogsInKernelOutput()))
        sendLogToConsoleOpt = defaultLogFileOpt.map { f =>
          SendLogToConsole.start(f)
        }

      val session = super.getOrCreate()

      val conf = session.sparkContext.getConf
      val reverseProxyUrlOpt = conf.getOption("spark.ui.reverseProxyUrl")
        .filter(_ => conf.getBoolean("spark.ui.reverseProxy", defaultValue = false))
      val uiUrlOpt = reverseProxyUrlOpt
        .map { reverseProxyUrl =>
          val appId = session.sparkContext.applicationId
          s"${reverseProxyUrl.stripSuffix("/")}/proxy/$appId"
        }
        .orElse(session.sparkContext.uiWebUrl)
      for (url <- uiUrlOpt) {
        val url0 = AmmoniteSparkSessionBuilder.htmlEscape(url)
        html(s"""<a target="_blank" rel="noopener noreferrer" href="$url0">Spark UI</a>""")
      }

      if (progress0)
        session.sparkContext.addSparkListener(
          new ProgressSparkListener(session, keep0, progress0, useBars0)
        )

      session.sparkContext.addSparkListener(
        new SparkListener {
          override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd) = {
            sendLogOpt.foreach(_.stop())
            sendLogToConsoleOpt.foreach(_.stop())
          }
        }
      )

      session
    }
    catch {
      case NonFatal(e) =>
        sendLogOpt.foreach(_.stop())
        sendLogToConsoleOpt.foreach(_.stop())
        throw e
    }
  }

}

object NotebookSparkSessionBuilder {

  /** Whether the current Spark version relies on log4j 1.x (rather than log4j 2)
    *
    * Spark switched from log4j 1.x to log4j 2 in Spark 3.3.
    */
  private def usesLog4j1: Boolean = {
    val majorMinor = org.apache.spark.SPARK_VERSION
      .split('.')
      .take(2)
      .map(s => Try(s.takeWhile(_.isDigit).toInt).getOrElse(0))
    majorMinor match {
      case Array(major, minor) => major < 3 || (major == 3 && minor < 3)
      case Array(major)        => major < 3
      case _                   => false
    }
  }

  /** Finds the file Spark logs are written to, if any */
  private[almondinternals] def logFile(clazz: Class[_]): Option[File] = {
    def attempt(f: Class[_] => Option[File]): Option[File] =
      try f(clazz)
      catch {
        // NoClassDefFoundError and the like, if the expected log4j version isn't around
        case _: LinkageError => None
        case NonFatal(_)     => None
      }
    val log4j1: Class[_] => Option[File] = Log4jFile.logFile(_)
    val log4j2: Class[_] => Option[File] = Log4j2File.logFile(_)
    // Users can bring their own log4j version, so try the other one too if needed
    val (first, second) = if (usesLog4j1) (log4j1, log4j2) else (log4j2, log4j1)
    attempt(first).orElse(attempt(second))
  }
}
