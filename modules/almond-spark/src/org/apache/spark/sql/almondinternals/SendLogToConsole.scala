package org.apache.spark.sql.almondinternals

import almond.api.JupyterApi

import java.io.{File, PrintStream}

import scala.concurrent.duration.{DurationInt, FiniteDuration}

final class SendLogToConsole(
  f: File,
  out: PrintStream,
  threadName: String = "send-log-console",
  lineBufferSize: Int = 10,
  delay: FiniteDuration = 2.seconds
) {

  @volatile private var keepReading = true

  val thread: Thread =
    new Thread(threadName) {
      override def run(): Unit = {

        try
          TailFile(f, () => keepReading, delay, lineBufferSize) { lines =>
            lines.foreach(out.println)
          }
        catch {
          case _: InterruptedException =>
          // normal exit
          case e: Throwable =>
            System.err.println(s"Thread $threadName crashed")
            e.printStackTrace(System.err)
        }
      }
    }

  thread.setDaemon(true)

  def start(): Unit = {
    assert(keepReading, "Already stopped")
    // Thread#isAlive is false once a thread terminated too, and threads can't be started twice
    if (thread.getState == Thread.State.NEW)
      synchronized {
        if (thread.getState == Thread.State.NEW)
          thread.start()
      }
  }

  def stop(): Unit = {
    keepReading = false
    thread.interrupt()
  }

}

object SendLogToConsole {

  def start(f: File)(implicit jupyterApi: JupyterApi): SendLogToConsole = {

    SendLog.createIfNeeded(f)

    val sendLog = new SendLogToConsole(f, jupyterApi.consoleErr)
    sendLog.start()
    sendLog
  }

}
