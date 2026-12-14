package org.apache.spark.sql.almondinternals

import almond.interpreter.api.{DisplayData, OutputHandler}

import scala.collection.mutable.ListBuffer

import utest._

object ProgressTests extends TestSuite {

  private final class RecordingOutputHandler extends OutputHandler {
    val displayed                               = new ListBuffer[DisplayData]
    def stdout(s: String): Unit                 = ()
    def stderr(s: String): Unit                 = ()
    def display(displayData: DisplayData): Unit = synchronized(displayed += displayData)
    def updateDisplay(displayData: DisplayData): Unit =
      synchronized(displayed += displayData)
    def addPayload(payload: String): Unit            = ()
    def clearOutput(waitForNewOutput: Boolean): Unit = ()
    def canOutput(): Boolean                         = true
    def messageIdOpt: Option[String]                 = None
    def lastHtml: String =
      synchronized(displayed.last.detailedData(DisplayData.ContentType.html).asString.get)
  }

  val tests = Tests {

    test("failed tasks and done stages") {
      implicit val publish: RecordingOutputHandler = new RecordingOutputHandler
      val elem = new StageElem(
        0,
        numTasks = 2,
        keep = true,
        name = "count at cmd0.sc:1",
        details = "",
        useBars = false
      )
      elem.init("", sendInitCode = false)

      elem.taskStart()
      elem.taskStart()
      elem.taskFailed()
      elem.update()
      assert(publish.lastHtml.contains("(0% of 2 tasks, 1 on-going)"))

      elem.taskStart()
      elem.taskDone()
      elem.taskDone()
      // speculative task, whose success might be counted too
      elem.taskDone()
      elem.update()
      assert(publish.lastHtml.contains("(100% of 2 tasks)"))

      elem.stageDone()
      elem.update()
      assert(publish.lastHtml.contains("(done)"))
    }
  }
}
