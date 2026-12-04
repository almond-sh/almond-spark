package org.apache.spark.sql.almondinternals

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{
  ConcurrentHashMap,
  ScheduledFuture,
  ScheduledThreadPoolExecutor,
  ThreadFactory,
  TimeUnit
}

import almond.interpreter.api.{CommHandler, OutputHandler}
import org.apache.spark.scheduler._
import org.apache.spark.sql.SparkSession

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

final class ProgressSparkListener(
  session: SparkSession,
  keep: Boolean,
  progress: Boolean,
  useBars: Boolean
)(implicit
  publish: OutputHandler,
  commHandler: CommHandler
) extends SparkListener {

  // keyed by stage id and stage attempt id
  private val elems = new ConcurrentHashMap[(Int, Int), StageElem]

  // The comm target that was used by the "kill" links of former progress bars isn't registered
  // any more, as these links aren't rendered any more. This field and commTargetName are kept to
  // pass something to StageElem#init.
  private val commTargetName = s"cancel-stage-${Id.generate()}"

  private var sentInitCode = false

  def newStageElem(stageId: Int, numTasks: Int, name: String, details: String): StageElem =
    elems.computeIfAbsent(
      (stageId, 0),
      _ => new StageElem(stageId, numTasks, keep, name, details, useBars)
    )

  def stageElem(stageId: Int): StageElem =
    stageElemOpt(stageId).orNull

  /** Latest attempt of a stage */
  private def stageElemOpt(stageId: Int): Option[StageElem] =
    elems.asScala.iterator.collect { case ((`stageId`, attempt), elem) => (attempt, elem) }
      .toVector
      .sortBy(_._1)
      .lastOption
      .map(_._2)

  private def stageElemOpt(stageId: Int, stageAttemptId: Int): Option[StageElem] =
    Option(elems.get((stageId, stageAttemptId)))

  private val updater = new ProgressBarUpdater()

  @volatile private var reportedError = false

  private def reportErrors(what: String)(f: => Unit): Unit =
    try f
    catch {
      case NonFatal(e) =>
        System.err.println(s"Error while handling Spark $what event: $e")
        if (!reportedError) {
          reportedError = true
          e.printStackTrace(System.err)
        }
    }

  override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit =
    if (progress)
      reportErrors("stage submitted") {
        val info    = stageSubmitted.stageInfo
        var created = false
        val elem = elems.computeIfAbsent(
          (info.stageId, info.attemptNumber()),
          _ => {
            created = true
            new StageElem(info.stageId, info.numTasks, keep, info.name, info.details, useBars)
          }
        )
        // Don't create several displays and polling loops for the same stage attempt
        if (created) {
          elem.init(commTargetName, !sentInitCode)
          sentInitCode = true

          updater.asyncPollUpdatesFor(elem)
        }
      }

  override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit =
    if (progress)
      reportErrors("stage completed") {
        // Its progress bar keeps a reference to the stage until it's done updating,
        // so we can forget about it here
        val info = stageCompleted.stageInfo
        for (elem <- Option(elems.remove((info.stageId, info.attemptNumber()))))
          elem.stageDone()
      }

  override def onTaskStart(taskStart: SparkListenerTaskStart): Unit =
    if (progress)
      reportErrors("task start") {
        stageElemOpt(taskStart.stageId, taskStart.stageAttemptId).foreach(_.taskStart())
      }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit =
    if (progress)
      reportErrors("task end") {
        for (elem <- stageElemOpt(taskEnd.stageId, taskEnd.stageAttemptId))
          taskEnd.reason match {
            case org.apache.spark.Success => elem.taskDone()
            // failed or killed (like speculative tasks), it'll be re-attempted if needed
            case _ => elem.taskFailed()
          }
      }

  override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit =
    updater.shutdown()

}

private[almondinternals] class ProgressBarUpdater(
  implicit publish: OutputHandler
) {
  private val threadFactory: ThreadFactory = {
    val threadNumber = new AtomicInteger(1)
    (r: Runnable) => {
      val threadNumber0 = threadNumber.getAndIncrement()
      val t             = new Thread(r, s"almond-spark-listener-update-$threadNumber0")
      t.setDaemon(true)
      t.setPriority(Thread.NORM_PRIORITY)
      t
    }
  }

  private val pool = {
    val executor = new ScheduledThreadPoolExecutor(5, threadFactory)
    executor.setKeepAliveTime(1L, TimeUnit.MINUTES)
    executor.allowCoreThreadTimeOut(true)
    executor
  }

  def asyncPollUpdatesFor(elem: StageElem): Unit = {
    val pollingRef    = new AtomicReference[ScheduledFuture[_]]
    val reportedError = new AtomicBoolean(false)
    val runnable: Runnable = () =>
      try {
        // Read whether the stage is done *before* updating, so that the stage being marked
        // as done while we update doesn't make us stop polling before rendering it as done
        val done = elem.stageDone0
        elem.update()
        if (done)
          // pollingRef can still be null if we run before scheduleAtFixedRate returned,
          // we'll cancel polling during the next run in that case
          Option(pollingRef.get()).foreach(_.cancel(false))
      }
      catch {
        case NonFatal(e) =>
          // keep polling, so that the stage can be shown as done later on
          if (reportedError.compareAndSet(false, true)) {
            System.err.println("Error while updating Spark stage progress")
            e.printStackTrace(System.err)
          }
      }
    pollingRef.set(pool.scheduleAtFixedRate(runnable, 0, 250, TimeUnit.MILLISECONDS))
  }

  def shutdown(): Unit =
    pool.shutdown()
}
