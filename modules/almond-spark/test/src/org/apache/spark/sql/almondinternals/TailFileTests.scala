package org.apache.spark.sql.almondinternals

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.collection.JavaConverters._
import scala.concurrent.duration.DurationInt

import utest._

object TailFileTests extends TestSuite {
  val tests = Tests {

    test("read existing and appended lines") {
      val f = Files.createTempFile("almond-spark-tail", ".log")
      try {
        Files.write(f, "a\nb\n".getBytes(StandardCharsets.UTF_8))

        val received     = new ConcurrentLinkedQueue[String]
        val gotAll       = new CountDownLatch(1)
        @volatile var go = true

        val thread = new Thread {
          override def run(): Unit =
            TailFile(f.toFile, () => go, 10.millis, lineBufferSize = 1) { lines =>
              received.addAll(lines.asJava)
              if (received.size >= 4)
                gotAll.countDown()
            }
        }
        thread.start()

        Files.write(
          f,
          "c\nd\n".getBytes(StandardCharsets.UTF_8),
          StandardOpenOption.APPEND
        )

        assert(gotAll.await(10L, TimeUnit.SECONDS))
        go = false
        thread.join(10000L)
        assert(!thread.isAlive)
        assert(received.asScala.toList == List("a", "b", "c", "d"))
      }
      finally Files.deleteIfExists(f)
    }

    test("batches, partial lines, rotation and truncation") {
      val dir = Files.createTempDirectory("almond-spark-tail")
      val f   = dir.resolve("spark.log")
      try {
        Files.write(f, "a\nb\nc\nd\ne".getBytes(StandardCharsets.UTF_8))

        val batches      = new ConcurrentLinkedQueue[List[String]]
        @volatile var go = true

        def received() = batches.asScala.toList.flatten

        def waitFor(cond: => Boolean): Unit = {
          val deadline = System.currentTimeMillis() + 10000L
          while (!cond && System.currentTimeMillis() < deadline)
            Thread.sleep(10L)
          assert(cond)
        }

        val thread = new Thread {
          override def run(): Unit =
            try
              TailFile(f.toFile, () => go, 10.millis, lineBufferSize = 2) { lines =>
                batches.add(lines)
              }
            catch {
              case _: InterruptedException =>
            }
        }
        thread.setDaemon(true)
        thread.start()

        waitFor(received() == List("a", "b", "c", "d"))
        // "e" isn't followed by a new line yet, so it's not sent
        assert(batches.asScala.forall(_.length <= 2))

        Files.write(f, "f\n".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND)
        waitFor(received() == List("a", "b", "c", "d", "ef"))

        // rotation, like log4j rolling appenders do
        Files.move(f, dir.resolve("spark.log.1"))
        Files.write(f, "g\n".getBytes(StandardCharsets.UTF_8))
        waitFor(received() == List("a", "b", "c", "d", "ef", "g"))

        // truncation
        Files.write(f, Array.emptyByteArray, StandardOpenOption.TRUNCATE_EXISTING)
        Thread.sleep(100L)
        Files.write(f, "h\n".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND)
        waitFor(received() == List("a", "b", "c", "d", "ef", "g", "h"))

        go = false
        thread.join(10000L)
        assert(!thread.isAlive)
      }
      finally {
        Files.deleteIfExists(f)
        Files.deleteIfExists(dir.resolve("spark.log.1"))
        Files.deleteIfExists(dir)
      }
    }
  }
}
