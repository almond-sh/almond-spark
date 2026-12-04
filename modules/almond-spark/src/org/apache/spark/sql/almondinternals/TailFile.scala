package org.apache.spark.sql.almondinternals

import java.io.{BufferedInputStream, ByteArrayOutputStream, File, IOException, InputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.attribute.BasicFileAttributes

import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.FiniteDuration

private[almondinternals] object TailFile {

  /** Reads `f` like `tail -F` would, passing new lines to `onLines` by batches
    *
    * Lines are decoded as UTF-8. Only lines terminated by a new line are passed to `onLines`, so
    * that lines being written aren't split.
    *
    * If `f` gets rotated (replaced by a new file, like log4j rolling appenders do) or truncated,
    * the remaining content of the former file is read, then `f` is read again from its start.
    *
    * Returns once `keepReading` returns false. Throws [[InterruptedException]] if the current
    * thread is interrupted while waiting for new content.
    */
  def apply(
    f: File,
    keepReading: () => Boolean,
    delay: FiniteDuration,
    lineBufferSize: Int
  )(
    onLines: List[String] => Unit
  ): Unit = {

    def fileKey(): Option[AnyRef] =
      try Option(Files.readAttributes(f.toPath, classOf[BasicFileAttributes]).fileKey())
      catch {
        case _: IOException => None
      }

    var in: InputStream = new BufferedInputStream(Files.newInputStream(f.toPath))
    var key             = fileKey()
    var position        = 0L

    val partialLine = new ByteArrayOutputStream
    val lines       = new ListBuffer[String]

    def flushPartialLine(): Unit = {
      val bytes = partialLine.toByteArray
      partialLine.reset()
      val len =
        if (bytes.nonEmpty && bytes.last == '\r') bytes.length - 1
        else bytes.length
      lines += new String(bytes, 0, len, StandardCharsets.UTF_8)
    }

    def flushLines(): Unit =
      if (lines.nonEmpty) {
        val l = lines.toList
        lines.clear()
        onLines(l)
      }

    def rotatedOrTruncated(): Boolean = {
      val newKey = fileKey()
      (newKey.nonEmpty && key.nonEmpty && newKey != key) ||
      (f.exists() && f.length() < position)
    }

    try
      while (keepReading()) {
        val b = in.read()
        if (b < 0) {
          flushLines()
          val newInOpt =
            if (rotatedOrTruncated())
              try Some(new BufferedInputStream(Files.newInputStream(f.toPath)))
              catch {
                case _: IOException => None // file not re-created yet?
              }
            else
              None
          newInOpt match {
            case Some(newIn) =>
              // The former file won't be written to any more, so consider
              // what we have of its last line as a full line
              if (partialLine.size() > 0) {
                flushPartialLine()
                flushLines()
              }
              in.close()
              in = newIn
              key = fileKey()
              position = 0L
            case None =>
              // wait until there is more in the file
              Thread.sleep(delay.toMillis)
          }
        }
        else {
          position += 1L
          if (b == '\n') {
            flushPartialLine()
            if (lines.length >= lineBufferSize)
              flushLines()
          }
          else
            partialLine.write(b)
        }
      }
    finally in.close()
  }

}
