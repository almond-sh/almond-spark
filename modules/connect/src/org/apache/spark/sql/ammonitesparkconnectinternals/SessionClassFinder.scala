package org.apache.spark.sql.ammonitesparkconnectinternals

import ammonite.repl.api.Session
import org.apache.spark.sql.connect.client.{Artifact, ClassFinder}

import java.math.BigInteger
import java.security.MessageDigest

import scala.collection.mutable

/** A Connect `ClassFinder` over the classes compiled at the Ammonite prompt.
  *
  * This is the ammonite-spark-connect counterpart of Spark's own
  * `org.apache.spark.sql.connect.client.AmmoniteClassFinder`, with two differences:
  *
  *   - it reads `ReplClassLoader.inMemoryClasses`, that is the classes of each frame, rather than
  *     walking `SpecialClassLoader.classpathSignature`. A frame's signature also lists the classes
  *     of its *parent* frames (`childFrame` seeds it with the parent signature), while its
  *     `newFileDict` only holds its own, so Spark's finder throws a `NoSuchElementException` as
  *     soon as a session has more than one frame holding compiled code - which is the case as soon
  *     as a predef defines anything.
  *   - it only returns classes that were not sent yet. `SparkConnectClient.execute` calls
  *     `uploadAllClassFileArtifacts()` on *every* action, and the client does no deduplication of
  *     its own, so without this the hundredth command re-uploads ninety-nine commands worth of byte
  *     code.
  *
  * Classes are keyed by name *and* content hash: Ammonite re-uses command names (`cmd12` …) after a
  * `repl.sess` rollback, so the same class name can come back with different byte code.
  *
  * Note that the sent classes are recorded once the iterator this returns has been fully consumed,
  * which the client does before it starts uploading. A class lost to a failed upload is therefore
  * not sent again.
  */
final class SessionClassFinder(session: Session, artifacts: Artifacts) extends ClassFinder {

  private val sent = new mutable.HashMap[String, String]

  /** How many distinct classes were handed to the Connect client so far */
  def sentCount: Int = sent.size

  def findClasses(): Iterator[Artifact] =
    // Iterator is erased, and nothing below ever mentions Artifact, so that this links against
    // both the Spark 3.5 and the Spark 4.x Connect clients - see Artifacts.
    newClassArtifacts().asInstanceOf[Iterator[Artifact]]

  private def newClassArtifacts(): Iterator[AnyRef] = {

    val seen   = new mutable.HashSet[String]
    val staged = new mutable.HashMap[String, String]

    val it = session
      .frames
      .iterator
      // frames are newest first, so the first definition of a class name wins, like it does in the
      // class loaders themselves
      .flatMap(_.classloader.inMemoryClasses.iterator)
      .filter {
        case (name, bytes) =>
          seen.add(name) && {
            val hash  = SessionClassFinder.hash(bytes)
            val isNew = !sent.get(name).contains(hash)
            if (isNew)
              staged += name -> hash
            isNew
          }
      }
      .map {
        case (name, bytes) =>
          artifacts.newClassArtifact(name, bytes)
      }

    new SessionClassFinder.RecordWhenExhausted(
      it,
      () => {
        sent ++= staged
        staged.clear()
      }
    )
  }
}

object SessionClassFinder {

  private def hash(bytes: Array[Byte]): String =
    new BigInteger(1, MessageDigest.getInstance("MD5").digest(bytes)).toString(16)

  /** Runs `onExhausted` once, when `underlying` runs out of elements */
  private final class RecordWhenExhausted(
    underlying: Iterator[AnyRef],
    onExhausted: () => Unit
  ) extends Iterator[AnyRef] {
    private var done = false
    def hasNext: Boolean = {
      val hasNext0 = underlying.hasNext
      if (!hasNext0 && !done) {
        done = true
        onExhausted()
      }
      hasNext0
    }
    def next(): AnyRef = underlying.next()
  }
}
