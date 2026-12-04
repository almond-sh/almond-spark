package ammsparkbuild

import mill.*

/** Cross value of the Spark Connect test modules
  *
  * Client and server Spark versions are separate: tolerating version skew between the two is what
  * Spark Connect is for, so at least one cross value has them differ.
  */
final case class SparkConnect(
  serverSparkVersion: String,
  clientSparkVersion: String,
  scalaVersion: String,
  jvmId: String
)

object SparkConnect {
  given Cross.ToSegments[SparkConnect] =
    new Cross.ToSegments(connect =>
      List(
        Seq(
          connect.serverSparkVersion,
          connect.clientSparkVersion,
          connect.scalaVersion,
          connect.jvmId
        )
          .map(_.replace('.', '_'))
          .mkString("__")
      )
    )
}
