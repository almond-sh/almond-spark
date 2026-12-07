package ammsparkbuild

object Versions {
  def scala212 = "2.12.11"
  def scala213 = "2.13.11"

  def scala = Seq(scala213, scala212)

  def almond        = "0.15.0"
  def jsoniterScala = "2.13.5"
  // ammonite-spark-connect only depends on the Connect client at compile time, users bring their
  // own. So it's compiled against the oldest client it supports, rather than the latest one, not
  // to rely on anything only newer clients have: 3.5.0 can't be used from Maven (see
  // SparkVersions.sparkConnectVersions), and 3.4 has no ClassFinder. Ignored by Scala Steward.
  def sparkConnectClient = "3.5.1"

  // Timestamped snapshot of the Almond fork of Ammonite (https://github.com/almond-sh/Ammonite),
  // from https://central.sonatype.com/repository/maven-snapshots (see AmmoniteSnapshots)
  def ammonite = "3.1.1-20261204.141136-43"
  // Build numbers of timestamped snapshots are counted per module, so these modules, published
  // along with the others in the snapshot above, have a different one
  def ammoniteBuildNumbers = Map(
    "ammonite-debugger"   -> 6,
    "ammonite-directives" -> 10
  )
}
