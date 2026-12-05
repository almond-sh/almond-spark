package ammsparkbuild

object Versions {
  def scala212 = "2.12.11"
  def scala213 = "2.13.11"

  def scala = Seq(scala213, scala212)

  def almond             = "0.15.0"
  def jsoniterScala      = "2.13.5"
  def sparkConnectClient = "3.5.10"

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
