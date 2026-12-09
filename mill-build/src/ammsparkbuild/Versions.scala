package ammsparkbuild

object Versions {
  def scala212 = "2.12.11"
  def scala213 = "2.13.11"

  def scala = Seq(scala213, scala212)

  def jsoniterScala = "2.13.5"
  // ammonite-spark-connect only depends on the Connect client at compile time, users bring their
  // own. So it's compiled against the oldest client it supports, rather than the latest one, not
  // to rely on anything only newer clients have: 3.5.0 can't be used from Maven (see
  // SparkVersions.sparkConnectVersions), and 3.4 has no ClassFinder. Ignored by Scala Steward.
  def sparkConnectClient = "3.5.1"

  // Snapshot of the Almond fork of Ammonite (https://github.com/almond-sh/Ammonite), pinned to
  // a specific build of it: a timestamped version, rather than 3.1.1-SNAPSHOT that resolves to
  // whatever was last published (see Snapshots)
  def ammonite = "3.1.1-20261209.000555-49"
  // Same snapshot build as ammonite above, but snapshot build numbers are counted per module,
  // and these modules were added to the fork later than the others
  def ammoniteDebugger   = "3.1.1-20261209.000555-12"
  def ammoniteDirectives = "3.1.1-20261209.000555-16"

  // Snapshot of Almond, pinned to a specific build too
  def almond = "0.15.1-20261209.121402-166"
}
