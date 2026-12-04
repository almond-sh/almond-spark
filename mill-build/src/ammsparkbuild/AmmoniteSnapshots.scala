package ammsparkbuild

import coursier.version.VersionConstraint
import mill.*
import mill.javalib.CoursierModule

/** Lets modules depend on a timestamped snapshot of Ammonite
  *
  * Adds the repository Ammonite snapshots are published to, and pins the Ammonite modules to the
  * snapshot of [[Versions.ammonite]]. The POMs of Ammonite snapshots reference the other Ammonite
  * modules via a non-timestamped version (like `3.1.1-SNAPSHOT`), which would otherwise resolve to
  * whatever the latest snapshot is.
  */
trait AmmoniteSnapshots extends CoursierModule {
  def repositories = super.repositories() ++ Seq(
    "https://central.sonatype.com/repository/maven-snapshots"
  )

  def mapDependencies = Task.Anon {
    val f = super.mapDependencies()
    (dep: coursier.core.Dependency) =>
      val dep0 = f(dep)
      AmmoniteSnapshots.pinnedVersion(
        dep0.module.organization.value,
        dep0.module.name.value,
        dep0.versionConstraint.asString
      ) match {
        case Some(version) => dep0.withVersionConstraint(VersionConstraint(version))
        case None          => dep0
      }
  }
}

object AmmoniteSnapshots {

  private val timestamped = """^(.*)-(\d{8}\.\d{6})-(\d+)$""".r

  private lazy val (baseVersion, timestamp) = Versions.ammonite match {
    case timestamped(base, timestamp0, _) => (base, timestamp0)
    case other => sys.error(s"Expected a timestamped snapshot version for Ammonite, got $other")
  }

  /** The version to use for an Ammonite module, if it's one of the modules of the snapshot of
    * [[Versions.ammonite]]
    *
    * @param name
    *   module name, with its Scala suffix, like `ammonite-repl_2.13`
    */
  def pinnedVersion(organization: String, name: String, version: String): Option[String] =
    if (
      organization == "sh.almond.ammonite" &&
      (version == s"$baseVersion-SNAPSHOT" || version.startsWith(s"$baseVersion-$timestamp-"))
    ) {
      val nameWithoutScalaSuffix = name.replaceAll("_[0-9.]+$", "")
      Some(
        Versions.ammoniteBuildNumbers.get(nameWithoutScalaSuffix) match {
          case Some(buildNumber) => s"$baseVersion-$timestamp-$buildNumber"
          case None              => Versions.ammonite
        }
      )
    }
    else
      None
}
