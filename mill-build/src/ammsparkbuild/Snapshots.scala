package ammsparkbuild

import coursier.core.{Configuration, DependencyManagement, Overrides}
import mill.*
import mill.javalib.JavaModule

/** Lets modules depend on the snapshots of Ammonite and Almond we use
  *
  * Adds the repository these snapshots are published to, and pins all the Ammonite and Almond
  * modules to the snapshot builds we depend on, via `depManagement`. The POMs of a snapshot build
  * reference the other modules of the same build with a plain "-SNAPSHOT" version, which resolves
  * to the latest snapshot - so without this, only the modules we depend on directly would be
  * pinned.
  */
trait Snapshots extends JavaModule {
  def repositories = super.repositories() ++ Seq(
    "https://central.sonatype.com/repository/maven-snapshots"
  )

  def depManagement = Task {
    super.depManagement() ++ Deps.snapshotModules
  }

  // TODO Remove once we use Mill >= 1.4.2. Until then, depManagement isn't applied to the
  // transitive dependencies of compileMvnDeps (https://github.com/com-lihaoyi/mill/pull/8028), so
  // we also pass its entries as overrides on our root dependency, the way Mill handles
  // Dep.forceVersion(), which are applied to them.
  override def coursierDependencyTask = Task.Anon {
    val bindDependency0 = bindDependency()
    val overrides = depManagement().map(bindDependency0(_).dep).map { dep =>
      DependencyManagement.Key.from(dep) -> DependencyManagement.Values.from(
        Configuration.empty,
        dep
      )
    }
    super.coursierDependencyTask().addOverrides(Overrides(overrides.toMap))
  }
}
