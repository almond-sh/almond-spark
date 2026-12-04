package ammsparkbuild

object JavaHomes {

  /** The home of the JVM `jvmId` designates, downloading it if needed */
  def get(jvmId: String): os.Path = {
    val fileCache = coursier.cache.FileCache()
    val jvmCache = coursier.jvm.JvmCache()
      .copy(archiveCache = coursier.cache.ArchiveCache().copy(cache = fileCache))
      .withDefaultIndex
    val javaHome = coursier.jvm.JavaHome().withCache(jvmCache)
    val home     = javaHome.get(jvmId).unsafeRun()(using fileCache.ec)
    os.Path(home.getAbsoluteFile)
  }
}
