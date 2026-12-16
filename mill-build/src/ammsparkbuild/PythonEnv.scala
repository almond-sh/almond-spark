package ammsparkbuild

import coursier.cache.ArchiveCache
import coursier.util.Artifact

import java.util.Locale

import scala.util.Properties

/** Python environments with PySpark, for the PySpark tests, created with
  * [[https://docs.astral.sh/uv uv]]
  */
object PythonEnv {

  def uvVersion = "0.13.12"

  /** The Python version to run a PySpark version with, one that it supports */
  def pythonVersion(sparkVersion: String): String =
    if (sparkVersion.startsWith("3.")) "3.11"
    else "3.12"

  /** pandas, PyArrow, and NumPy versions to install along with a PySpark version
    *
    * PySpark needs them for `toPandas`, pandas UDFs, and the like. They're pinned to versions known
    * to work with the PySpark versions we test, rather than the latest ones, that older PySpark
    * versions don't always support.
    */
  def sqlDependencies(sparkVersion: String): Seq[String] =
    if (sparkVersion.startsWith("3.")) Seq("pandas==2.2.3", "pyarrow==17.0.0", "numpy==1.26.4")
    else Seq("pandas==2.3.3", "pyarrow==21.0.0", "numpy==2.3.4")

  /** A uv launcher, downloaded from its GitHub releases */
  def uv(): os.Path = {
    val arch = sys.props.getOrElse("os.arch", "").toLowerCase(Locale.ROOT) match {
      case "amd64" | "x86_64"  => "x86_64"
      case "aarch64" | "arm64" => "aarch64"
      case other               => sys.error(s"Unsupported CPU architecture for uv: $other")
    }
    val target =
      if (Properties.isWin) s"$arch-pc-windows-msvc"
      else if (Properties.isMac) s"$arch-apple-darwin"
      else s"$arch-unknown-linux-gnu"
    val ext = if (Properties.isWin) "zip" else "tar.gz"
    val url = s"https://github.com/astral-sh/uv/releases/download/$uvVersion/uv-$target.$ext"
    val archiveCache = ArchiveCache()
    val dir = archiveCache.get(Artifact(url)).unsafeRun()(using archiveCache.cache.ec) match {
      case Left(err)  => throw new Exception(s"Error downloading $url", err)
      case Right(dir) => os.Path(dir.getAbsoluteFile)
    }
    val name = if (Properties.isWin) "uv.exe" else "uv"
    // The tar.gz archives have a top-level "uv-<target>" directory, the zip ones don't
    Seq(dir / name, dir / s"uv-$target" / name).find(os.exists(_)).getOrElse {
      sys.error(s"$name not found in $url (extracted under $dir)")
    }
  }

  /** Creates a virtual environment at `dest`, with PySpark `sparkVersion` and its SQL dependencies
    * installed in it
    *
    * Its Python is one managed by uv, as these ship the shared Python library that ScalaPy loads,
    * which the Python of the system doesn't always have.
    */
  def create(dest: os.Path, sparkVersion: String): os.Path = {
    val uv  = this.uv()
    val env = Map("UV_PYTHON_PREFERENCE" -> "only-managed")
    os.proc(uv, "venv", "--python", pythonVersion(sparkVersion), dest)
      .call(env = env, stdout = os.Inherit)
    val python =
      if (Properties.isWin) dest / "Scripts" / "python.exe"
      else dest / "bin" / "python"
    os.proc(
      uv,
      "pip",
      "install",
      "--python",
      python,
      s"pyspark==$sparkVersion",
      sqlDependencies(sparkVersion)
    )
      .call(env = env, stdout = os.Inherit)
    dest
  }
}
