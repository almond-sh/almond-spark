package ammonite.spark

// Creates the SparkSession from a predef of the in-process test REPL, so this doesn't run
// actual scripts, that ScriptFileTests runs
object LocalScriptTests extends SparkReplTests(
      Versions.sparkVersion,
      Local.master
    ) {
  override def initFromPredef = true
}
