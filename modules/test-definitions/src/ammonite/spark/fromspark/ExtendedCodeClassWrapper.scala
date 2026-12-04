package ammonite.spark.fromspark

import ammonite.compiler.CodeClassWrapper
import ammonite.compiler.iface.CodeWrapper
import ammonite.util.{Imports, Name, Util}

/** Local clone of `org.apache.spark.sql.application.ExtendedCodeClassWrapper`, the `CodeWrapper`
  * Spark's own Spark Connect REPL runs with.
  *
  * Registering each command wrapper as an outer scope is what lets encoders find the enclosing
  * instance of case classes defined at the prompt, and saves the tests the manual
  * `OuterScopes.addOuterScope(this)` calls the classic ones carry.
  *
  * Cloned rather than used from `spark-connect-client-jvm`, so that the test definitions don't need
  * a Spark on their class path - the generated code mentions Spark, the module doesn't. `enabled`
  * starts off false as the wrapper is used for the commands that load the Connect client itself,
  * where `OuterScopes` isn't on the class path yet.
  */
final class ExtendedCodeClassWrapper extends CodeWrapper {

  var enabled = false

  override def wrapperPath: Seq[Name] = CodeClassWrapper.wrapperPath

  def apply(
    code: String,
    source: Util.CodeSource,
    imports: Imports,
    printCode: String,
    indexedWrapper: Name,
    extraCode: String
  ): (String, String, Int) = {
    val (top, bottom, level) =
      CodeClassWrapper(code, source, imports, printCode, indexedWrapper, extraCode)
    if (enabled)
      (
        top + "\norg.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this)\n",
        bottom,
        level
      )
    else
      (top, bottom, level)
  }
}
