package almond.spark

object ToreeSql {

  @volatile var sqlLimit = 10

  /** Turns `s` into a Scala string literal */
  private[spark] def stringLiteral(s: String): String = {
    var concatenates = false
    val escaped = s.flatMap {
      case '"'  => "\\\""
      case '\\' => "\\\\"
      case '\b' => "\\b"
      case '\t' => "\\t"
      case '\n' => "\\n"
      case '\f' => "\\f"
      case '\r' => "\\r"
      // Scala 2.12 expands unicode escapes before parsing, and the SU character (0x1A) marks
      // the end of the input for its parser. So we put this one via a Char rather than an escape.
      case c if c.toInt == 0x1a =>
        concatenates = true
        "\" + 26.toChar + \""
      case c if c < ' ' => "\\u%04x".format(c.toInt)
      case c            => c.toString
    }
    val literal = "\"" + escaped + "\""
    if (concatenates) "(" + literal + ")" else literal
  }

  private[spark] def sqlMagic(content: String): String = {
    val query = stringLiteral(content)
    s"_root_.almond.display.Html(_root_.almond.spark.DataFrameRenderer.render(spark.sql($query), limit = $sqlLimit))"
  }

  def setup(): Unit = {
    almond.toree.CellMagicHook.addHandler("sql") { (_, content) =>
      Right(sqlMagic(content))
    }
    almond.toree.CellMagicHook.addHandler("sparksql") { (_, content) =>
      Right(sqlMagic(content))
    }
  }
}
