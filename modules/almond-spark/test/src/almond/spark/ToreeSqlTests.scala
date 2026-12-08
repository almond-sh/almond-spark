package almond.spark

import utest._

object ToreeSqlTests extends TestSuite {
  val tests = Tests {

    test("string literal") {
      assert(ToreeSql.stringLiteral("select 1") == "\"select 1\"")
      assert(
        ToreeSql.stringLiteral("a\"\"\"b\\c\nd\te") ==
          "\"a\\\"\\\"\\\"b\\\\c\\nd\\te\""
      )
      assert(ToreeSql.stringLiteral("\u0001") == "\"\\u0001\"")
      assert(ToreeSql.stringLiteral("a\bb\fc") == "\"a\\bb\\fc\"")
      assert(ToreeSql.stringLiteral("a" + 26.toChar + "b") == "(\"a\" + 26.toChar + \"b\")")
    }

    test("sql magic") {
      val code = ToreeSql.sqlMagic("select \"\"\" from t")
      assert(code.contains("spark.sql(\"select \\\"\\\"\\\" from t\")"))
    }
  }
}
