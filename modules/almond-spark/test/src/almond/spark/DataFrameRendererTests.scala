package almond.spark

import org.apache.spark.sql.Row
import utest._

object DataFrameRendererTests extends TestSuite {
  val tests = Tests {

    test("fieldToString") {
      assert(DataFrameRenderer.fieldToString(null) == "null")
      assert(DataFrameRenderer.fieldToString(Seq(1, 2)) == "[1, 2]")
      assert(DataFrameRenderer.fieldToString(2) == "2")
      assert(DataFrameRenderer.fieldToString(Array[Byte](1, 10, -1)) == "[01 0A FF]")
      assert(DataFrameRenderer.fieldToString(Seq(Seq(1, 2), Seq(3))) == "[[1, 2], [3]]")
      // what Spark gives for arrays with Scala 2.13
      assert(
        DataFrameRenderer.fieldToString(scala.collection.mutable.ArrayBuffer(1, 2)) == "[1, 2]"
      )
      assert(DataFrameRenderer.fieldToString(Map("a" -> Seq(1))) == "{a -> [1]}")
      assert(DataFrameRenderer.fieldToString(Row(1, Seq(2, 3))) == "{1, [2, 3]}")
    }

    test("renderRows") {
      val html = DataFrameRenderer.renderRows(
        Seq("a", "b"),
        Seq(Row(1, "<x>"), Row(null, Seq("u", "v")))
      )
      val expected =
        "<table><tr><th>a</th><th>b</th></tr>" +
          "<tr><td>1</td><td>&lt;x&gt;</td></tr>" +
          "<tr><td>null</td><td>[u, v]</td></tr></table>"
      assert(html == expected)
    }
  }
}
