package ammonite.spark

import java.util.{Properties => JProperties}

object Properties {

  private val props = {

    val p = new JProperties

    val is = getClass.getClassLoader.getResourceAsStream(
      "ammonite/ammonite-spark.properties"
    )
    if (is != null)
      try p.load(is)
      finally is.close()

    p
  }

  val version = props.getProperty("version")

}
