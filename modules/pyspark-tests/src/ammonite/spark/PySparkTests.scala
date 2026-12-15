package ammonite.spark

object PySparkTests extends PySparkTestsDefinitions(
      Versions.sparkVersion,
      Local.master
    )
