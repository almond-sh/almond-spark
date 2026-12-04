package ammonite.spark

object ConnectSparkHomeTests extends SparkConnectReplTests(
      Versions.sparkVersion,
      Versions.serverSparkVersion,
      Connect.remote
    )
