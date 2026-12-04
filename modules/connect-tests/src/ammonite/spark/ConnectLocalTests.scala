package ammonite.spark

object ConnectLocalTests extends SparkConnectReplTests(
      Versions.sparkVersion,
      Versions.serverSparkVersion,
      Connect.remote
    )
