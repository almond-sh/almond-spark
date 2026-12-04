Run the tests with `local` master with
```
$ ./mill local-tests._.testForked
```

Run the tests against a standalone cluster with
```
$ ./mill standalone-tests.testForked
```
Note that this command downloads a Spark distribution itself, starts a master and one slave, and shuts them down when the command exits.

Run the Spark Connect tests, against a server started from Maven artifacts, with
```
$ ./mill connect-tests._.testForked
```
This command starts a Spark Connect server itself - no Spark distribution and no `SPARK_HOME`
needed - and shuts it down when the command exits. The cross values pair a server and a client
Spark version, one of which has them differ on purpose.

Run the Spark Connect tests _against a server started from a provided spark distribution_ with
```
$ ./mill connect-spark-distrib-tests._.testForked
```
This one downloads a Spark distribution, injects the `spark-connect` JAR in it (Spark 3.5
distributions don't ship it), and starts the server with `sbin/start-connect-server.sh`.

Run the tests against a YARN cluster with
```
$ ./mill-in-docker-with-yarn-cluster.sh yarn-tests.__.testForked
```

Run the tests against a YARN cluster _using a provided spark distribution_ with
```
$ ./mill-in-docker-with-yarn-cluster.sh yarn-spark-distrib-tests.testForked
```
Note that Mill is run inside a docker container in the last two cases. These commands start a dockerized single-node YARN cluster, and shut it down upon exit.

## Spark logs

By default, the tests only write the Spark logs to a `spark.log` file. To also
get them on the console (at `INFO` level), which helps debugging, set the
`SPARK_LOG_CONSOLE` environment variable, e.g.
```
$ SPARK_LOG_CONSOLE=1 ./mill local-tests.__.testForked
$ SPARK_LOG_CONSOLE=1 ./mill-in-docker-with-yarn-cluster.sh yarn-tests.__.testForked
```
The variable is forwarded into the docker container for the YARN tests.
