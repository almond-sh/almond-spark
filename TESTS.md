Run the tests with `local` master with
```
$ ./mill local-tests._.testForked
```

Run the PySpark tests (`%%python` commands of [ammonite-scalapy](https://github.com/almond-sh/almond-scalapy) using the session created from Scala) with
```
$ ./mill pyspark-tests._.testForked
```
This command downloads [uv](https://docs.astral.sh/uv/), and creates a Python virtual environment with the PySpark version matching the Spark version of each test module (along with pandas and PyArrow, at versions pinned in `PythonEnv.scala`), which takes a few hundred MB each.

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

Run the tests against a Kubernetes cluster _using a provided spark distribution_ with
```
$ ./mill k8s-spark-distrib-tests.3_5_8__3__8.testForked
```
This one needs docker, but not to run Mill in it: it starts a single-node Kubernetes cluster in
docker (via [kind](https://kind.sigs.k8s.io), downloaded on the fly), builds an executor image out
of the Spark distribution the tests use, and loads it in the cluster. Only the executors run in the
cluster - the driver is the JVM running the tests, like in the YARN tests.

All the Spark versions share that cluster, and each test run asks it for an executor with a bit
more than 2 GB of memory. So when running the tests of several Spark versions at once, ask Mill
not to run them in parallel, like
```
$ ./mill -j1 'k8s-spark-distrib-tests.__.testForked'
```
Otherwise, the executors that don't fit in the cluster stay pending, and their tests wait for them
forever rather than failing.

The cluster is left running when Mill exits, so that one can have a look at it afterwards:
```
$ ./mill k8s-cluster.dumpLogs   # pods, events, and the logs of the executor pods
$ ./mill k8s-cluster.deleteCluster
```
The next test runs reuse it, unless it was created with another configuration (other mounts, or
another node image, see below), in which case it is deleted and created anew. A new one is also
created if it's gone, deleted with the command above or otherwise.

Only Spark distributions are tested that way - there's no Maven-based equivalent of
`yarn-tests`: with YARN, the executor classpath is the one of the driver, sent over via
`spark.yarn.jars`, while with Kubernetes it's the one baked in the executor image, which we build
from a distribution.

The tests run in client mode, so the executor pods connect back to the driver, at the address of
this machine on the docker network of the cluster. A few environment variables allow to adjust that
when the defaults don't fit - running Mill in a container, say:

| Variable | Effect |
|----------|--------|
| `AMMSPARK_K8S_CLUSTER_NAME` | Name of the kind cluster (`ammonite-spark-<hash of the path of this checkout>` by default, so that checkouts don't share a cluster) |
| `AMMSPARK_K8S_NODE_IMAGE` | Kubernetes version of the cluster (`kindest/node:…`) |
| `AMMSPARK_K8S_API_SERVER` | URL of the API server, if the one kind writes in its kubeconfig isn't reachable from the driver |
| `AMMSPARK_K8S_DRIVER_HOST` | Address the executor pods can reach the driver at |

### Without Docker, and on Windows

`start-yarn-cluster.sh` starts a single-node HDFS and YARN cluster on the local Linux
machine, without Docker nor root privileges, listening on `localhost`. Run the YARN tests
against it with
```
$ ./start-yarn-cluster.sh --client-conf "$PWD/target/hadoop-conf" --input modules/test-definitions/resources/input.txt
$ HADOOP_CONF_DIR="$PWD/target/hadoop-conf" INPUT_TXT_URL=hdfs:///user/test/input.txt ./mill -i 'yarn-tests.3_5_8__2_13_11__8.testForked'
$ ./start-yarn-cluster.sh --stop
```

The CI runs one YARN test this way on Windows: the cluster runs in WSL 1 (GitHub-hosted
Windows runners can't run Linux containers), and the tests run natively on Windows. As
WSL 1 shares the network stack of Windows, both sides reach each other on `localhost`.

The CI also runs one standalone cluster test on Windows. As Spark's `sbin/` scripts are
bash scripts, the build starts the master and the worker itself on Windows, running
directly what `bin/spark-class` would run.

## Spark logs

By default, the tests only write the Spark logs to a `spark.log` file. To also
get them on the console (at `INFO` level), which helps debugging, set the
`SPARK_LOG_CONSOLE` environment variable, e.g.
```
$ SPARK_LOG_CONSOLE=1 ./mill local-tests.__.testForked
$ SPARK_LOG_CONSOLE=1 ./mill-in-docker-with-yarn-cluster.sh yarn-tests.__.testForked
```
The variable is forwarded into the docker container for the YARN tests.
