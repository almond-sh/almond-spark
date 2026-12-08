# Spark Connect internals

How `sh.almond::ammonite-spark-connect` works. See the [README](README.md#using-with-spark-connect) for how to use it, and [INTERNALS.md](INTERNALS.md) for classic Spark.

## A separate module

Under [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html), the Ammonite process isn't the Spark driver: it runs a thin gRPC client (`spark-connect-client-jvm`) talking to a server that hosts the driver. Up to Spark 3.5, that client defines its own `org.apache.spark.sql.SparkSession`, which collides with the one of classic `spark-sql`. From Spark 4 on, the client depends on `spark-connect-shims`, whose fake `org.apache.spark.SparkContext` and `org.apache.spark.rdd` classes collide with a real `spark-core`.

So the Connect support lives in its own module (`modules/connect`) and artifact (`ammonite-spark-connect`), and doesn't depend on `ammonite-spark`. The two must never end up on the same class path, and having distinct artifacts turns that into a resolution problem rather than a `NoSuchMethodError`. The class path helpers of `Jars` are duplicated from the core module for the same reason. `getOrCreate()` also checks that no classic Spark is loaded in the session (it looks for `SparkPlan` and `DAGScheduler`, which only classic Spark has), and fails early if one is.

## Which client version

`spark-connect-client-jvm` is a compile-time only dependency of `ammonite-spark-connect`: users load the client version of their choice in the session themselves, with `//> using dep org.apache.spark::spark-connect-client-jvm:…`.

The module is compiled against the *oldest* client it supports, 3.5.1 (`Versions.sparkConnectClient` in the build), so that it can't rely on something only newer clients have. That version isn't updated by Scala Steward. 3.5.1 rather than 3.5.0, because the 3.5.0 client on Maven Central references shaded protobuf classes that no artifact of its dependency tree ships, and can't be used from Maven at all. The 3.4 client is not supported: it has no `ClassFinder`, so there's no way to run classes compiled at the prompt with it.

The client version loaded in the session is read from the manifest of the JAR `SparkConnectClient` comes from (or from that JAR's name if that fails), since the client doesn't ship `org.apache.spark.SPARK_VERSION`.

## Spark 3.5 and Spark 4

The same `ammonite-spark-connect` JAR is meant to run with both the 3.5 and the 4.x clients. It's compiled against 3.5, and accesses the types that moved in Spark 4 reflectively, without naming them:

- the session: the Connect session is `org.apache.spark.sql.SparkSession` up to 3.5, and `org.apache.spark.sql.connect.SparkSession` (a subclass of the abstract `org.apache.spark.sql.SparkSession` of `spark-sql-api`) in 4.x. `org.apache.spark.sql.SparkSession` is the type returned to users in both cases. `AmmoniteSparkConnectSessionBuilder` doesn't extend the Spark builder, unlike `AmmoniteSparkSessionBuilder` in core: it records its settings, then creates the underlying Connect builder reflectively and passes them to it.
- artifacts: `org.apache.spark.sql.connect.client.Artifact` in 3.5, `org.apache.spark.sql.Artifact` in 4.x. `Artifacts` creates class artifacts reflectively, and `SessionClassFinder` only mentions `Artifact` in an erased `Iterator[Artifact]` return type.

The 4.x clients are Scala 2.13 only, and built with recent Scala 2.13 versions (2.13.16 for Spark 4.0, 2.13.17 for 4.1, 2.13.18 for 4.2), more recent than the 2.13.11 `ammonite-spark-connect` is built with. That's fine for `ammonite-spark-connect` itself, but the Ammonite session it runs in has to use a Scala version at least as recent as the one of the client.

The Scala version of the session also matters for the server: UDF closures are Java-serialized by the client and deserialized by the server, and some Scala collection classes changed `serialVersionUID` between 2.13 patch versions (`scala.collection.immutable.ArraySeq` between 2.13.16 and 2.13.18, for example). So UDFs fail with "Failed to unpack scala udf" if the Scala versions of the client and of the server differ that way.

## Classes compiled at the prompt

The Connect client asks the `ClassFinder`s registered on the session for classes before each action, and uploads whatever they return to the server as class artifacts. Spark ships an `AmmoniteClassFinder` for that, but `getOrCreate()` registers its own `SessionClassFinder` instead:

- `AmmoniteClassFinder` walks the `classpathSignature` of each frame. The signature of a frame also lists the classes of its parent frames, while the frame only holds its own byte code, so it throws `NoSuchElementException` as soon as more than one frame has compiled code - for example as soon as a predef defines anything. `SessionClassFinder` reads the in-memory classes of each frame instead (newest frame first, so that the first definition of a class name wins, like in the class loaders).
- The client calls its class finders on *every* action, and doesn't deduplicate anything itself. `SessionClassFinder` only returns classes it didn't return before, keyed by name and MD5 of the byte code, since Ammonite reuses command names (`cmd12`…) after a `repl.sess` rollback. Classes are recorded as sent once the client has consumed the whole iterator, which it does before uploading them: a class whose upload failed isn't sent again.

`AmmoniteSparkConnectSessionBuilder.uploadedClassCount` gives the number of classes sent so far, which tests use to check that classes aren't sent again.

## JARs loaded in the session

Unless `.sendJars(false)` is called, `getOrCreate()` uploads JARs to the server as artifacts, so that the code of dependencies can run in UDFs:

- the JARs already loaded when the session is created: both those added at the prompt (with `//> using dep …` or `interp.load.cp`) and those Ammonite itself was started with. The code generated for each command calls Ammonite's runtime (pprint in particular), and the server needs those classes to deserialize UDF closures.
- the JARs loaded afterwards, through a class path hook on the current frame.

Left out are the JARs of `spark-connect-client-jvm` and its dependencies (the server has its own Spark), JDK JARs, source JARs (unless `.sendSourceJars(true)`), and anything excluded by `.ignoreJars(…)` or `.keepJars(…)`. The client JARs are found by resolving `spark-connect-client-jvm` with the version loaded in the session, using the session's repositories and resolution hooks, and comparing paths once symbolic links are resolved. If that resolution fails, or the client version can't be determined, the class path of the class loader of the client is used instead, with a warning.

On recent JVMs, getting the JARs Ammonite was started with requires reading the internal class path of the JDK's built-in class loaders, which only works with `--add-opens java.base/jdk.internal.loader=ALL-UNNAMED`. Otherwise, `java.class.path` is used.

## Configuration and lifecycle

Like the classic builder, the builder loads Spark configuration from the files in `SPARK_CONF_DEFAULTS` and in `SPARK_CONF_DEFAULTS_35` (where `35` is the binary version of the client loaded), and uses `SPARK_REMOTE` as the default endpoint. `.appName(…)` and `.master(…)` are passed to the Connect builder, where they do nothing. The session is stopped when Ammonite exits.

## Tests

- `connect-tests` starts a Connect server from Maven artifacts, for each `SparkVersions.sparkConnectVersions` and `SparkVersions.spark4ConnectVersions` entry. Each entry has its own server and client versions, and some have them differ, as handling different client and server versions is what Connect is for. The client version of an entry is the one loaded in the test sessions, independently of the 3.5.1 the module is compiled against. Spark 4 entries run on Java 17, with the most recent of the Scala versions of the Spark distributions of their client and server versions, and the Scala version of the server is brought up to that one (see above).
- `connect-spark-distrib-tests` starts a server with `sbin/start-connect-server.sh` of a Spark distribution (`SparkVersions.sparkConnectDistributions`). Spark 3.5 distributions don't ship the Connect server JAR, so the build adds it. Spark 4.x ones do, and are used as is.

The tests themselves are in `modules/test-definitions` (`SparkConnectReplTests`).
