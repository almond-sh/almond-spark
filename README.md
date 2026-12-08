# almond-spark

Run [spark](https://spark.apache.org/) calculations from [Almond](https://github.com/almond-sh/almond)

[![Build Status](https://github.com/almond-sh/almond-spark/actions/workflows/ci.yml/badge.svg)](https://github.com/almond-sh/almond-spark/actions/workflows/ci.yml?query=branch%3Amain)

*almond-spark* lets you create `SparkSession`s from [Almond](https://almond.sh) or [Ammonite](https://github.com/com-lihaoyi/Ammonite). It passes some of their internals to a `SparkSession`, so that Spark calculations can be driven from a notebook or a REPL, as one would do from a [spark-shell](https://spark.apache.org/docs/latest/quick-start.html#interactive-analysis-with-the-spark-shell).

It is published as several modules, under the `sh.almond` organization:

| Module | Use from | Entry point |
|--------|----------|-------------|
| `ammonite-spark` | [Ammonite](https://github.com/com-lihaoyi/Ammonite) (or the [Almond fork](https://github.com/almond-sh/Ammonite)) | `AmmoniteSparkSession.builder()` |
| `almond-spark` | [Almond](https://github.com/almond-sh/almond) notebooks | `NotebookSparkSession.builder()`, and `%%sql` / `%%sparksql` cell magics in Almond's [Toree](https://toree.apache.org) compatibility mode |

The rest of this README is mostly written for Ammonite, but applies to Almond too. See [Using from Almond](#using-from-almond) for the differences.

<img src="ammonite-spark.png" width="800">

## Table of contents

1. [Quick start](#quick-start)
2. [`AmmoniteSparkSession` vs `SparkSession`](#ammonitesparksession-vs-sparksession)
   1. [Syncing dependencies](#syncing-dependencies)
3. [Using from Almond](#using-from-almond)
   1. [Displaying DataFrames as HTML tables](#displaying-dataframes-as-html-tables)
   2. [Toree `%%sql` cell magics](#toree-sql-cell-magics)
4. [Using with standalone cluster](#using-with-standalone-cluster)
5. [Using with YARN cluster](#using-with-yarn-cluster)
6. [Using a provided Spark distribution](#using-a-provided-spark-distribution)
   1. [How `SPARK_HOME` and `SPARK_DIST_CLASSPATH` are handled](#how-spark_home-and-spark_dist_classpath-are-handled)
   2. [Loading `spark-defaults.conf`](#loading-spark-defaultsconf)
7. [Using with Spark Connect](#using-with-spark-connect) (experimental)
8. [Using with Kubernetes (experimental)](#using-with-kubernetes-experimental)
9. [Troubleshooting](#troubleshooting)
10. [Compatibility](#compatibility)
11. [Contributing](#contributing)



## Quick start

Start Ammonite with the `--class-based` option, using Scala 2.12 or 2.13 (the only Scala versions supported for now).
The `--tmp-output-directory` option, available since Ammonite `3.0.0-M0-14-c12b6a59`, is also recommended, especially in "tight" network environments (Kubernetes, …). The [compatibility section](#compatibility) lists the compatible versions of Ammonite and ammonite-spark. Start Ammonite by either following [the Ammonite instructions](https://ammonite.io/#Ammonite-REPL) on its website, then do
```
$ amm --class-based --tmp-output-directory
```
or use [coursier](https://github.com/coursier/coursier),
```
$ cs launch ammonite:3.0.0-M0-60-89836cd8 --scala 2.13.12 -- --class-based --tmp-output-directory
```
or [Scala CLI](https://github.com/VirtusLab/scala-cli)
```
$ scala-cli repl --amm --ammonite-version 3.0.0-M0-60-89836cd8 --scala 2.13.12 -- --class-based --tmp-output-directory
```

At the Ammonite prompt, load the Spark 2.x or 3.x version of your choice, along with ammonite-spark,
```scala
@ //> using dep org.apache.spark::spark-sql:3.5.8
@ //> using dep sh.almond::ammonite-spark:0.14.0-RC8
```
(Note the two `::` before `spark-sql` or `ammonite-spark`, as these are scala dependencies.)

When run from Ammonite, Spark 3.x fails on Java 17 or later unless extra `--add-opens` JVM options are passed (spark-submit adds them itself), so prefer Java 8 or 11 with it (e.g. `cs launch --jvm 11 ammonite:…`). Spark 2.4 requires Scala 2.12.
Support for Spark 4.x (Scala 2.13 and Java 17 only) is in the main branch, but not in a release yet.

Then create a `SparkSession` using the builder provided by *ammonite-spark*
```scala
@ import org.apache.spark.sql._

@ val spark = {
    AmmoniteSparkSession.builder()
      .master("local[*]")
      .getOrCreate()
  }
```

Note the use of `AmmoniteSparkSession.builder()`, instead of `SparkSession.builder()` that one would use when e.g. writing a Spark job.

The builder returned by `AmmoniteSparkSession.builder()` extends the one of `SparkSession.builder()`, so that one can call `.appName("foo")`, `.config("key", "value")`, etc. on it.

See below for how to use it with [standalone clusters](#using-with-standalone-cluster), how to use it with [YARN clusters](#using-with-yarn-cluster), and (experimentally) with [Kubernetes](#using-with-kubernetes-experimental).

By default, *ammonite-spark* does *not* require a Spark distribution: the driver and executor classpaths are managed from the Ammonite session via `//> using dep …` directives. If you already have a Spark distribution installed, you can also use it via `SPARK_HOME` — see [Using a provided Spark distribution](#using-a-provided-spark-distribution). See [INTERNALS](INTERNALS.md) for more details.

You can then run Spark calculations, like
```scala
@ def sc = spark.sparkContext // 'def' recommended over 'val', to workaround SparkContext Java serialization issues

@ val rdd = sc.parallelize(1 to 100, 10)

@ val n = rdd.map(_ + 1).sum()
```

## `AmmoniteSparkSession` vs `SparkSession`

The builder created via `AmmoniteSparkSession.builder()` extends the one from `SparkSession.builder()`. On top of what the latter does, it:

- if master is set to `yarn`, loads `spark-yarn` in the Ammonite session, sets `"spark.yarn.jars"` in the Spark conf, and tries to add the YARN conf to the classpath if it's not already there (it successively looks at `HADOOP_CONF_DIR` and `YARN_CONF_DIR` in the environment, and in `/etc/hadoop/conf`)
- if `"spark.sql.catalogImplementation"` is set to `"hive"` in the SparkConf, loads `spark-hive` in the Ammonite session, and tries to add the Hive conf to the classpath if it's not already there (looking at `HIVE_CONF_DIR` in the environment)
- adds the JARs loaded in the session to `"spark.jars"` in the SparkConf (excluding those that come from Spark modules, or are pulled transitively by them)
- starts a small web server that exposes the classes resulting from compiling the code entered at the Ammonite prompt, and passes its address to Spark via `"spark.repl.class.uri"` in the SparkConf

One can also call `.progressBars()` on the builder, to force Spark to display progress bars in the console.

See [INTERNALS](INTERNALS.md) for more details about how the driver and executor classpaths are computed.

### Syncing dependencies

Since ammonite-spark `0.14.0-RC1`, dependencies loaded via `//> using dep …` after the `SparkSession` has been created are passed to the Spark executors automatically. With earlier versions, one had to call `AmmoniteSparkSession.sync()` after loading them. This method is now deprecated, and not needed any more.

## Using from Almond

From an [Almond](https://almond.sh) notebook, load `almond-spark` rather than `ammonite-spark`, and use `NotebookSparkSession` rather than `AmmoniteSparkSession`:
```scala
//> using dep org.apache.spark::spark-sql:3.5.8
//> using dep sh.almond::almond-spark:0.14.0-RC8

import org.apache.spark.sql._

val spark = NotebookSparkSession.builder()
  .master("local[*]")
  .getOrCreate()
```

The builder returned by `NotebookSparkSession.builder()` extends the one of `AmmoniteSparkSession.builder()`, and also displays Spark progress bars and links to the Spark UI in the notebook. Everything else in this README (cluster managers, troubleshooting, …) applies to it too.
Pick the almond-spark version matching your Almond version (see the [compatibility table](#compatibility)), and see the [Almond documentation](https://almond.sh/docs/usage-spark) for more details.

### Displaying DataFrames as HTML tables

almond-spark (since `0.14.0-RC6`) can display a `DataFrame` as an HTML table in the notebook, rather than as the plain text output of `df.show()`. Import `almond.spark.syntax._`, then call `.render()` on the `DataFrame`:
```scala
import almond.spark.syntax._

val df = spark.range(100).toDF("n")

df.render()           // HTML table of the first 10 rows
df.render(limit = 20) // HTML table of the first 20 rows
```
`render` returns an `almond.display.Html`, which is displayed as the cell output when it is the last expression of a cell. To display it from elsewhere in a cell, call `.display()` on it. For a typed `Dataset[T]`, call `.toDF` first (`ds.toDF.render()`).
Only the first rows are fetched (via `Dataset#take`), and cell values are HTML-escaped.

The [`%%sql` / `%%sparksql` cell magics](#toree-sql-cell-magics) display their results in the same way.

### Toree `%%sql` cell magics

When Almond runs in its [Toree](https://toree.apache.org) compatibility mode, `almond-spark` can handle the `%%sql` and `%%sparksql` cell magics of Toree. Enable them with
```scala
almond.spark.ToreeSql.setup()
```
A cell starting with `%%sql` (or `%%sparksql`) then runs the rest of its content with `spark.sql(…)`, and displays the first rows of the result as an HTML table. `spark` must be a `SparkSession` in scope. Change the number of rows displayed (10 by default) with `almond.spark.ToreeSql.sqlLimit = 20`.

These magics used to be in a separate `almond-toree-spark` module, which isn't published anymore. Load `almond-spark` instead.

## Using with standalone cluster

Simply set the master to `spark://…` when building the session, e.g.
```scala
@ val spark = {
    AmmoniteSparkSession.builder()
      .master("spark://localhost:7077")
      .config("spark.executor.instances", "4")
      .config("spark.executor.memory", "2g")
      .getOrCreate()
  }
```

Ensure the version of Spark used to start the master and executors matches the one loaded in the Ammonite session (via e.g. `//> using dep org.apache.spark::spark-sql:X.Y.Z`), and that the machine running Ammonite can access / is accessible from all nodes of the standalone cluster.

## Using with YARN cluster

Set the master to `"yarn"` when building the session, e.g.
```scala
@ val spark = {
    AmmoniteSparkSession.builder()
      .master("yarn")
      .config("spark.executor.instances", "4")
      .config("spark.executor.memory", "2g")
      .getOrCreate()
  }
```

Ensure the configuration directory of the cluster is set in `HADOOP_CONF_DIR` or `YARN_CONF_DIR` in the environment, or is available at `/etc/hadoop/conf`. This directory should contain files like `core-site.xml`, `hdfs-site.xml`, … Ensure also that the machine you run Ammonite on can indeed act as the driver (it should have access to and be accessible from the YARN nodes, etc.).

Before raising issues, ensure you are aware of all that needs to be set up to get a working spark-shell from a Spark distribution, and that all of them are passed in one way or another to the SparkSession created from Ammonite.

## Using a provided Spark distribution

When a Spark distribution is already installed on the machine (for instance on a cluster edge node, EMR, Dataproc, a container image, or with a custom/vendored Spark build), you can use it instead of downloading Spark via `//> using dep org.apache.spark::spark-sql:…`.

1. Set the `SPARK_HOME` environment variable to the root of the Spark distribution (the directory containing `jars/`) before starting Ammonite (or in the Almond kernel's environment, e.g. `"env"` in `kernel.json`):
   ```
   $ export SPARK_HOME=/path/to/spark-3.5.8-bin-hadoop3
   ```
2. Start Ammonite (or use an Almond kernel) with the same Scala binary version (`2.12` or `2.13`) as the Spark distribution, and with `--tmp-output-directory` as in [Quick start](#quick-start).
3. Load the JARs from `$SPARK_HOME/jars` onto the driver classpath instead of loading `spark-sql` via `//> using dep`, excluding the Scala JARs and `spark-repl_*.jar`:
   ```scala
   @ interp.load.cp(
       os.list(os.Path(sys.env("SPARK_HOME"), os.pwd) / "jars").filter { p =>
         val name = p.last
         name.endsWith(".jar") &&
         !name.startsWith("scala-library-") &&
         !name.startsWith("scala-reflect-") &&
         !name.startsWith("scala-compiler-") &&
         !name.startsWith("spark-repl_")
       }
     )
   @ //> using dep sh.almond::ammonite-spark:0.14.0-RC8
   ```
   (From an Almond notebook, load `sh.almond::almond-spark:0.14.0-RC8` and use `NotebookSparkSession.builder()` instead.)

   Then create the `SparkSession` as usual:
   ```scala
   @ import org.apache.spark.sql._

   @ val spark = {
       AmmoniteSparkSession.builder()
         .master("local[*]") // or "spark://…", "yarn", …
         .getOrCreate()
     }
   ```

Why those JARs are excluded when loading `$SPARK_HOME/jars`:
- `scala-library-*`, `scala-reflect-*`, and `scala-compiler-*`: Ammonite and Almond already have their own Scala JARs on the classpath; loading a second copy from the distribution can cause version conflicts and serialization errors.
- `spark-repl_*`: Spark's own REPL JAR provides `org.apache.spark.repl.ExecutorClassLoader`. Omitting it lets *almond-spark* load its own `spark-stubs` JAR when needed and avoids conflicts with Ammonite's REPL. (Starting Ammonite with `--tmp-output-directory` lets Spark serve compiled REPL classes over its own RPC server via `spark.repl.class.outputDir` rather than over HTTP, so executors work cleanly even when `spark-repl_*.jar` remains in the cluster's Spark distribution.)

Setting `SPARK_HOME` does *not* add `$SPARK_HOME/jars` to the driver classpath automatically. To avoid running `interp.load.cp` in every session, you can put it in an Ammonite/Almond predef script or add the filtered JARs to the launch classpath.

### How `SPARK_HOME` and `SPARK_DIST_CLASSPATH` are handled

When `SPARK_HOME` is set (and non-empty), `AmmoniteSparkSession.builder()` changes how it computes the Spark and executor classpaths:

- **Spark JARs**: instead of resolving the loaded Spark modules and their transitive dependencies via Coursier, it collects the JARs from `$SPARK_HOME/jars` (replacing its `scala-library-*`, `scala-reflect-*`, and `scala-compiler-*` JARs with the ones already on the Ammonite/Almond classpath).
- **Skipping already-present modules**: if the distribution already provides `spark-yarn`, `spark-hive`, or `hadoop-yarn-server-web-proxy` on the driver classpath, *almond-spark* will not download them via Ivy.
- **`spark.yarn.jars`**: when master is `yarn`, `spark.yarn.jars` is set to the Spark JARs above, unless you already set `spark.yarn.jars` yourself (e.g. to JARs on HDFS or local paths on the YARN nodes) or disable it with `.sendSparkYarnJars(false)`.
- **`spark.jars`**: all JARs from `$SPARK_HOME/jars` and the session's Scala JARs are excluded from `spark.jars`, so only Ammonite/Almond runtime JARs and extra user dependencies (loaded via `//> using dep` or `interp.load.cp`) are shipped to executors. You can further customize this with `.ignoreJars(...)`, `.keepJars(...)`, or `.sendSparkJars(false)`.
- **`SPARK_DIST_CLASSPATH`**: if you use a Hadoop-free Spark distribution where Hadoop JARs live outside `$SPARK_HOME/jars` and are listed in `SPARK_DIST_CLASSPATH` (including wildcard entries such as `/path/to/hadoop/*`), *almond-spark* expands `SPARK_DIST_CLASSPATH` when `SPARK_HOME` is set and excludes those JARs from `spark.jars` as well so they are not re-uploaded to executors. If those JARs are also needed on the driver, load them onto the driver classpath alongside `$SPARK_HOME/jars`.

### Loading `spark-defaults.conf`

Setting `SPARK_HOME` (or `SPARK_CONF_DIR`) does *not* automatically load `$SPARK_HOME/conf/spark-defaults.conf`. To load a `spark-defaults.conf` file, either:

- set `SPARK_CONF_DEFAULTS` in the environment to the path of the file (or `SPARK_CONF_DEFAULTS_<major><minor>`, e.g. `SPARK_CONF_DEFAULTS_35` for Spark 3.5.x — if both are set, the version-specific file is loaded second and overrides shared keys); or
- call `.loadConf("/path/to/spark-defaults.conf")` on the builder (optionally passing `ignore = Set("...")` to skip specific keys).

`AmmoniteSparkSession.builder()` also picks up `SPARK_MASTER` as the default master (overridable via `.master(...)`) and, on YARN, `SPARK_YARN_QUEUE` as the default `spark.yarn.queue`.

## Using with Spark Connect

> [!WARNING]
> Spark Connect support is new and experimental. Its behavior may change in future
> releases, and some features may not work as expected yet. Please
> [report](https://github.com/almond-sh/almond-spark/issues) any issue you run into.

With [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html), the
Ammonite process is no longer the Spark driver: it runs a thin gRPC client that talks to a server
hosting the driver. Use `sh.almond::ammonite-spark-connect` rather than `sh.almond::ammonite-spark`
for that, in a session that has *no* classic `spark-sql` in it - the Connect client and classic
Spark can't share a class path, as both define `org.apache.spark.sql.SparkSession`.

Assuming a Connect server is listening on `sc://localhost:15002`,
```scala
@ //> using dep org.apache.spark::spark-connect-client-jvm:3.5.8
@ //> using dep sh.almond::ammonite-spark-connect:0.14.0-RC8

@ import org.apache.spark.sql._

@ val spark = {
    AmmoniteSparkConnectSession.builder()
      .remote("sc://localhost:15002")
      .getOrCreate()
  }

@ val n = spark.range(100).count()
```

`ammonite-spark-connect` doesn't pull a Connect client itself: load the one of your choice, as
above. Clients from 3.5.1 on are supported (3.5.0 can't be used from Maven, and 3.4 doesn't allow
running classes compiled at the prompt). The Spark 4.x clients are supported too. They're Scala
2.13 only, and built with recent Scala 2.13 versions (2.13.16 for Spark 4.0, 2.13.17 for 4.1,
2.13.18 for 4.2), so Ammonite has to run on that Scala version or a later one. For UDFs to work,
the Connect server should run on the same Scala version as Ammonite too. See
[CONNECT.md](CONNECT.md#spark-35-and-spark-4) for more details.

The endpoint defaults to the `SPARK_REMOTE` environment variable if `.remote(…)` isn't called.
`.config("key", "value")`, `.appName(…)` and `.master(…)` are accepted like on
`AmmoniteSparkSession.builder()`, although the last two are no-ops - where the application runs is
a server side concern under Connect.

What the builder does on top of `SparkSession.builder()` of the Connect client:

- it registers a class finder, so that the classes compiled at the Ammonite prompt are uploaded to
  the server as artifacts. Unlike the `AmmoniteClassFinder` of `spark-connect-client-jvm`, it only
  ever sends a given class once - the client asks its class finders for classes on *every* action,
  and uploads whatever it gets back;

- it uploads the JARs loaded in the session to the server, both the ones already there when the
  session is created and the ones added later on with `//> using dep …`, so that a dependency
  loaded mid-session can be used inside a UDF. The JARs of `spark-connect-client-jvm` itself are
  left out, the server has a Spark of its own. `.sendJars(false)`, `.ignoreJars(…)` and
  `.keepJars(…)` control that;

- it stops the session when Ammonite exits.

Note that the RDD API is not available under Connect: there is no `SparkContext`, so
`sc.parallelize`, accumulators and broadcast variables have no equivalent. Use the `Dataset` /
`DataFrame` API and UDFs instead.

As with classic Spark, start Ammonite with `--class-based`. Case classes defined at the prompt can
then be used as `Dataset` elements as is: the Connect client recognizes the classes Ammonite
generates for each command, and finds the instance enclosing them by itself. Case classes defined
in a predef or a script aren't recognized that way, and still need the
`OuterScopes.addOuterScope(this)` call described [below](#getting-orgapachesparksqlanalysisexception-when-calling-tods).

## Using with Kubernetes (experimental)

> [!WARNING]
> Kubernetes support is **new and experimental**. It is only tested in a limited setup (see below), it may not work with your cluster yet, and how it is set up may change in future versions. Please [report issues](https://github.com/almond-sh/almond-spark/issues) if you try it.

*almond-spark* can run Spark executors as pods in a Kubernetes cluster, in [client mode](https://spark.apache.org/docs/latest/running-on-kubernetes.html#client-mode): the Ammonite session or Almond kernel is the driver, and the executor pods connect back to it.

It is only tested with a [provided Spark distribution](#using-a-provided-spark-distribution), so set it up as described in that section first (set `SPARK_HOME`, load `$SPARK_HOME/jars` on the driver classpath, start Ammonite with `--tmp-output-directory`). Then set the master to `k8s://…` when building the session, and pass the executor image:
```scala
@ val spark = {
    AmmoniteSparkSession.builder()
      .master("k8s://https://<api-server-host>:<port>")
      .config("spark.kubernetes.container.image", "<executor-image>")
      .config("spark.driver.host", "<address-the-pods-can-reach-the-driver-at>")
      .config("spark.executor.instances", "2")
      .config("spark.executor.memory", "2g")
      .getOrCreate()
  }
```

Things to be aware of:
- **Executor image**: unlike with YARN, *almond-spark* does not send the Spark JARs to the executors: their classpath is the one of the image the pods run (`spark.kubernetes.container.image`). That image must ship the same Spark version (and Scala binary version) as the one loaded in the session. The tests build it from the very Spark distribution `SPARK_HOME` points to, with the `kubernetes/dockerfiles/spark/Dockerfile` that ships in it. JARs loaded in the session (via `//> using dep` or `interp.load.cp`) are still passed via `spark.jars`, and fetched by the executors from the driver.
- **Networking**: the executor pods must be able to reach the driver, so set `spark.driver.host` (or `SPARK_DRIVER_HOST` for the tests) to an address of the machine running Ammonite / Almond that's routable from the pods. When the driver itself runs in a pod, a headless service in front of it is the usual way to go (see the [Spark documentation](https://spark.apache.org/docs/latest/running-on-kubernetes.html#client-mode-networking)).
- **Credentials**: Spark reads the cluster credentials from the kubeconfig (`KUBECONFIG` or `~/.kube/config`), or from the service account when running in a pod. It needs to be allowed to create, watch and delete pods in the target namespace (`spark.kubernetes.namespace`).
- **Resources**: if the cluster can't schedule the executor pods (not enough memory or CPU, say), they stay pending, and Spark jobs wait for them rather than failing.

The [Spark on Kubernetes documentation](https://spark.apache.org/docs/latest/running-on-kubernetes.html) lists all the `spark.kubernetes.*` options. See [TESTS](TESTS.md) for how the Kubernetes tests run (single-node [kind](https://kind.sigs.k8s.io) cluster, executor image built from the distribution), and [INTERNALS](INTERNALS.md) for how the executor classpath is computed.

## Troubleshooting

### Getting `org.apache.spark.sql.AnalysisException` when calling `.toDS`

Since Spark 3.0, this shouldn't happen with case classes defined at the prompt: Spark recognizes
the classes Ammonite generates for each command (`ammonite.$sess.cmd…`), and finds the instance
enclosing them by itself. Case classes defined elsewhere, such as in a predef or a script, aren't
recognized that way. (Nor are the ones defined in Almond `0.14.0-RC8` to `0.14.0-RC14`, which
named its commands `cell…` rather than `cmd…`.)

For those, and with Spark 2.x, add `org.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this)` on the same lines as those where you define case classes involved, like
```scala
@ import spark.implicits._
import spark.implicits._

@ org.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this); case class Foo(id: String, value: Int)
defined class Foo

@ val ds = List(Foo("Alice", 42), Foo("Bob", 43)).toDS
ds: Dataset[Foo] = [id: string, value: int]
```

## Compatibility

ammonite-spark relies on the API of Ammonite, which undergoes
non backward compatible changes from time to time. The following table lists
which versions of Ammonite ammonite-spark is built against - so is compatible
with for sure.

| ammonite-spark   | Ammonite | almond |
|------------------|----------|--------|
| `0.1.2`, `0.1.3` | `1.3.2`  |        |
| `0.2.0`          | `1.5.0`  | `0.2.0` |
| `0.3.0`          | `1.6.3`  | `0.3.0` |
| `0.4.0`          | `1.6.5`  | `0.4.0` |
| `0.4.1`          | `1.6.6`  | `0.5.0` |
| `0.4.2`          | `1.6.7`  | `0.5.0` |
| `0.5.0`          | `1.6.9-8-2a27ffe`  | `0.6.0` |
| `0.6.0`, `0.6.1` | `1.6.9-15-6720d42`  | `0.7.0`, `0.8.0` |
| `0.7.0`          | `1.7.1`  | `0.8.1` |
| `0.7.1`          | `1.7.3-3-b95f921`  |         |
| `0.7.2`          | `1.7.4`  | `0.8.2`, `0.8.3` |
| `0.8.0`          | `1.8.1`  |         |
| `0.9.0`          | `2.0.4`  |         |
| `0.10.0`          | `2.1.4`  | `0.10.0` |
| `0.10.1`          | `2.1.4`  | `0.10.1` |
| `0.11.0`          | `2.3.8-36-1cce53f3`  | `0.11.0` |
| `0.12.0`          | `2.3.8-122-9be39deb`  | skipped |
| `0.13.0`          | `2.5.4-8-30448e49` | `0.13.0` |
| `0.13.1`          | `2.5.4-13-1ebd00a6` | `0.13.1` |
| `0.13.2`          | `2.5.4-14-dc4c47bc` | |
| `0.13.3`          | `2.5.4-26-9cd15abe` | |
| `0.13.4`          | `2.5.5-11-626c15b0` | |
| `0.13.5`          | `2.5.5-17-df243e14` | `0.13.2`, `0.13.3` |
| `0.13.6`          | `2.5.6` | `0.13.4`, `0.13.5` |
| `0.13.7`          | `3.0.0-M0-14-c12b6a59` | `0.13.6`, `0.13.7` |
| `0.13.8`          | `3.0.0-M0-17-e7a04255` | `0.13.8` |
| `0.13.9`          | `3.0.0-M0-17-e7a04255` | `0.13.9` to `0.13.14` |
| `0.13.10`, `0.13.11` | `3.0.0-M0-23-f664d7ef` | |
| `0.13.12`         | `3.0.0-M0-23-f664d7ef` | `0.14.0-RC1` to `0.14.0-RC3` |
| `0.14.0-RC8`      | `3.0.0-M0-41-26a93d9c` (\*) | `0.14.0` to `0.14.1-11` |

(\*) Built against a temporary Almond fork of Ammonite (`sh.almond.tmp.ammonite`) rather than
`com.lihaoyi` artifacts. It is known to work with upstream Ammonite `3.0.0-M0-60-89836cd8`, as
used in the [quick start](#quick-start).

The almond column lists the almond versions that depend on each ammonite-spark version.
See the [releases page](https://github.com/almond-sh/almond-spark/releases) for all versions.

## Contributing

almond-spark is built with [Mill](https://mill-build.org). Compile all modules with
```
$ ./mill __.compile
```
and publish them locally (to `~/.ivy2/local`), to try them from Ammonite or Almond, with
```
$ ./mill __.publishLocal
```
See [TESTS.md](TESTS.md) for how to run the tests, locally or against standalone and YARN clusters,
and [INTERNALS.md](INTERNALS.md) for how the driver and executor classpaths are handled.

## License

almond-spark is released under the [MIT license](LICENSE).
