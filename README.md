# almond-spark

[![CI](https://github.com/almond-sh/almond-spark/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/almond-sh/almond-spark/actions/workflows/ci.yml?query=branch%3Amain)
[![Maven Central](https://img.shields.io/maven-central/v/sh.almond/almond-spark_2.13?label=Maven%20Central)](https://central.sonatype.com/artifact/sh.almond/almond-spark_2.13)
[![Scala 2.12 | 2.13](https://img.shields.io/badge/Scala-2.12%20%7C%202.13-dc322f?logo=scala&logoColor=white)](#compatibility)
[![Apache Spark 2.4 | 3.x | 4.x](https://img.shields.io/badge/Apache%20Spark-2.4%20%7C%203.x%20%7C%204.x-e25a1c?logo=apachespark&logoColor=white)](#compatibility)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue)](LICENSE)

Run [Apache Spark](https://spark.apache.org/) interactively from [Almond](https://almond.sh) Jupyter notebooks — and from the [Almond fork of Ammonite](https://github.com/almond-sh/Ammonite) (which replaces the discontinued upstream `com-lihaoyi/Ammonite`).

*almond-spark* passes compiled notebook cell classes, dynamically loaded dependencies, and configuration to a `SparkSession`, and adds notebook-friendly features such as live stage progress bars, Spark UI links, HTML DataFrame tables, SQL cell magics, job cancellation on cell interrupt, and log streaming — letting you drive Spark just as you would from a [spark-shell](https://spark.apache.org/docs/latest/quick-start.html#interactive-analysis-with-the-spark-shell).

It is published as several modules under the `sh.almond` organization:

| Module | Use from | Entry point |
|--------|----------|-------------|
| `almond-spark` | [Almond](https://github.com/almond-sh/almond) notebooks | `NotebookSparkSession.builder()`, and `%%sql` / `%%sparksql` cell magics in Almond's [Toree](https://toree.apache.org) compatibility mode |
| `ammonite-spark-connect` | Almond or Ammonite, with [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) *(experimental)* | `AmmoniteSparkConnectSession.builder()` |
| `ammonite-spark` | [Almond fork of Ammonite](https://github.com/almond-sh/Ammonite) REPL and scripts (core module) | `AmmoniteSparkSession.builder()` |

The sections below focus on Almond notebooks. See [Using from Ammonite](#using-from-ammonite) at the end for standalone Ammonite REPL and script usage.

<details>
<summary><strong>Table of contents</strong></summary>

- [Quick start](#quick-start)
- [`NotebookSparkSession` vs `SparkSession`](#notebooksparksession-vs-sparksession)
  - [Progress bars](#progress-bars)
  - [Spark UI link](#spark-ui-link)
  - [Spark logs](#spark-logs)
  - [Syncing dependencies and filtering JARs](#syncing-dependencies-and-filtering-jars)
- [Displaying DataFrames as HTML tables](#displaying-dataframes-as-html-tables)
- [Toree `%%sql` cell magics](#toree-sql-cell-magics)
- [PySpark in `%%python` cells](#pyspark-in-python-cells) *(experimental)*
- [Cluster managers and Hive](#cluster-managers-and-hive)
  - [Standalone cluster](#standalone-cluster)
  - [YARN cluster](#yarn-cluster)
  - [Hive support](#hive-support)
  - [Kubernetes (experimental)](#kubernetes-experimental)
- [Using a provided Spark distribution](#using-a-provided-spark-distribution)
  - [How `SPARK_HOME` and `SPARK_DIST_CLASSPATH` are handled](#how-spark_home-and-spark_dist_classpath-are-handled)
  - [Loading `spark-defaults.conf`](#loading-spark-defaultsconf)
- [Using with Spark Connect](#using-with-spark-connect) *(experimental)*
- [Troubleshooting](#troubleshooting)
- [Compatibility](#compatibility)
- [Using from Ammonite](#using-from-ammonite)
  - [Ammonite REPL](#ammonite-repl)
  - [Ammonite scripts](#ammonite-scripts)
- [Contributing](#contributing)
- [License](#license)

</details>

## Quick start

In an [Almond](https://almond.sh) notebook running on Scala 2.12 or 2.13 (the Scala versions supported for now), load the Spark 2.4, 3.x, or 4.x version of your choice along with `almond-spark`:

```scala
//> using dep org.apache.spark::spark-sql:4.2.0
//> using dep sh.almond::almond-spark:0.16.0
```
(Note the two `::` before `spark-sql` and `almond-spark`, as these are Scala dependencies.)

The examples in this README use Spark 4.2 (supported since `almond-spark` `0.16.0`), which requires Java 17 or later and a recent Scala 2.13 version (`2.13.18` for Spark 4.2, `2.13.17` for 4.1, `2.13.16` for 4.0). On Scala 2.12, older Scala 2.13 versions, or Java 8 / 11, load a Spark 3.x version instead (for example `org.apache.spark::spark-sql:3.5.8`).

Pick the `almond-spark` version matching your Almond version (`0.16.0` for Almond `0.16.0`; see the [compatibility table](#compatibility)), and see the [Almond Spark documentation](https://almond.sh/docs/usage-spark) for kernel installation details.

> [!NOTE]
> On Java 17 or later, **both Spark 3.x and Spark 4.x** access JDK internals that require `--add-opens` JVM options (`spark-submit` and `spark-shell` add them automatically, whereas Almond runs Spark inside the kernel JVM). With the newer Almond launcher, pass them in the first cell with `//> using javaOpt` or at install time with `--java-opt`; with the former launcher, pass them via `JDK_JAVA_OPTIONS` (e.g. via `--env` when installing the kernel or in `kernel.json`). Spark 2.4 requires Java 8 and Scala 2.12.

<details>
<summary>Required <code>--add-opens</code> options on Java 17+</summary>

```scala
//> using javaOpt "--add-opens=java.base/java.lang=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.io=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.net=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.nio=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.util=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/sun.security.action=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
```

</details>

Then create a `SparkSession` using `NotebookSparkSession.builder()` instead of `SparkSession.builder()`:

```scala
import org.apache.spark.sql._

val spark = NotebookSparkSession.builder()
  .master("local[*]")
  .getOrCreate()
```

The builder returned by `NotebookSparkSession.builder()` extends `SparkSession.builder()`, so you can call `.appName("foo")`, `.config("key", "value")`, `.enableHiveSupport()`, etc. on it as usual.

By default, *almond-spark* does *not* require a local Spark distribution: the driver and executor classpaths are managed directly from the notebook via `//> using dep …` directives. If you already have a Spark distribution installed, you can use it via `SPARK_HOME` instead — see [Using a provided Spark distribution](#using-a-provided-spark-distribution). See [Cluster managers and Hive](#cluster-managers-and-hive) for connecting to standalone, YARN, and Kubernetes clusters, and [INTERNALS.md](INTERNALS.md) for how the driver and executor classpaths are computed.

You can then run Spark calculations in subsequent cells:

```scala
def sc = spark.sparkContext // 'def' recommended over 'val', to work around SparkContext Java serialization issues

val rdd = sc.parallelize(1 to 100, 10)
val n = rdd.map(_ + 1).sum()
```

Or using DataFrames (with HTML table rendering via [almond.spark.syntax](#displaying-dataframes-as-html-tables)):

```scala
import almond.spark.syntax._

val df = spark.range(100).toDF("n")
df.render()
```

## `NotebookSparkSession` vs `SparkSession`

The builder returned by `NotebookSparkSession.builder()` extends `AmmoniteSparkSessionBuilder` (which extends `SparkSession.Builder`). On top of what `SparkSession.builder()` does, it:

- **Spark UI link**: displays a link to the Spark UI in cell output (and picks an available port starting from `4040` if `spark.ui.port` is not set)
- **Live stage progress bars**: displays stage progress bars in cell outputs (and disables Spark's console progress bars)
- **Spark log streaming**: streams logs from the configured log4j / log4j2 log file (when present)
- **YARN support**: when master is `yarn`, loads `spark-yarn` and `hadoop-yarn-server-web-proxy` when not already on the classpath, sets `spark.yarn.jars` (unless already set), sets `spark.yarn.queue` from `SPARK_YARN_QUEUE` (if set), and adds the Hadoop/YARN configuration directory (`HADOOP_CONF_DIR`, `YARN_CONF_DIR`, or `/etc/hadoop/conf`) to the classpath if `core-site.xml` is not already there
- **Hive support**: when `"spark.sql.catalogImplementation"` is `"hive"` (e.g. via `.enableHiveSupport()`), loads `spark-hive` when not already on the classpath, and adds `HIVE_CONF_DIR` to the classpath if `hive-site.xml` is not already there
- **Automatic JAR shipping**: adds the JARs loaded in the session to `spark.jars` (appending to any user-specified `spark.jars`, excluding Spark modules, their transitive dependencies, and JDK JARs; handles JARs embedded in coursier `--standalone` / `--hybrid` Almond launchers, and automatically ships dependencies added later in the session)
- **REPL class serving**: exposes the classes compiled from notebook cells to Spark executors via `spark.repl.class.outputDir` (when the kernel is configured with an output directory) or via an embedded HTTP class server whose address is passed in `spark.repl.class.uri` (port configurable via `spark.repl.class.port`)
- **Defaults and config files**: sets `spark.submit.deployMode` to `client`, picks up `SPARK_MASTER` as the default master, and loads config files referenced by `SPARK_CONF_DEFAULTS` / `SPARK_CONF_DEFAULTS_<major><minor>`
- **Job cancellation on interrupt**: cancels running Spark jobs when a cell is interrupted in Almond (or on `Ctrl-C` in Ammonite), matching `spark-shell`
- **Automatic cleanup**: stops the `SparkSession` automatically when the kernel exits

See [INTERNALS.md](INTERNALS.md) for more details about how the driver and executor classpaths are computed.

### Progress bars

`NotebookSparkSession` displays live progress bars for Spark stages in cell outputs by default. They use inline styles that adapt to JupyterLab's light and dark themes (with fallbacks for other front-ends), showing completed and running tasks per stage, and clear themselves a few seconds after a stage completes.

Configure them on the builder with `.progress(...)`:

```scala
val spark = NotebookSparkSession.builder()
  .master("local[*]")
  .progress(enable = true, keep = false, useBars = true)
  .getOrCreate()
```

- `enable` (default `true`): whether to show stage progress in cell outputs
- `keep` (default `false`): whether to keep the progress indicator after a stage finishes instead of clearing it after a few seconds
- `useBars` (default `true`): whether to render graphical progress bars (`true`) or plain text percentages (`false`)

### Spark UI link

When the session is created, `NotebookSparkSession` displays a **Spark UI** link in the cell output.

- If `spark.ui.port` is not explicitly configured, *almond-spark* picks the first available port starting from `4040`.
- If `spark.ui.reverseProxy` is `true` and `spark.ui.reverseProxyUrl` is set, the link points to `<spark.ui.reverseProxyUrl>/proxy/<applicationId>` instead of the direct `uiWebUrl`.

### Spark logs

When Spark's log4j 1.x or log4j 2 configuration writes logs to a file, `NotebookSparkSession` detects that file automatically and can stream it to:

- **The browser developer console** (enabled by default when a log file is found): control with `.logsInDeveloperConsole(true)` or `.logsInDeveloperConsole(false)`. Note that browser console streaming relies on the classic Jupyter Notebook (< 7) JavaScript comm API and does not run in JupyterLab or Notebook >= 7.
- **The kernel's stderr output** (disabled by default): enable with `.logsInKernelOutput(true)` or by setting the environment variable `ALMOND_SPARK_LOGS_IN_KERNEL_OUTPUT=1` (or `true`).

### Syncing dependencies and filtering JARs

Since `0.14.0-RC1`, dependencies loaded via `//> using dep …` (or `interp.load.cp(…)`) *after* the `SparkSession` has been created are sent to the Spark executors automatically. With earlier versions, you had to call `NotebookSparkSession.sync()` after loading them; that method is now deprecated and no longer needed in notebooks.

You can control which JARs *almond-spark* sends to Spark executors via builder methods:

- `.sendSparkJars(false)`: do not populate `spark.jars` or ship mid-session JARs
- `.sendSparkYarnJars(false)`: do not populate `spark.yarn.jars` on YARN
- `.ignoreJars(Set(uri1, uri2))`: exclude specific JAR URIs from `spark.jars`
- `.keepJars(uri => ...)`: keep only JAR URIs matching the given predicate in `spark.jars`
- `.sendSourceJars(true)`: include `-sources.jar` files (excluded by default)

## Displaying DataFrames as HTML tables

*almond-spark* (since `0.14.0-RC6`) can display a `DataFrame` as an HTML table in the notebook rather than as the plain-text output of `df.show()`. Import `almond.spark.syntax._`, then call `.render()` on the `DataFrame`:

```scala
import almond.spark.syntax._

val df = spark.range(100).toDF("n")

df.render()           // HTML table of the first 10 rows
df.render(limit = 20) // HTML table of the first 20 rows
```

`render` returns an `almond.display.Html`, which is displayed as the cell output when it is the last expression of a cell. To display it from elsewhere in a cell, call `.display()` on it. For a typed `Dataset[T]`, call `.toDF` first (`ds.toDF.render()`).

Only the first `limit` rows are fetched (via `Dataset#take`); binary, array, map, and struct values are formatted readably, and all cell values are HTML-escaped.

The [`%%sql` / `%%sparksql` cell magics](#toree-sql-cell-magics) display their results in the same way.

Importing `almond.spark.syntax._` also adds convenience methods on Almond's `kernel` (`kernel.sparkSession`, `kernel.sparkContext`, and `kernel.sparkConf`), matching Apache Toree's kernel API.

## Toree `%%sql` cell magics

When Almond runs in its [Apache Toree](https://toree.apache.org) compatibility mode, `almond-spark` can handle the `%%sql` and `%%sparksql` cell magics of Toree. Register them in a setup cell or predef script:

```scala
almond.spark.ToreeSql.setup()
```

Once a `spark` `SparkSession` is defined in the notebook, cells starting with `%%sql` or `%%sparksql` run the rest of their content with `spark.sql(...)` and display the first rows of the result as an HTML table:

```sql
%%sql
SELECT id, id * 2 AS doubled FROM range(5)
```

By default, up to `10` rows are displayed. You can change the limit with:

```scala
almond.spark.ToreeSql.sqlLimit = 20
```

These magics used to be in a separate `almond-toree-spark` module, which isn't published anymore. Load `almond-spark` instead.

## PySpark in `%%python` cells

> [!WARNING]
> PySpark support is new and experimental, and available in versions after `0.16.0`. Please [report](https://github.com/almond-sh/almond-spark/issues) any issue you run into.

[almond-scalapy](https://github.com/almond-sh/almond-scalapy) adds `%%python` cells to Almond, that run Python in the kernel process via [ScalaPy](https://scalapy.dev). `NotebookSparkSession.initPySpark` makes the `SparkSession` created from Scala available to them, as PySpark `spark` and `sc` objects:

```scala
//> using dep org.apache.spark::spark-sql:3.5.8
//> using dep sh.almond::almond-spark:<version>
//> using dep me.shadaj::scalapy-core:0.5.2
//> using dep sh.almond::almond-scalapy:0.16.0

import org.apache.spark.sql._

val spark = NotebookSparkSession.builder()
  .master("local[*]")
  .getOrCreate()

almond.scalapy.initPython()
NotebookSparkSession.initPySpark(spark)
```

```python
%%python
df = spark.range(10).selectExpr("id", "id * 2 AS doubled")
df.createOrReplaceTempView("doubled")
df.toPandas()
```

```scala
spark.table("doubled").count() // 10

import spark.implicits._
import org.apache.spark.sql.PySparkInterop._
val people = Seq(("alice", 30), ("bob", 17)).toDF("name", "age")
```

```python
%%python -i people -o adults:DataFrame
adults = people.filter("age >= 18")
```

```scala
adults.count() // 1
```

The Python environment ScalaPy uses (the active virtual environment, or the `python3` of the `PATH`, see [almond-scalapy](https://github.com/almond-sh/almond-scalapy#python-environment-detection)) needs the PySpark version matching the Spark version of the session, like `pip install pyspark==3.5.8`. If PySpark isn't installed there, the `python` directory of the Spark distribution at `SPARK_HOME` is used instead.

- **One session**: Python and Scala share the same `SparkSession`, in the same JVM — temporary views, cached data, configuration, and UDFs (Scala, Python, or pandas ones) registered from either side are visible from the other, and the jobs started from Python get [progress bars](#progress-bars) like the others
- **Values**: the `-i` / `-o` options of `%%python` cells pass values between Scala and Python, like `%%python -o total:Long` to get a `total` computed in Python as a Scala `Long`
- **DataFrames**: once `org.apache.spark.sql.PySparkInterop._` is imported, `-i` also passes Scala DataFrames and Datasets to Python as PySpark DataFrames, and `-o name:DataFrame` gets PySpark DataFrames back as Scala ones. Both sides use the same JVM objects, nothing is copied. `PySparkInterop.toPython` / `PySparkInterop.fromPython` do the same from Scala code
- **Names and sessions**: `initPySpark(session, sessionName = "spark", contextName = "sc")` binds `session` (the active one by default) under other names. Call it again after creating a new session, to have Python use it
- **Python workers**: Python functions (UDFs, RDD lambdas, …) run in Python worker processes that the executors launch. With a `local` master, they use the same Python as the kernel. Otherwise, the executors need a Python with the same PySpark version installed, picked with the `spark.pyspark.python` configuration or the `PYSPARK_PYTHON` environment variable as with `spark-submit`
- Don't create a `SparkSession` from Python before calling `initPySpark`: PySpark would start a JVM of its own for it

`initPySpark` starts a [Py4J](https://www.py4j.org) server in the kernel JVM, that PySpark connects to (see [INTERNALS.md](INTERNALS.md#how-does-pyspark-use-the-session-created-from-scala)). From Ammonite, call `AmmoniteSparkSession.initPySpark` after `almond.scalapy.Ammonite.initPython()`, from [ammonite-scalapy](https://github.com/almond-sh/almond-scalapy#python-commands-in-ammonite). Spark Connect sessions aren't supported: from Python, connect to the same server with PySpark's own `SparkSession.builder.remote(…)` instead.

## Cluster managers and Hive

### Standalone cluster

Set the master to `spark://…` when building the session:

```scala
val spark = NotebookSparkSession.builder()
  .master("spark://localhost:7077")
  .config("spark.executor.instances", "4")
  .config("spark.executor.memory", "2g")
  .getOrCreate()
```

Ensure the version of Spark running on the master and workers matches the one loaded in the notebook (via e.g. `//> using dep org.apache.spark::spark-sql:X.Y.Z`), and that the machine running the Almond kernel can reach and be reached by all nodes of the standalone cluster.

### YARN cluster

Set the master to `"yarn"` when building the session:

```scala
val spark = NotebookSparkSession.builder()
  .master("yarn")
  .config("spark.executor.instances", "4")
  .config("spark.executor.memory", "2g")
  .getOrCreate()
```

*almond-spark* automatically loads `spark-yarn` and `hadoop-yarn-server-web-proxy` (when not already present), sets `spark.yarn.jars`, and picks up `SPARK_YARN_QUEUE` as the default `spark.yarn.queue`.

Ensure the cluster configuration directory is set in `HADOOP_CONF_DIR` or `YARN_CONF_DIR` in the kernel's environment, or is available at `/etc/hadoop/conf` (containing `core-site.xml`, `hdfs-site.xml`, …). Also ensure the machine running the Almond kernel can act as the driver (it must be able to reach and be reached by the YARN nodes).

Before raising issues, make sure you know everything needed to get a working `spark-shell` against your cluster, and that the same configuration is passed to the `SparkSession` created from Almond.

### Hive support

Call `.enableHiveSupport()` (or `.config("spark.sql.catalogImplementation", "hive")`) on the builder:

```scala
val spark = NotebookSparkSession.builder()
  .master("local[*]") // or "yarn", "spark://…", …
  .enableHiveSupport()
  .getOrCreate()
```

*almond-spark* automatically loads `spark-hive` (if not already on the classpath) and adds `HIVE_CONF_DIR` to the classpath if `hive-site.xml` is not already present.

### Kubernetes (experimental)

> [!WARNING]
> Kubernetes support is **new and experimental**. It is only tested in a limited setup (see below), it may not work with your cluster yet, and how it is set up may change in future versions. Please [report issues](https://github.com/almond-sh/almond-spark/issues) if you try it.

*almond-spark* can run Spark executors as pods in a Kubernetes cluster in [client mode](https://spark.apache.org/docs/latest/running-on-kubernetes.html#client-mode): the Almond kernel is the driver, and the executor pods connect back to it.

It is only tested with a [provided Spark distribution](#using-a-provided-spark-distribution), so set that up first (set `SPARK_HOME`, load `$SPARK_HOME/jars` on the driver classpath, and make sure the kernel runs with a class output directory). Then set the master to `k8s://…` and pass the executor image:

```scala
val spark = NotebookSparkSession.builder()
  .master("k8s://https://<api-server-host>:<port>")
  .config("spark.kubernetes.container.image", "<executor-image>")
  .config("spark.driver.host", "<address-the-pods-can-reach-the-driver-at>")
  .config("spark.executor.instances", "2")
  .config("spark.executor.memory", "2g")
  .getOrCreate()
```

Things to be aware of:

- **Executor image**: unlike with YARN, *almond-spark* does not send the Spark JARs to the executors: their classpath is the one of the image the pods run (`spark.kubernetes.container.image`). That image must ship the same Spark version (and Scala binary version) as the one loaded in the session. The tests build it from the very Spark distribution `SPARK_HOME` points to, with the `kubernetes/dockerfiles/spark/Dockerfile` that ships in it. JARs loaded in the session (via `//> using dep` or `interp.load.cp`) are still passed via `spark.jars` and fetched by the executors from the driver.
- **Networking**: the executor pods must be able to reach the driver, so set `spark.driver.host` to an address of the machine running the Almond kernel that is routable from the pods. When the driver itself runs in a pod, a headless service in front of it is the usual way to go (see the [Spark documentation](https://spark.apache.org/docs/latest/running-on-kubernetes.html#client-mode-networking)).
- **Credentials**: Spark reads cluster credentials from kubeconfig (`KUBECONFIG` or `~/.kube/config`), or from the service account when running in a pod. It needs permission to create, watch, and delete pods in the target namespace (`spark.kubernetes.namespace`).
- **Resources**: if the cluster cannot schedule the executor pods (for example, not enough memory or CPU), they stay pending, and Spark jobs wait for them rather than failing.

The [Spark on Kubernetes documentation](https://spark.apache.org/docs/latest/running-on-kubernetes.html) lists all the `spark.kubernetes.*` options. See [TESTS.md](TESTS.md) for how the Kubernetes tests run (single-node [kind](https://kind.sigs.k8s.io) cluster, executor image built from the distribution), and [INTERNALS.md](INTERNALS.md) for how the executor classpath is computed.

## Using a provided Spark distribution

When a Spark distribution is already installed on the machine (for instance on a cluster edge node, EMR, Dataproc, a container image, or with a custom/vendored Spark build), you can use it instead of downloading Spark via `//> using dep org.apache.spark::spark-sql:…`.

1. Set the `SPARK_HOME` environment variable to the root of the Spark distribution (the directory containing `jars/`) in the Almond kernel's environment (for example in the `"env"` section of `kernel.json`, or in the environment where Jupyter starts):
   ```json
   "env": {
     "SPARK_HOME": "/path/to/spark-4.2.0-bin-hadoop3"
   }
   ```
2. Use an Almond kernel matching the Scala binary version (`2.12` or `2.13`) of the Spark distribution.
3. Load the JARs from `$SPARK_HOME/jars` onto the driver classpath instead of loading `spark-sql` via `//> using dep`, excluding the Scala JARs and `spark-repl_*.jar`:
   ```scala
   interp.load.cp(
     os.list(os.Path(sys.env("SPARK_HOME"), os.pwd) / "jars").filter { p =>
       val name = p.last
       name.endsWith(".jar") &&
       !name.startsWith("scala-library-") &&
       !name.startsWith("scala-reflect-") &&
       !name.startsWith("scala-compiler-") &&
       !name.startsWith("spark-repl_")
     }
   )
   ```
   ```scala
   //> using dep sh.almond::almond-spark:0.16.0

   import org.apache.spark.sql._

   val spark = NotebookSparkSession.builder()
     .master("local[*]") // or "spark://…", "yarn", "k8s://…", …
     .getOrCreate()
   ```

Why those JARs are excluded when loading `$SPARK_HOME/jars`:

- `scala-library-*`, `scala-reflect-*`, and `scala-compiler-*`: Almond already has its own Scala JARs on the classpath; loading a second copy from the distribution can cause version conflicts and serialization errors.
- `spark-repl_*`: Spark's own REPL JAR provides `org.apache.spark.repl.ExecutorClassLoader`. Omitting it lets *almond-spark* load its own `spark-stubs` JAR when needed and avoids conflicts with Almond's REPL. (When the kernel runs with an output directory, Spark serves compiled cell classes over its own RPC server via `spark.repl.class.outputDir` rather than over HTTP, so executors work cleanly even when `spark-repl_*.jar` remains in the cluster's Spark distribution.)

Setting `SPARK_HOME` does *not* add `$SPARK_HOME/jars` to the driver classpath automatically. To avoid running `interp.load.cp` in every notebook, put it in an Almond predef script or add the filtered JARs to the kernel's launch classpath.

### How `SPARK_HOME` and `SPARK_DIST_CLASSPATH` are handled

When `SPARK_HOME` is set (and non-empty), `NotebookSparkSession.builder()` changes how it computes the Spark and executor classpaths:

- **Spark JARs**: instead of resolving the loaded Spark modules and their transitive dependencies via Coursier, it collects the JARs from `$SPARK_HOME/jars` (replacing its `scala-library-*`, `scala-reflect-*`, and `scala-compiler-*` JARs with the ones already on the Almond classpath when they are separate JARs).
- **Skipping already-present modules**: if the distribution already provides `spark-yarn`, `spark-hive`, or `hadoop-yarn-server-web-proxy` on the driver classpath, *almond-spark* will not download them via Ivy.
- **`spark.yarn.jars`**: when master is `yarn`, `spark.yarn.jars` is set to the Spark JARs above, unless you already set `spark.yarn.jars` yourself (e.g. to JARs on HDFS or local paths on the YARN nodes) or disable it with `.sendSparkYarnJars(false)`.
- **`spark.jars`**: all JARs from `$SPARK_HOME/jars` and the session's Scala JARs are excluded from `spark.jars`, so only Almond/Ammonite runtime JARs and extra user dependencies (loaded via `//> using dep` or `interp.load.cp`) are shipped to executors. You can further customize this with `.ignoreJars(...)`, `.keepJars(...)`, or `.sendSparkJars(false)`.
- **`SPARK_DIST_CLASSPATH`**: if you use a Hadoop-free Spark distribution where Hadoop JARs live outside `$SPARK_HOME/jars` and are listed in `SPARK_DIST_CLASSPATH` (including wildcard entries such as `/path/to/hadoop/*`), *almond-spark* expands `SPARK_DIST_CLASSPATH` when `SPARK_HOME` is set and excludes those JARs from `spark.jars` as well so they are not re-uploaded to executors. If those JARs are also needed on the driver, load them onto the driver classpath alongside `$SPARK_HOME/jars`.

### Loading `spark-defaults.conf`

Setting `SPARK_HOME` (or `SPARK_CONF_DIR`) does *not* automatically load `$SPARK_HOME/conf/spark-defaults.conf`. To load a `spark-defaults.conf` file, either:

- set `SPARK_CONF_DEFAULTS` in the environment to the path of the file (or `SPARK_CONF_DEFAULTS_<major><minor>`, e.g. `SPARK_CONF_DEFAULTS_42` for Spark 4.2.x — if both are set, the version-specific file is loaded second and overrides shared keys); or
- call `.loadConf("/path/to/spark-defaults.conf")` on the builder (optionally passing `ignore = Set("...")` to skip specific keys).

`NotebookSparkSession.builder()` also picks up `SPARK_MASTER` as the default master (overridable via `.master(...)`) and, on YARN, `SPARK_YARN_QUEUE` as the default `spark.yarn.queue`.

## Using with Spark Connect

> [!WARNING]
> Spark Connect support is very new and experimental. Its behavior may change in future releases, and some features may not work as expected yet. Please [report](https://github.com/almond-sh/almond-spark/issues) any issue you run into.

With [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) (Spark >= 3.5), the Almond kernel is no longer the Spark driver: it runs a thin gRPC client that talks to a remote server hosting the driver. Use `sh.almond::ammonite-spark-connect` rather than `sh.almond::almond-spark` in a notebook that has *no* classic `spark-sql` in it — the Connect client and classic Spark cannot share a classpath, as they define conflicting Spark classes.

Assuming a Connect server is listening on `sc://localhost:15002`:

```scala
//> using dep org.apache.spark::spark-connect-client-jvm:4.2.0
//> using dep sh.almond::ammonite-spark-connect:0.16.0

import org.apache.spark.sql._

val spark = AmmoniteSparkConnectSession.builder()
  .remote("sc://localhost:15002")
  .getOrCreate()

val n = spark.range(100).count()
```

`ammonite-spark-connect` doesn't pull a Connect client itself: load the one of your choice, as above. Clients from 3.5.1 on are supported (3.5.0 can't be used from Maven, and 3.4 doesn't allow running classes compiled in cells). The Spark 4.x clients are supported too. They're Scala 2.13 only, and built with recent Scala 2.13 versions (2.13.16 for Spark 4.0, 2.13.17 for 4.1, 2.13.18 for 4.2), so the Almond kernel (or Ammonite) has to run on that Scala version or a later one. For UDFs to work, the Connect server should run on the same Scala version as the kernel too. See [CONNECT.md](CONNECT.md#spark-35-and-spark-4) for more details.

The endpoint defaults to the `SPARK_REMOTE` environment variable if `.remote(…)` is not called. `.config("key", "value")`, `.loadConf(…)` (and `SPARK_CONF_DEFAULTS` / `SPARK_CONF_DEFAULTS_<major><minor>`), `.appName(…)`, and `.master(…)` are accepted as on `NotebookSparkSession.builder()`, although `.appName(…)` and `.master(…)` are no-ops — where the application runs is a server-side concern under Connect.

What `AmmoniteSparkConnectSession.builder()` does on top of the Connect client's `SparkSession.builder()`:

- **Cell class upload**: registers a class finder so that classes compiled in notebook cells are uploaded to the server as artifacts. Unlike the `AmmoniteClassFinder` of `spark-connect-client-jvm`, it only ever sends a given class once — the client asks its class finders for classes on *every* action and uploads whatever it gets back
- **Session JAR upload**: uploads the JARs loaded in the session to the server, both those already present when the session is created and those added later with `//> using dep …` or `interp.load.cp`, so a dependency loaded mid-session can be used inside a UDF. The JARs of `spark-connect-client-jvm` itself are left out because the server has its own Spark. `.sendJars(false)`, `.ignoreJars(…)`, `.keepJars(…)`, and `.sendSourceJars(true)` control this
- **Operation interruption**: interrupts running server-side operations when a cell is interrupted in Almond (or on `Ctrl-C` in Ammonite)
- **Automatic cleanup**: stops the session when the kernel exits

Note that the RDD API is not available under Connect: there is no `SparkContext`, so `sc.parallelize`, accumulators, and broadcast variables have no equivalent. Use the `Dataset` / `DataFrame` API and UDFs instead.

Case classes defined in notebook cells can be used as `Dataset` elements as-is: the Connect client recognizes the classes generated for each cell and finds their enclosing instance automatically. Case classes defined in a predef or a script are not recognized that way and still need the `OuterScopes.addOuterScope(this)` call described [below](#getting-orgapachesparksqlanalysisexception-when-calling-tods).

## Troubleshooting

### Getting `org.apache.spark.sql.AnalysisException` when calling `.toDS`

Since Spark 3.0, this shouldn't happen with case classes defined in notebook cells: Spark recognizes the classes generated for each cell (`ammonite.$sess.cmd…`), and finds the instance enclosing them by itself. Case classes defined elsewhere, such as in a predef or a script, aren't recognized that way. (Nor are the ones defined in Almond `0.14.0-RC8` to `0.14.0-RC14`, which named its cells `cell…` rather than `cmd…`.)

For those, and with Spark 2.x, add `org.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this)` in the same cell (or script block) where you define the case classes involved:

```scala
import spark.implicits._

org.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this)
case class Foo(id: String, value: Int)

val ds = List(Foo("Alice", 42), Foo("Bob", 43)).toDS
```

## Compatibility

### Spark, Scala, and Java

| Apache Spark | Scala | Java | Modes |
|--------------|-------|------|-------|
| `4.x` (`4.0` – `4.2`) | `2.13` (`2.13.16+` / `.17+` / `.18+`) | `17+` (with `--add-opens`) | Classic & Spark Connect (`almond-spark` `0.16.0+`) |
| `3.x` (`3.0` – `3.5`) | `2.12`, `2.13` | `8` / `11` (`17+` with `--add-opens`) | Classic; Spark Connect with client `3.5.1+` |
| `2.4` | `2.12` | `8` | Classic only |

### Almond and Ammonite releases

*almond-spark* relies on the APIs of Almond and Ammonite, which undergo non-backward-compatible changes from time to time. All modules (`almond-spark`, `ammonite-spark`, and `ammonite-spark-connect`) are published together under the same version. The table below lists which Almond and Ammonite versions each release is built against (newest first):

| almond-spark | almond | Ammonite |
|--------------|--------|----------|
| `0.16.0` | `0.16.0` | `3.1.1` (\*\*) |
| `0.14.0-RC8` | `0.14.0` to `0.14.1-11` | `3.0.0-M0-41-26a93d9c` (\*) |
| `0.13.12` | `0.14.0-RC1` to `0.14.0-RC3` | `3.0.0-M0-23-f664d7ef` |
| `0.13.10`, `0.13.11` | | `3.0.0-M0-23-f664d7ef` |
| `0.13.9` | `0.13.9` to `0.13.14` | `3.0.0-M0-17-e7a04255` |

(\*) Built against an earlier Almond fork of Ammonite (`sh.almond.tmp.ammonite`) rather than `com.lihaoyi` artifacts (and known to work with `3.0.0-M0-60-89836cd8`).

(\*\*) Upstream [com-lihaoyi/Ammonite](https://github.com/com-lihaoyi/Ammonite) has been discontinued; since `0.16.0`, *almond-spark* builds against the maintained [Almond fork of Ammonite](https://github.com/almond-sh/Ammonite) (`sh.almond.ammonite`). `0.16.0` is also the first release supporting Spark 4.x.

<details>
<summary>Older releases (<code>0.1.2</code> – <code>0.13.8</code>)</summary>

| almond-spark | almond | Ammonite |
|--------------|--------|----------|
| `0.13.8` | `0.13.8` | `3.0.0-M0-17-e7a04255` |
| `0.13.7` | `0.13.6`, `0.13.7` | `3.0.0-M0-14-c12b6a59` |
| `0.13.6` | `0.13.4`, `0.13.5` | `2.5.6` |
| `0.13.5` | `0.13.2`, `0.13.3` | `2.5.5-17-df243e14` |
| `0.13.4` | | `2.5.5-11-626c15b0` |
| `0.13.3` | | `2.5.4-26-9cd15abe` |
| `0.13.2` | | `2.5.4-14-dc4c47bc` |
| `0.13.1` | `0.13.1` | `2.5.4-13-1ebd00a6` |
| `0.13.0` | `0.13.0` | `2.5.4-8-30448e49` |
| `0.12.0` | skipped | `2.3.8-122-9be39deb` |
| `0.11.0` | `0.11.0` | `2.3.8-36-1cce53f3` |
| `0.10.1` | `0.10.1` | `2.1.4` |
| `0.10.0` | `0.10.0` | `2.1.4` |
| `0.9.0` | | `2.0.4` |
| `0.8.0` | | `1.8.1` |
| `0.7.2` | `0.8.2`, `0.8.3` | `1.7.4` |
| `0.7.1` | | `1.7.3-3-b95f921` |
| `0.7.0` | `0.8.1` | `1.7.1` |
| `0.6.0`, `0.6.1` | `0.7.0`, `0.8.0` | `1.6.9-15-6720d42` |
| `0.5.0` | `0.6.0` | `1.6.9-8-2a27ffe` |
| `0.4.2` | `0.5.0` | `1.6.7` |
| `0.4.1` | `0.5.0` | `1.6.6` |
| `0.4.0` | `0.4.0` | `1.6.5` |
| `0.3.0` | `0.3.0` | `1.6.3` |
| `0.2.0` | `0.2.0` | `1.5.0` |
| `0.1.2`, `0.1.3` | | `1.3.2` |

</details>

The `almond` column lists the Almond versions that depend on each `almond-spark` version. See the [releases page](https://github.com/almond-sh/almond-spark/releases) for all versions.

## Using from Ammonite

The core `ammonite-spark` module can also be used directly from the standalone Ammonite REPL or Ammonite scripts, without Almond.

> [!NOTE]
> Upstream [com-lihaoyi/Ammonite](https://github.com/com-lihaoyi/Ammonite) has been discontinued. *almond-spark* now uses the [Almond fork of Ammonite](https://github.com/almond-sh/Ammonite), published under `sh.almond.ammonite`.

### Ammonite REPL

Start Ammonite with `--class-based`, using Scala 2.12 or 2.13. The `--tmp-output-directory` option is also recommended, especially in tight network environments (Kubernetes, …), so Spark serves compiled REPL classes over its own RPC server via `spark.repl.class.outputDir` instead of an HTTP class server.

Launch the [Almond fork of Ammonite](https://github.com/almond-sh/Ammonite) with [coursier](https://github.com/coursier/coursier) (Spark 4.x needs `--jvm 17` or later; use `--jvm 11` instead for Spark 3.x — on Java 17+, also pass the `--add-opens` options listed in [Quick start](#quick-start) via `--java-opt` or `JDK_JAVA_OPTIONS`):

```bash
cs launch --jvm 17 --scala 2.13.18 \
  sh.almond.ammonite::ammonite:3.1.1 \
  sh.almond.ammonite::ammonite-compiler:3.1.1 \
  -- --class-based --tmp-output-directory
```

Or if you have a launcher installed (for example via `cs bootstrap`), run:

```bash
amm --class-based --tmp-output-directory
```

*(Note: `//> using dep …` directives in Ammonite require `3.1.1+` from the Almond fork; on earlier versions, use ``import $ivy.`…` `` instead. `ammonite-spark` `0.16.0` requires `sh.almond.ammonite` `3.1.1`; see the [compatibility table](#compatibility) for the Ammonite version of earlier releases.)*

At the Ammonite prompt, load `spark-sql` and `ammonite-spark`, then create a session with `AmmoniteSparkSession.builder()`:

```scala
@ //> using dep org.apache.spark::spark-sql:4.2.0
@ //> using dep sh.almond::ammonite-spark:0.16.0

@ import org.apache.spark.sql._

@ val spark = {
    AmmoniteSparkSession.builder()
      .master("local[*]")
      .progressBars() // optional: force Spark console progress bars
      .getOrCreate()
  }

@ def sc = spark.sparkContext

@ val n = sc.parallelize(1 to 100, 10).map(_ + 1).sum()
```

Use `.progressBars()` to force Spark to display progress bars in the console, or `.disableProgressBars()` to turn them off.

Everything else documented for Almond above — [cluster managers and Hive](#cluster-managers-and-hive), [using a provided Spark distribution](#using-a-provided-spark-distribution) (`SPARK_HOME`, `SPARK_DIST_CLASSPATH`, `spark-defaults.conf`), [Spark Connect](#using-with-spark-connect), [syncing dependencies and filtering JARs](#syncing-dependencies-and-filtering-jars), and [troubleshooting](#troubleshooting) — applies identically by substituting `ammonite-spark` for `almond-spark` and `AmmoniteSparkSession` for `NotebookSparkSession`.

### Ammonite scripts

`AmmoniteSparkSession.builder()` also works in Ammonite scripts (`amm --class-based --tmp-output-directory script.sc`), where Ammonite does not provide a `ReplAPI`:

```scala
//> using dep org.apache.spark::spark-sql:4.2.0
//> using dep sh.almond::ammonite-spark:0.16.0

import org.apache.spark.sql._

val spark = AmmoniteSparkSession.builder()
  .master("local[*]")
  .getOrCreate()

def sc = spark.sparkContext
println(sc.parallelize(1 to 100, 4).map(_ + 1).sum())

spark.stop()
```

In scripts, Ammonite does not notify *almond-spark* when new dependencies are loaded *after* the `SparkSession` has been created (and ignores `//> using` directives after Scala code). If you load extra dependencies mid-script via `import $ivy.…`, call `AmmoniteSparkSession.sync()` afterwards so their JARs are passed to the executors.

## Contributing

*almond-spark* is built with [Mill](https://mill-build.org). Compile all modules with:

```bash
./mill __.compile
```

and publish them locally (to `~/.ivy2/local`), to try them from Almond or Ammonite, with:

```bash
./mill __.publishLocal
```

Further documentation in this repository:

- [TESTS.md](TESTS.md) — running the test suites (local, standalone, YARN, Kubernetes, and Spark Connect)
- [INTERNALS.md](INTERNALS.md) — how driver and executor classpaths and REPL class serving work
- [CONNECT.md](CONNECT.md) — Spark Connect architecture and version compatibility notes

## License

*almond-spark* is released under the [MIT license](LICENSE).
