
## How is the spark classpath handled?

By default, the classpath is entirely managed from Ammonite — you don't need a Spark distribution or `SPARK_HOME`. The Ammonite process corresponds to the Spark driver. The classpath you can access from the session is the one of the driver. Spark is loaded in the driver when the user loads it, e.g. via ``import $ivy.`org.apache.spark::spark-sql:2.3.1` ``. You can load the Spark version of your choice this way.

The executor classpath depends on the cluster manager used:

`AmmoniteSparkSession.builder()` first computes a classpath that consists in the various Spark modules that are loaded in the Ammonite session (`spark-sql`, `spark-mllib`, etc. if these were loaded by the user), along with their transitive dependencies (adding `spark-yarn` if YARN is used and it is not already loaded). If `SPARK_HOME` is set in the environment, this first classpath is instead built from the JARs in `$SPARK_HOME/jars` (replacing its `scala-library-*`, `scala-reflect-*`, and `scala-compiler-*` JARs with the ones already on the Ammonite classpath). On YARN, this classpath is passed in `"spark.yarn.jars"` in the SparkConf (unless users set `"spark.yarn.jars"` themselves).

`AmmoniteSparkSession.builder()` then computes a second classpath, made of all the JARs that were loaded in the session and those that come from Ammonite itself, and removes from this list the JARs already in the first classpath above (even with non YARN clusters), as well as any JARs in `SPARK_DIST_CLASSPATH` (with globs expanded) when `SPARK_HOME` is set. These JARs are passed to Spark via `"spark.jars"` in the SparkConf, after the JARs users may have put there themselves.

The code entered by the user during the session is compiled and results in extra classes. These are accessible via a small web server that `AmmoniteSparkSession.builder()` launches, and whose address is passed to Spark via `"spark.repl.class.uri"` in the SparkConf.

## `AmmoniteSparkSession` vs `SparkSession`

See the [README](README.md#ammonitesparksession-vs-sparksession) for what `AmmoniteSparkSession.builder()` does on top of `SparkSession.builder()`.
