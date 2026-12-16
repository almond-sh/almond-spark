"""Exposes to PySpark a SparkSession created from Scala, with ammonite-spark or almond-spark

Loaded in the Python interpreter of ScalaPy by `AmmoniteSparkSession.initPySpark`, as the
`ammonite_spark_pyspark` module.

PySpark talks to the JVM via Py4J. When started from Python, it launches a JVM with spark-submit,
which starts a Py4J server, and connects to it. Here, the JVM is already there, it's the one running
Ammonite or Almond: it starts a Py4J server itself (see PySparkGateway.scala), and we connect to it,
like PySpark does when the JVM launched Python (PYSPARK_GATEWAY_PORT / PYSPARK_GATEWAY_SECRET).
We then wrap the JVM SparkContext and SparkSession in PySpark ones, rather than creating new ones.
"""

import glob
import os
import signal
import sys


def _major_minor(version):
    def num(s):
        digits = ""
        for c in s:
            if not c.isdigit():
                break
            digits += c
        return int(digits) if digits else 0

    parts = version.split(".")
    return (num(parts[0]), num(parts[1]) if len(parts) > 1 else 0)


def _import_pyspark(jvm_spark_version):
    """Imports pyspark, from the Spark distribution at SPARK_HOME if it's not installed"""
    try:
        import pyspark
    except ImportError:
        spark_home = os.environ.get("SPARK_HOME")
        python_dir = os.path.join(spark_home, "python") if spark_home else None
        if python_dir is None or not os.path.isdir(os.path.join(python_dir, "pyspark")):
            raise ImportError(
                "pyspark not found. Install the PySpark version matching the Spark version of "
                "the session (pip install pyspark==" + jvm_spark_version + "), or set SPARK_HOME "
                "to a Spark distribution."
            )
        py4j_zips = sorted(glob.glob(os.path.join(python_dir, "lib", "py4j-*-src.zip")))
        for path in py4j_zips[-1:] + [python_dir]:
            if path not in sys.path:
                sys.path.insert(0, path)
        import pyspark

    if _major_minor(pyspark.__version__) != _major_minor(jvm_spark_version):
        sys.stderr.write(
            "Warning: PySpark " + pyspark.__version__ + " is used with Spark " +
            jvm_spark_version + ". Things are likely not to work as expected, install the "
            "PySpark version matching that of Spark (pip install pyspark==" +
            jvm_spark_version + ").\n"
        )
    return pyspark


def _gateway_port(gateway):
    params = getattr(gateway, "java_parameters", None) or gateway.gateway_parameters
    return params.port


# Our connection to the Py4J server of the JVM, kept even if creating a SparkContext failed
_connected_gateway = None


def _gateway(port, secret, pin_thread):
    """Connects to the Py4J server of the JVM, or returns the existing connection to it"""
    global _connected_gateway
    from pyspark import SparkContext

    existing = SparkContext._gateway or _connected_gateway
    if existing is not None:
        if _gateway_port(existing) != port:
            raise RuntimeError(
                "PySpark is already connected to another JVM, likely started by PySpark itself. "
                "Restart the kernel or the REPL, and don't create a SparkSession from Python "
                "before calling initPySpark."
            )
        return existing

    from pyspark.java_gateway import launch_gateway

    # Have launch_gateway connect to our server, rather than start a new JVM with spark-submit
    overrides = {"PYSPARK_GATEWAY_PORT": str(port), "PYSPARK_GATEWAY_SECRET": secret}
    saved = {key: os.environ.get(key) for key in overrides}
    os.environ.update(overrides)
    # The kind of Py4J server the JVM started (a ClientServer in pinned thread mode, a
    # GatewayServer otherwise), that the rest of PySpark should know about too
    os.environ["PYSPARK_PIN_THREAD"] = "true" if pin_thread else "false"
    try:
        _connected_gateway = launch_gateway()
        return _connected_gateway
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _python_exec(jconf):
    """The Python executable that the Python workers of the executors should run"""
    from_conf = jconf.get("spark.pyspark.python", "")
    if from_conf:
        return from_conf
    from_env = os.environ.get("PYSPARK_PYTHON", "")
    if from_env:
        return from_env
    # Executors running locally can use the same Python as us. The others run the default
    # Python of PySpark, unless users ask otherwise with spark.pyspark.python.
    master = jconf.get("spark.master", "")
    executable = sys.executable or ""
    is_python = os.path.basename(executable).lower().startswith("python")
    if master.startswith("local") and is_python:
        return executable
    return None


def _spark_context(gateway, jsc):
    from pyspark import SparkConf, SparkContext

    sc = SparkContext._active_spark_context
    if sc is not None:
        if sc._jsc is not None and sc._jsc.sc().equals(jsc.sc()):
            return sc
        # Wraps a SparkContext that was stopped from Scala, before the current one was created
        sc.stop()

    python_exec = _python_exec(jsc.getConf())
    if python_exec:
        os.environ["PYSPARK_PYTHON"] = python_exec

    # SparkContext installs a SIGINT handler when created from the Python main thread. Here, this
    # thread is the JVM thread that initialized Python, and that handler would take SIGINT away from
    # the JVM (that Ammonite and Almond rely on to interrupt code).
    set_signal = signal.signal
    signal.signal = lambda signalnum, handler: signal.getsignal(signalnum)
    # If creating the SparkContext fails, it stops itself, which would stop the JVM SparkContext,
    # that belongs to the Scala side. Have it only clean up the Python side instead.
    stop = SparkContext.stop

    def stop_python_side(self):
        self._jsc = None
        stop(self)

    SparkContext.stop = stop_python_side
    try:
        # Passing the gateway explicitly matters: without it, PySpark would launch a new JVM
        return SparkContext(jsc=jsc, gateway=gateway, conf=SparkConf(_jconf=jsc.getConf()))
    finally:
        SparkContext.stop = stop
        signal.signal = set_signal


def _spark_session(sc, jspark):
    from pyspark.sql import SparkSession

    current = SparkSession._instantiatedSession
    if (
        current is not None
        and current._sc is sc
        and current._jsparkSession.equals(jspark)
    ):
        return current
    # So that the new session becomes the one SparkSession.builder.getOrCreate() returns
    SparkSession._instantiatedSession = None
    return SparkSession(sc, jspark)


def init(port, secret, pin_thread, jvm_spark_version):
    """Wraps the SparkSession that the JVM passed to its Py4J entry point in a PySpark one

    Returns a (SparkSession, SparkContext) tuple.
    """
    _import_pyspark(jvm_spark_version)
    gateway = _gateway(port, secret, pin_thread)
    entry_point = gateway.entry_point
    jspark = entry_point.session()
    sc = _spark_context(gateway, entry_point.javaSparkContext())
    spark = _spark_session(sc, jspark)
    return spark, sc


# Passing DataFrames between Scala and Python
#
# The JVM objects go through the entry point of the Py4J server: one side puts them there, and gets
# a key for them, and the other side takes them back with that key.


def _connected():
    from pyspark import SparkContext

    gateway = _connected_gateway or SparkContext._gateway
    sc = SparkContext._active_spark_context
    if gateway is None or sc is None or sc._jsc is None:
        raise RuntimeError("PySpark not initialized, call initPySpark first")
    return gateway, sc


def dataframe_from_jvm(key):
    """Wraps the JVM DataFrame put in the entry point under key in a PySpark DataFrame"""
    import pyspark
    from pyspark.sql import DataFrame, SparkSession

    gateway, sc = _connected()
    jdf = gateway.entry_point.take(key)
    jspark = jdf.sparkSession()
    if not sc._jsc.sc().equals(jspark.sparkContext()):
        raise RuntimeError(
            "This DataFrame belongs to another SparkContext than the one of PySpark, call "
            "initPySpark with its session first"
        )
    session = SparkSession._instantiatedSession
    if session is None or not session._jsparkSession.equals(jspark):
        # Doesn't replace the session SparkSession.builder.getOrCreate() returns
        session = SparkSession(sc, jspark)
    if _major_minor(pyspark.__version__) < (3, 3):
        # DataFrame only accepts a SparkSession since Spark 3.3
        return DataFrame(jdf, session._wrapped)
    return DataFrame(jdf, session)


def dataframe_to_jvm(df):
    """Puts the JVM DataFrame that a PySpark DataFrame wraps in the entry point, returns its key"""
    jdf = getattr(df, "_jdf", None)
    if jdf is None:
        raise TypeError("Expected a PySpark DataFrame, got " + type(df).__name__)
    gateway, _ = _connected()
    return gateway.entry_point.put(jdf)
