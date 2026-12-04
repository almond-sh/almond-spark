package ammsparkbuild

import mill.*

import java.net.{InetSocketAddress, Socket}

/** A single node Kubernetes cluster, running in docker via kind
  *
  * Like the YARN ones, the Kubernetes tests run in client mode: the driver is the JVM running the
  * tests, outside of the cluster, and only the executors run in it. So the executor pods have to be
  * able to connect back to the driver, and [[KubernetesCluster.Handle.driverHost]] is the address
  * of this machine on the docker network of the cluster - the local hostname, that Spark advertises
  * by default, isn't resolvable from the pods.
  */
trait KubernetesCluster extends Module {

  /** Default name of the kind cluster - its node runs in a `$name-control-plane` container
    *
    * Specific to this checkout of the repository, so that tests running in other checkouts (other
    * git worktrees, say) on the same machine don't use - or delete - this one's cluster.
    */
  def defaultClusterName: String = {
    val digest = java.security.MessageDigest.getInstance("SHA-1")
      .digest(mill.api.BuildCtx.workspaceRoot.toString.getBytes("UTF-8"))
    "ammonite-spark-" + digest.take(4).map(b => f"$b%02x").mkString
  }

  private def clusterName(env: Map[String, String]): String =
    env.getOrElse("AMMSPARK_K8S_CLUSTER_NAME", defaultClusterName)

  def kindVersion: String = "0.30.0"

  def kubectlVersion: String = "1.31.5"

  /** Default node image, that is the Kubernetes version of the cluster
    *
    * Spark ships its own kubernetes-client, whose version varies a lot across the Spark versions we
    * test (4.9.2 in Spark 3.0.3, up to 7.6.1 in Spark 4.2.0). Those clients are only forward
    * compatible up to a point, so bumping this should be checked against the *oldest* Spark version
    * we run these tests with, not only the most recent one.
    */
  def defaultNodeImage: String = "kindest/node:v1.31.12"

  /** What can be adjusted via environment variables, see TESTS.md
    *
    * Read from the environment of the Mill client via `Task.env` - `sys.env` would be the one of
    * the Mill daemon, possibly started earlier from another shell - and in an input task, so that
    * changing them is taken into account by the next run.
    */
  def settings: T[KubernetesCluster.Settings] = Task.Input {
    KubernetesCluster.Settings(
      clusterName = clusterName(Task.env),
      nodeImage = Task.env.getOrElse("AMMSPARK_K8S_NODE_IMAGE", defaultNodeImage),
      apiServer = Task.env.get("AMMSPARK_K8S_API_SERVER"),
      driverHost = Task.env.get("AMMSPARK_K8S_DRIVER_HOST")
    )
  }

  /** Directories to make available to the executor pods, mounted at the same path as here
    *
    * The tests read their input files from the same path on the driver (here) and on the executors
    * (in the pods), so that a single `file:` URL works on both sides.
    */
  def mounts: T[Seq[PathRef]] = Task(Seq.empty[PathRef])

  def kind = Task {
    val suffix = if (KubernetesCluster.osName == "windows") ".exe" else ""
    val url =
      s"https://kind.sigs.k8s.io/dl/v$kindVersion/kind-${KubernetesCluster.osName}-${KubernetesCluster.archName}$suffix"
    PathRef(KubernetesCluster.executable(SparkHome.download(url), Task.dest / s"kind$suffix"))
  }

  def kubectl = Task {
    val suffix = if (KubernetesCluster.osName == "windows") ".exe" else ""
    val url =
      s"https://dl.k8s.io/release/v$kubectlVersion/bin/${KubernetesCluster.osName}/${KubernetesCluster.archName}/kubectl$suffix"
    PathRef(KubernetesCluster.executable(SparkHome.download(url), Task.dest / s"kubectl$suffix"))
  }

  /** State of the node container of the cluster: its ID and whether it's running, if it exists
    *
    * Checked on every run, so that [[cluster]] is created anew whenever the cluster went away
    * (`deleteCluster`, docker restarted, …) or got replaced behind its back - without that, a
    * long-running Mill daemon would keep handing the tests a worker pointing at a dead cluster.
    */
  def nodeContainerState: T[Option[String]] = Task.Input {
    val res = os.proc(
      "docker",
      "inspect",
      "-f",
      "{{.Id}} running={{.State.Running}}",
      KubernetesCluster.nodeContainer(clusterName(Task.env))
    ).call(check = false, stderr = os.Pipe)
    if (res.exitCode == 0) Some(res.out.trim()) else None
  }

  /** Brings up the cluster, or reuses the one that's already up
    *
    * A running cluster is reused if it was created with the same configuration (mounts, node
    * image), and is deleted and created anew otherwise. The cluster is left running when the worker
    * is closed or Mill exits, so that one can still look at it after a failed run - see
    * [[dumpLogs]] and [[deleteCluster]].
    */
  def cluster = Task.Worker {
    val kind0       = kind().path
    val settings0   = settings()
    val nodeImage   = settings0.nodeImage
    val clusterName = settings0.clusterName
    val container   = KubernetesCluster.nodeContainer(clusterName)
    val kubeConfig  = Task.dest / "kubeconfig"
    val configFile  = Task.dest / "kind-cluster.yml"

    KubernetesCluster.requireDocker()

    val kindConfig = KubernetesCluster.kindConfig(mounts().map(_.path))
    os.write.over(configFile, kindConfig, createFolders = true)

    // what the cluster is created from, kept in its node, to tell whether we can reuse it later
    val clusterConfig = s"image: $nodeImage\n$kindConfig"
    val reuse = nodeContainerState().exists(_.endsWith(" running=true")) &&
      KubernetesCluster.readClusterConfig(container).contains(clusterConfig)

    if (reuse) {
      System.err.println(s"Reusing Kubernetes cluster $clusterName")
      os.proc(kind0, "export", "kubeconfig", "--name", clusterName, "--kubeconfig", kubeConfig)
        .call(stdin = os.Inherit, stdout = os.Inherit)
    }
    else {
      KubernetesCluster.deleteCluster(kind0, clusterName)

      System.err.println(s"Creating Kubernetes cluster $clusterName ($nodeImage)")
      os.proc(
        kind0,
        "create",
        "cluster",
        "--name",
        clusterName,
        "--image",
        nodeImage,
        "--config",
        configFile,
        "--kubeconfig",
        kubeConfig,
        "--wait",
        "180s"
      ).call(stdin = os.Inherit, stdout = os.Inherit)

      KubernetesCluster.writeClusterConfig(container, clusterConfig)
    }

    val apiServer =
      settings0.apiServer.getOrElse(KubernetesCluster.apiServerUrl(kubeConfig))
    val driverHost =
      settings0.driverHost.getOrElse(KubernetesCluster.driverHost(clusterName))

    val handle = new KubernetesCluster.Handle(
      kind = kind0,
      clusterName = clusterName,
      kubeConfig = kubeConfig,
      master = "k8s://" + apiServer,
      driverHost = driverHost
    )

    System.err.println(s"Kubernetes cluster $clusterName is up")
    System.err.println(s"  master:      ${handle.master}")
    System.err.println(s"  driver host: ${handle.driverHost}")
    System.err.println(s"  kubeconfig:  ${handle.kubeConfig}")

    handle
  }

  /** Prints what the cluster has to say about the pods that ran in it
    *
    * Doesn't depend on [[cluster]] on purpose: this is meant to be run right after a test failure,
    * and depending on the worker could bring up a brand new cluster (if the cluster is gone, or its
    * configuration changed since), wiping out what we want to look at.
    */
  def dumpLogs() = Task.Command {
    val kind0       = kind().path
    val kubectl0    = kubectl().path
    val clusterName = settings().clusterName
    val kubeConfig  = Task.dest / "kubeconfig"

    val clusters = os.proc(kind0, "get", "clusters")
      .call(check = false)
      .out.lines()
      .map(_.trim)

    if (!clusters.contains(clusterName))
      System.err.println(s"Kubernetes cluster $clusterName isn't running, no logs to dump")
    else {
      os.proc(kind0, "export", "kubeconfig", "--name", clusterName, "--kubeconfig", kubeConfig)
        .call(stdin = os.Inherit, stdout = os.Inherit)

      def kubectlCall(args: String*): Unit = {
        System.err.println(s"----- kubectl ${args.mkString(" ")} -----")
        os.proc(kubectl0, "--kubeconfig", kubeConfig, args)
          .call(check = false, stdin = os.Inherit, stdout = os.Inherit, stderr = os.Inherit)
      }

      kubectlCall("get", "pods", "--all-namespaces", "-o", "wide")
      kubectlCall("get", "events", "--all-namespaces", "--sort-by=.lastTimestamp")
      kubectlCall("describe", "pods")

      val pods = os.proc(
        kubectl0,
        "--kubeconfig",
        kubeConfig,
        "get",
        "pods",
        "-o",
        "jsonpath={.items[*].metadata.name}"
      )
        .call(check = false)
        .out.trim()
        .split("\\s+")
        .filter(_.nonEmpty)

      for (pod <- pods)
        kubectlCall("logs", "--all-containers", "--prefix", pod)
    }
  }

  /** Deletes the cluster, if it's still around */
  def deleteCluster() = Task.Command {
    KubernetesCluster.deleteCluster(kind().path, settings().clusterName)
  }
}

object KubernetesCluster {

  final case class Settings(
    clusterName: String,
    nodeImage: String,
    apiServer: Option[String],
    driverHost: Option[String]
  ) derives upickle.default.ReadWriter

  /** Handle on a running kind cluster
    *
    * `master` is the Spark master URL of the cluster (`k8s://https://…`), `driverHost` the address
    * the executor pods can reach the driver at. close() leaves the cluster running, see
    * [[KubernetesCluster.cluster]].
    */
  final class Handle(
    val kind: os.Path,
    val clusterName: String,
    val kubeConfig: os.Path,
    val master: String,
    val driverHost: String
  ) extends AutoCloseable {
    def nodeContainer: String =
      KubernetesCluster.nodeContainer(clusterName)
    // Not deleting the cluster here: Mill closes the worker when it creates it anew, which is
    // also when an existing cluster may be reused.
    def close(): Unit = ()
  }

  private def clusterConfigPath = "/ammonite-spark-cluster-config"

  private def readClusterConfig(container: String): Option[String] = {
    val res = os.proc("docker", "exec", container, "cat", clusterConfigPath)
      .call(check = false, stderr = os.Pipe)
    if (res.exitCode == 0) Some(res.out.text()) else None
  }

  private def writeClusterConfig(container: String, config: String): Unit =
    os.proc("docker", "exec", "-i", container, "sh", "-c", s"cat > $clusterConfigPath")
      .call(stdin = config)

  private[ammsparkbuild] def nodeContainer(clusterName: String): String =
    s"$clusterName-control-plane"

  private def deleteCluster(kind: os.Path, clusterName: String): Unit =
    os.proc(kind, "delete", "cluster", "--name", clusterName)
      .call(check = false, stdin = os.Inherit, stdout = os.Inherit)

  private def requireDocker(): Unit = {
    val res = os.proc("docker", "version", "--format", "{{.Server.Version}}")
      .call(check = false, stderr = os.Pipe)
    if (res.exitCode != 0)
      sys.error(
        "The Kubernetes tests need a running docker daemon (the cluster runs in it), " +
          s"and 'docker version' failed with: ${res.err.trim()}"
      )
  }

  private def kindConfig(mounts: Seq[os.Path]): String = {
    val extraMounts =
      if (mounts.isEmpty) ""
      else
        mounts
          .map { path =>
            s"""    - hostPath: $path
               |      containerPath: $path
               |      readOnly: true
               |""".stripMargin
          }
          .mkString("  extraMounts:\n", "", "")
    s"""kind: Cluster
       |apiVersion: kind.x-k8s.io/v1alpha4
       |nodes:
       |- role: control-plane
       |$extraMounts""".stripMargin
  }

  /** URL of the API server, read from the kubeconfig kind just wrote
    *
    * kind points it at a port it forwards on localhost, which is fine as long as the driver runs on
    * the same machine as the cluster. If it doesn't (Mill running in a container, say), set
    * AMMSPARK_K8S_API_SERVER to an URL that's reachable from it.
    */
  private def apiServerUrl(kubeConfig: os.Path): String = {
    val serverLine = "\\s*server:\\s*(\\S+)\\s*".r
    os.read.lines(kubeConfig)
      .collectFirst { case serverLine(url) => url }
      .getOrElse(sys.error(s"No server URL found in $kubeConfig"))
  }

  /** Address of this machine, as the pods of the cluster can reach it
    *
    * Found by connecting to the API server in the node container, and looking at which local
    * address the connection ends up using - that's the one that's routable from the cluster (the
    * gateway of its docker network when the driver runs on the host, the address of the container
    * Mill runs in when it's on that network). Doesn't work when container addresses aren't routable
    * from here, like with Docker Desktop, where AMMSPARK_K8S_DRIVER_HOST has to be set.
    */
  private def driverHost(clusterName: String): String = {
    val container = nodeContainer(clusterName)
    val nodeIp = os.proc(
      "docker",
      "inspect",
      "-f",
      "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
      container
    )
      .call()
      .out.trim()
    if (nodeIp.isEmpty)
      sys.error(s"Could not get the IP address of the cluster node container $container")
    val socket = new Socket
    try {
      socket.connect(new InetSocketAddress(nodeIp, 6443), 30000)
      socket.getLocalAddress.getHostAddress
    }
    catch {
      case e: java.io.IOException =>
        // Typically with Docker Desktop (macOS, Windows), where containers run in a VM, and
        // their addresses aren't routable from the host
        throw new Exception(
          s"Could not connect to the cluster node container $container at $nodeIp, to find the " +
            "address the executor pods can reach the driver at. Set AMMSPARK_K8S_DRIVER_HOST " +
            "to an address of this machine that's reachable from the containers.",
          e
        )
    }
    finally socket.close()
  }

  private def executable(downloaded: os.Path, dest: os.Path): os.Path = {
    os.copy.over(downloaded, dest, createFolders = true)
    dest.toIO.setExecutable(true)
    dest
  }

  private[ammsparkbuild] def osName: String = {
    val name = System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT)
    if (name.contains("mac") || name.contains("darwin")) "darwin"
    else if (name.contains("windows")) "windows"
    else "linux"
  }

  private[ammsparkbuild] def archName: String =
    System.getProperty("os.arch").toLowerCase(java.util.Locale.ROOT) match {
      case "aarch64" | "arm64" => "arm64"
      case _                   => "amd64"
    }
}
