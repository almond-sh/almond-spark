#!/usr/bin/env bash
set -euo pipefail

# Starts a single-node HDFS and YARN cluster on the local Linux machine, without
# Docker nor root privileges. The CI uses it on Windows, where it runs in WSL
# (GitHub-hosted Windows runners can't run Linux containers), while the tests
# themselves run natively on Windows - like a Windows client of a Linux cluster.
# As WSL 1 shares the network stack of Windows, the cluster is reachable from
# Windows on localhost, and the YARN containers can reach the driver there too.
#
# The cluster listens on localhost: HDFS on port 9000 (UI on 9870), the YARN
# ResourceManager on port 8032 (UI on 8088). HDFS permissions are disabled, so
# that clients can use it whatever their user name.
#
# Options:
#   --work-dir DIR        where Hadoop, its logs and the cluster data go
#                         (default: ~/.cache/ammonite-spark-yarn-cluster)
#   --hadoop-version VER  Hadoop version of the cluster (default: 3.3.6)
#   --jvm-version VER     JVM the cluster runs on, as understood by coursier (default: 11)
#   --client-conf DIR     write the Hadoop client configuration (*-site.xml) there,
#                         to be used as HADOOP_CONF_DIR by clients
#   --input FILE          upload FILE to hdfs:///user/test/input.txt
#   --stop                stop the cluster started with the same --work-dir
#   --dump-logs           print the logs of the cluster started with the same --work-dir

WORK_DIR="$HOME/.cache/ammonite-spark-yarn-cluster"
HADOOP_VERSION=3.3.6
JVM_VERSION=11
CLIENT_CONF=""
INPUT=""
ACTION=start

while [ "$#" -gt 0 ]; do
  case "$1" in
    --work-dir|--hadoop-version|--jvm-version|--client-conf|--input)
      if [ "$#" -lt 2 ]; then
        echo "$1 expects a value" 1>&2
        exit 1
      fi
      case "$1" in
        --work-dir) WORK_DIR="$2" ;;
        --hadoop-version) HADOOP_VERSION="$2" ;;
        --jvm-version) JVM_VERSION="$2" ;;
        --client-conf) CLIENT_CONF="$2" ;;
        --input) INPUT="$2" ;;
      esac
      shift 2
      ;;
    --stop)
      ACTION=stop
      shift
      ;;
    --dump-logs)
      ACTION=dump-logs
      shift
      ;;
    *)
      echo "Unrecognized argument: $1" 1>&2
      exit 1
      ;;
  esac
done

mkdir -p "$WORK_DIR"
WORK_DIR="$(cd "$WORK_DIR" && pwd)"

export HADOOP_HOME="$WORK_DIR/hadoop-$HADOOP_VERSION"
export HADOOP_CONF_DIR="$WORK_DIR/conf"
export HADOOP_LOG_DIR="$WORK_DIR/logs"
export HADOOP_PID_DIR="$WORK_DIR/pids"
DATA_DIR="$WORK_DIR/data"

case "$ACTION" in
  stop)
    for daemon in "yarn nodemanager" "yarn resourcemanager" "hdfs datanode" "hdfs namenode"; do
      set -- $daemon
      "$HADOOP_HOME/bin/$1" --daemon stop "$2" || true
    done
    exit 0
    ;;
  dump-logs)
    { find "$HADOOP_LOG_DIR" "$DATA_DIR/nm-logs" -type f -print0 2>/dev/null || true; } |
      sort -z |
      while IFS= read -r -d "" f; do
        echo "----- $f -----"
        cat "$f"
      done
    exit 0
    ;;
esac

download() {
  local dest="$1"
  shift
  for url in "$@"; do
    echo "Downloading $url" 1>&2
    if curl --retry 5 --retry-all-errors --retry-delay 2 -sSfL -o "$dest.part" "$url"; then
      mv "$dest.part" "$dest"
      return 0
    fi
  done
  rm -f "$dest.part"
  echo "Could not download $dest" 1>&2
  return 1
}

if [ ! -x "$WORK_DIR/cs" ]; then
  download "$WORK_DIR/cs.gz" \
    https://github.com/coursier/coursier/releases/download/v2.1.25-M26/cs-x86_64-pc-linux-static.gz
  gzip -dc "$WORK_DIR/cs.gz" > "$WORK_DIR/cs"
  rm -f "$WORK_DIR/cs.gz"
  chmod +x "$WORK_DIR/cs"
fi

export JAVA_HOME="$("$WORK_DIR/cs" java-home --jvm "$JVM_VERSION")"
echo "Using JVM $JAVA_HOME" 1>&2

if [ ! -d "$HADOOP_HOME" ]; then
  ARCHIVE="$WORK_DIR/hadoop-$HADOOP_VERSION.tar.gz"
  if [ ! -f "$ARCHIVE" ]; then
    download "$ARCHIVE" \
      "https://dlcdn.apache.org/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz" \
      "https://archive.apache.org/dist/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz"
  fi
  echo "Extracting $ARCHIVE" 1>&2
  tar -xzf "$ARCHIVE" -C "$WORK_DIR" \
    --exclude "hadoop-$HADOOP_VERSION/share/doc" \
    --exclude "hadoop-$HADOOP_VERSION/share/hadoop/tools"
  rm -f "$ARCHIVE"
fi

# Start from the default configuration of the distribution every time
rm -rf "$HADOOP_CONF_DIR"
cp -a "$HADOOP_HOME/etc/hadoop" "$HADOOP_CONF_DIR"

cat >> "$HADOOP_CONF_DIR/hadoop-env.sh" << EOF

export JAVA_HOME="$JAVA_HOME"
export HADOOP_LOG_DIR="$HADOOP_LOG_DIR"
export HADOOP_PID_DIR="$HADOOP_PID_DIR"
# The machine also runs the tests, keep the daemons small
export HADOOP_HEAPSIZE_MAX=512m
EOF

property() {
  echo "  <property><name>$1</name><value>$2</value></property>"
}

{
  echo "<configuration>"
  property fs.defaultFS hdfs://localhost:9000
  property hadoop.tmp.dir "$DATA_DIR/tmp"
  echo "</configuration>"
} > "$HADOOP_CONF_DIR/core-site.xml"

{
  echo "<configuration>"
  property dfs.replication 1
  property dfs.permissions.enabled false
  property dfs.namenode.name.dir "$DATA_DIR/name"
  property dfs.datanode.data.dir "$DATA_DIR/datanode"
  echo "</configuration>"
} > "$HADOOP_CONF_DIR/hdfs-site.xml"

{
  echo "<configuration>"
  property yarn.resourcemanager.hostname localhost
  property yarn.nodemanager.hostname localhost
  property yarn.nodemanager.resource.memory-mb 8192
  property yarn.nodemanager.resource.cpu-vcores 4
  property yarn.scheduler.maximum-allocation-mb 8192
  property yarn.nodemanager.vmem-check-enabled false
  property yarn.nodemanager.pmem-check-enabled false
  # CI disks can be quite full, don't let the NodeManager flag them as unhealthy
  property yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage 100
  property yarn.nodemanager.local-dirs "$DATA_DIR/nm-local"
  property yarn.nodemanager.log-dirs "$DATA_DIR/nm-logs"
  # Keep the container directories around for a while, to investigate failures
  property yarn.nodemanager.delete.debug-delay-sec 600
  echo "</configuration>"
} > "$HADOOP_CONF_DIR/yarn-site.xml"

# By default, ApplicationMasters can only take 10% of the cluster resources, less
# than what the Spark ApplicationMaster of the tests asks for
sed -i 's|<value>0.1</value>|<value>0.5</value>|' "$HADOOP_CONF_DIR/capacity-scheduler.xml"

if [ ! -d "$DATA_DIR/name" ]; then
  echo "Formatting HDFS" 1>&2
  if ! "$HADOOP_HOME/bin/hdfs" namenode -format -force -nonInteractive > "$WORK_DIR/format.log" 2>&1; then
    cat "$WORK_DIR/format.log" 1>&2
    exit 1
  fi
fi

# Start the daemons in their own session (setsid), so that they don't get the SIGHUP
# sent when the session of this script ends. The Hadoop daemons handle SIGHUP by
# shutting down (despite the nohup of the Hadoop scripts), which kills the cluster
# as soon as the WSL step that started it is done on the CI.
setsid "$HADOOP_HOME/bin/hdfs" --daemon start namenode < /dev/null
setsid "$HADOOP_HOME/bin/hdfs" --daemon start datanode < /dev/null
setsid "$HADOOP_HOME/bin/yarn" --daemon start resourcemanager < /dev/null
setsid "$HADOOP_HOME/bin/yarn" --daemon start nodemanager < /dev/null

retry() {
  local what="$1"
  shift
  echo "Waiting for $what" 1>&2
  local retry=60
  while ! "$@"; do
    retry=$(( retry - 1 ))
    if [ "$retry" = 0 ]; then
      echo "Timeout while waiting for $what" 1>&2
      exit 1
    fi
    sleep 2
  done
}

datanode_up() {
  "$HADOOP_HOME/bin/hdfs" dfsadmin -report -live 2>/dev/null | grep -q '^Live datanodes (1)'
}
nodemanager_up() {
  "$HADOOP_HOME/bin/yarn" node -list 2>/dev/null | grep -q '^Total Nodes:1'
}

retry "the namenode to leave safe mode" "$HADOOP_HOME/bin/hdfs" dfsadmin -safemode wait
retry "the datanode" datanode_up
retry "the nodemanager" nodemanager_up

"$HADOOP_HOME/bin/yarn" node -list

if [ -n "$INPUT" ]; then
  "$HADOOP_HOME/bin/hdfs" dfs -mkdir -p /user/test
  "$HADOOP_HOME/bin/hdfs" dfs -put -f "$INPUT" /user/test/input.txt
  echo "Uploaded $INPUT to hdfs:///user/test/input.txt" 1>&2
fi

if [ -n "$CLIENT_CONF" ]; then
  mkdir -p "$CLIENT_CONF"
  cp "$HADOOP_CONF_DIR"/{core,hdfs,yarn}-site.xml "$CLIENT_CONF/"
  echo "Wrote Hadoop client configuration in $CLIENT_CONF" 1>&2
fi

echo "YARN cluster ready" 1>&2
