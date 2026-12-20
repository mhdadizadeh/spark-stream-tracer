import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import org.apache.hadoop.hdfs.{HdfsConfiguration, MiniDFSCluster}

object LocalHdfs extends App {
  val root = Paths.get(args(0)).toAbsolutePath
  Files.createDirectories(root)
  val conf = new HdfsConfiguration()
  conf.set(MiniDFSCluster.HDFS_MINIDFS_BASEDIR, root.resolve("data").toString)
  conf.set("dfs.namenode.rpc-bind-host", "127.0.0.1")
  conf.set("dfs.namenode.http-bind-host", "127.0.0.1")
  conf.set("dfs.datanode.address", "127.0.0.1:0")
  conf.set("dfs.datanode.ipc.address", "127.0.0.1:0")
  conf.set("dfs.datanode.http.address", "127.0.0.1:0")
  conf.setInt("dfs.replication", 1)
  val cluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build()
  try {
    cluster.waitClusterUp()
    Files.write(root.resolve("ready"), cluster.getURI.toString.getBytes(UTF_8))
    while (!Files.exists(root.resolve("stop"))) Thread.sleep(250)
  } finally cluster.shutdown()
}
