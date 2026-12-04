package org.apache.spark.sql.ammonitesparkinternals

import java.io.{ByteArrayOutputStream, InputStream}
import java.net.{HttpURLConnection, ServerSocket, URL}
import java.nio.charset.StandardCharsets

import utest._

object AmmoniteClassServerTests extends TestSuite {

  private def readAll(is: InputStream): Array[Byte] = {
    val baos = new ByteArrayOutputStream
    val buf  = new Array[Byte](16384)
    var read = 0
    while ({ read = is.read(buf); read >= 0 })
      baos.write(buf, 0, read)
    baos.toByteArray
  }

  private def request(url: String, method: String = "GET"): (Int, Array[Byte]) = {
    val conn = new URL(url).openConnection().asInstanceOf[HttpURLConnection]
    try {
      conn.setRequestMethod(method)
      val code = conn.getResponseCode
      val is   = if (code >= 400) conn.getErrorStream else conn.getInputStream
      val body = if (is == null) Array.emptyByteArray else readAll(is)
      (code, body)
    }
    finally conn.disconnect()
  }

  /** Passes to `f` a function building class URLs out of the class server URI
    *
    * The class server URI ends with a '/' for Spark >= 3.2, so this builds URLs like
    * ExecutorClassLoader in the spark-stubs modules does.
    */
  private def withServer[T](classes: Map[String, Array[Byte]])(f: (String => String) => T): T = {
    val server = new AmmoniteClassServer("localhost", "localhost", 0, classes.get(_))
    try f(path => server.uri.toString.stripSuffix("/") + "/" + path)
    finally server.stop()
  }

  val tests = Tests {

    test("serve classes") {
      val content = "some byte code".getBytes(StandardCharsets.UTF_8)
      withServer(Map("ammonite/$sess/cmd0$Helper" -> content)) { url =>
        val (code, body) = request(url("ammonite/%24sess/cmd0%24Helper.class"))
        assert(code == 200)
        assert(body.sameElements(content))
      }
    }

    test("not found") {
      withServer(Map.empty) { url =>
        val (code, _) = request(url("foo/Bar.class"))
        assert(code == 404)
      }
    }

    test("only GET and HEAD") {
      val content = "some byte code".getBytes(StandardCharsets.UTF_8)
      withServer(Map("foo/Bar" -> content)) { url =>
        val (headCode, headBody) = request(url("foo/Bar.class"), method = "HEAD")
        assert(headCode == 200)
        assert(headBody.isEmpty)
        val (deleteCode, _) = request(url("foo/Bar.class"), method = "DELETE")
        assert(deleteCode == 405)
      }
    }

    test("no path traversal") {
      assert(AmmoniteClassServer.classBytes(Nil, "../../etc/passwd").isEmpty)
      assert(AmmoniteClassServer.classBytes(Nil, "foo//Bar").isEmpty)
      assert(AmmoniteClassServer.classBytes(Nil, "foo/..\\..\\Bar").isEmpty)
    }

    test("serve classes from directories") {
      val dir = os.temp.dir(prefix = "ammonite-spark-tests")
      try {
        val content = "some byte code".getBytes(StandardCharsets.UTF_8)
        os.write(dir / "foo" / "Bar.class", content, createFolders = true)
        os.write(dir / "Secret.class", content)
        val frame = new ammonite.util.Frame {
          val classloader: ammonite.util.ReplClassLoader =
            new ammonite.util.ReplClassLoader(Array.empty, null) {
              def inMemoryClasses: Map[String, Array[Byte]] = Map.empty
            }
          def pluginClassloader: ammonite.util.ReplClassLoader = classloader
          def classpath: Seq[java.net.URL]                  = Seq((dir / "foo").toNIO.toUri.toURL)
          def version: Int                                  = 0
          def addHook(hook: ammonite.util.Frame.Hook): Unit = ()
        }
        assert(AmmoniteClassServer.classBytes(List(frame), "Bar").exists(_.sameElements(content)))
        assert(AmmoniteClassServer.classBytes(List(frame), "Bar.class").isEmpty)
        assert(AmmoniteClassServer.classBytes(List(frame), "../Secret").isEmpty)
      }
      finally os.remove.all(dir)
    }

    test("available port") {
      // not using an ephemeral port here, as these can be close to 65535, with no port after them
      val socket = new ServerSocket(AmmoniteClassServer.availablePortFrom(30000))
      try {
        val taken = socket.getLocalPort
        val port  = AmmoniteClassServer.availablePortFrom(taken)
        assert(port != taken)
        assert(port > taken)
      }
      finally socket.close()
    }
  }

}
