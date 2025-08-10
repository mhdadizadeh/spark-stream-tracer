package state

import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scala.collection.mutable.ListBuffer
import java.util.concurrent.Executors // For concurrency test
import java.util.concurrent.TimeUnit // <-- ADD THIS IMPORT

class RunIdFileManagerSpec extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var fileManager: RunIdFileManager = _

  override def beforeEach(): Unit = {
    super.beforeEach()
    fileManager = new ConcurrentRunIdFileManager()
    fileManager.clear()
  }

  test("RunIdFileManager should add a single file path for a new runId") {
    val runId = "test-run-id-1"
    val filePath = "/hdfs/path/to/file1.orc"

    fileManager.addFilePath(runId, filePath)

    fileManager.containsRunId(runId) shouldBe true
    val files = fileManager.getAndRemoveFilePaths(runId).getOrElse(List.empty)
    files should contain theSameElementsAs List(filePath)
    files.length shouldBe 1
    fileManager.containsRunId(runId) shouldBe false
  }

  test("RunIdFileManager should add multiple file paths for the same runId") {
    val runId = "test-run-id-2"
    val filePath1 = "/hdfs/path/to/fileA.orc"
    val filePath2 = "/hdfs/path/to/fileB.orc"
    val filePath3 = "/hdfs/path/to/fileC.orc"

    fileManager.addFilePath(runId, filePath1)
    fileManager.addFilePath(runId, filePath2)
    fileManager.addFilePath(runId, filePath3)

    val files = fileManager.getAndRemoveFilePaths(runId).getOrElse(List.empty)
    files should contain theSameElementsAs List(filePath1, filePath2, filePath3)
    files.length shouldBe 3
    fileManager.containsRunId(runId) shouldBe false
  }

  test("RunIdFileManager should retrieve and remove file paths for an existing runId") {
    val runId = "test-run-id-3"
    val filePath1 = "/hdfs/path/to/fileX.orc"
    val filePath2 = "/hdfs/path/to/fileY.orc"

    fileManager.addFilePath(runId, filePath1)
    fileManager.addFilePath(runId, filePath2)

    val retrievedFiles = fileManager.getAndRemoveFilePaths(runId)
    retrievedFiles shouldBe Some(List(filePath1, filePath2))
    fileManager.containsRunId(runId) shouldBe false
  }

  test("RunIdFileManager should return None when retrieving paths for a non-existent runId") {
    val runId = "non-existent-run-id"
    fileManager.containsRunId(runId) shouldBe false
    val retrievedFiles = fileManager.getAndRemoveFilePaths(runId)
    retrievedFiles shouldBe None
  }

  test("RunIdFileManager should clear all stored file paths") {
    val runId1 = "test-run-id-4"
    val runId2 = "test-run-id-5"

    fileManager.addFilePath(runId1, "/some/path1")
    fileManager.addFilePath(runId2, "/some/path2")

    fileManager.containsRunId(runId1) shouldBe true
    fileManager.containsRunId(runId2) shouldBe true

    fileManager.clear()

    fileManager.containsRunId(runId1) shouldBe false
    fileManager.containsRunId(runId2) shouldBe false
    fileManager.getAndRemoveFilePaths(runId1) shouldBe None
  }

  test("RunIdFileManager should handle concurrent additions safely") {
    val runId = "concurrent-run-id"
    val numThreads = 10
    val filesPerThread = 100

    val executor = Executors.newFixedThreadPool(numThreads)
    try {
      val futures = (1 to numThreads).map { i =>
        executor.submit(new Runnable {
          override def run(): Unit = {
            (1 to filesPerThread).foreach { j =>
              fileManager.addFilePath(runId, s"/path/thread${i}-file${j}")
            }
          }
        })
      }
      futures.foreach(_.get())
    } finally {
      executor.shutdown()
      executor.awaitTermination(5, TimeUnit.SECONDS) // Wait for shutdown
    }

    val allFiles = fileManager.getAndRemoveFilePaths(runId).getOrElse(List.empty)
    allFiles.size shouldBe (numThreads * filesPerThread)
    fileManager.containsRunId(runId) shouldBe false
  }
}