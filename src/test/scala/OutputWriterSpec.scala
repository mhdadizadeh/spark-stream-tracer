package writer

import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import java.io.File
import java.nio.file.{Files, Paths}
import scala.io.Source

class OutputWriterSpec extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  val tempOutputDir = "target/test-output"
  val tempFilePath = s"$tempOutputDir/test_output.csv"

  override def beforeEach(): Unit = {
    super.beforeEach()
    val dir = new File(tempOutputDir)
    if (!dir.exists()) dir.mkdirs()
    val file = new File(tempFilePath)
    if (file.exists()) file.delete() // Ensure clean slate for each test
  }

  // TDD Note: This test will FAIL (RED) initially.
  // Reason for failure: CsvFileWriter class does not exist (Compile Error).
  test("CsvFileWriter should write a single line to the specified file") {
    // TDD Note: We assume CsvFileWriter exists here.
    // This line will cause a "Compile Error" because CsvFileWriter is not yet defined.
    // This is exactly what we want in the RED phase of TDD.
    val writer: OutputWriter = new CsvFileWriter(tempFilePath) // <--- This line causes compile error

    val lineToWrite = "batchId1|100|start1|end1|/path/file1.orc,/path/file2.orc"
    writer.writeLine(lineToWrite) // This line will also cause error if first line somehow compiled
    writer.close()

    // TDD Note: These assertions won't run in the RED phase due to compile error.
    // But they define our expectations for the GREEN phase.
    Files.exists(Paths.get(tempFilePath)) shouldBe true
    val lines = Source.fromFile(tempFilePath).getLines().toSeq
    lines shouldBe Seq(lineToWrite)
    lines.length shouldBe 1
  }

  // TDD Note: This test will also FAIL for the same reason.
  test("CsvFileWriter should append multiple lines to the file") {
    val writer: OutputWriter = new CsvFileWriter(tempFilePath) // <--- Compile error here too
    val line1 = "line one"
    val line2 = "line two"
    val line3 = "line three"

    writer.writeLine(line1)
    writer.writeLine(line2)
    writer.writeLine(line3)
    writer.close()

    val lines = Source.fromFile(tempFilePath).getLines().toSeq
    lines shouldBe Seq(line1, line2, line3)
    lines.length shouldBe 3
  }
}