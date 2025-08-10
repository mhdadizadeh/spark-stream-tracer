package writer

import java.io.{BufferedWriter, FileWriter, IOException}

// Implements OutputWriter trait for CSV file writing.
// Takes filePath as constructor parameter.
class CsvFileWriter(filePath: String) extends OutputWriter {

  private var writer: BufferedWriter = _

  // Initializes writer on first use.
  // Ensures file is opened in append mode.
  private def initializeWriter(): Unit = {
    if (writer == null) {
      try {
        writer = new BufferedWriter(new FileWriter(filePath, true)) // true for append mode
        println(s"CsvFileWriter: Initialized writer for $filePath") // Debug
      } catch {
        case e: IOException =>
          // Propagate as runtime exception for caller to handle.
          throw new RuntimeException(s"CsvFileWriter: Failed to init writer for $filePath: ${e.getMessage}", e)
      }
    }
  }

  // Writes a line to the file, followed by a newline.
  override def writeLine(line: String): Unit = {
    initializeWriter() // Ensure writer is ready
    try {
      writer.write(line)
      writer.newLine()
      writer.flush() // Flush to ensure data is written to disk promptly
       println(s"CsvFileWriter: Written line to $filePath") // Debug
    } catch {
      case e: IOException =>
        throw new RuntimeException(s"CsvFileWriter: Failed to write line to $filePath: ${e.getMessage}", e)
    }
  }

  // Closes the file writer.
  override def close(): Unit = {
    if (writer != null) {
      try {
        writer.close()
        writer = null // Mark as closed
        println(s"CsvFileWriter: Closed writer for $filePath") // Debug
      } catch {
        case e: IOException =>
          throw new RuntimeException(s"CsvFileWriter: Failed to close writer for $filePath: ${e.getMessage}", e)
      }
    }
  }
}