package writer

// Trait defining output writer contract.
trait OutputWriter {
  def writeLine(line: String): Unit
  def close(): Unit
}