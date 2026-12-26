package loganalytics.io

import java.io.{FileNotFoundException, IOException}

import org.apache.hadoop.fs.{FileStatus, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission

/** Uses the current Windows process permissions for local Spark files. */
final class WindowsLocalFileSystem extends RawLocalFileSystem {
  override def setPermission(path: Path, permission: FsPermission): Unit = ()

  override def getFileStatus(path: Path): FileStatus = {
    val qualifiedPath = makeQualified(path)
    val file = pathToFile(qualifiedPath)
    if (!file.exists()) {
      throw new FileNotFoundException(s"File not found: $qualifiedPath")
    }

    new FileStatus(
      file.length(),
      file.isDirectory,
      1,
      getDefaultBlockSize(qualifiedPath),
      file.lastModified(),
      qualifiedPath
    )
  }

  override def listStatus(path: Path): Array[FileStatus] = {
    val qualifiedPath = makeQualified(path)
    val file = pathToFile(qualifiedPath)
    if (!file.exists()) {
      throw new FileNotFoundException(s"File not found: $qualifiedPath")
    }
    if (!file.isDirectory) {
      return Array(getFileStatus(qualifiedPath))
    }

    val children = file.listFiles()
    if (children == null) {
      throw new IOException(s"Could not list directory: $qualifiedPath")
    }
    children.map(child => getFileStatus(new Path(qualifiedPath, child.getName)))
  }
}
