import * as fs from 'fs'
import path from 'path'
import { randomUUID } from 'node:crypto'

// Unique per-write temp suffix. A plain `${pid}.tmp` collides when a sync
// exit-flush and an async checkpoint write target the same file concurrently
// (both share the pid): they'd write and rename the SAME temp path, tearing
// each other's output. A random component makes every write self-contained.
function tempPathFor(filePath: string): string {
  return `${filePath}.${process.pid}.${randomUUID()}.tmp`
}

/**
 * Flush a file's data blocks before its name goes live. Without this, a power
 * cut can land the rename while the temp file's contents were never written,
 * leaving a truncated or empty file exactly where the atomic rename was
 * supposed to guarantee a complete one. This is the flush that protects
 * INTEGRITY: with it, whichever generation the rename leaves behind is a
 * complete one, so a resumed chat is never handed a torn run-state.json.
 */
function fsyncFile(fd: number): void {
  try {
    fs.fsyncSync(fd)
  } catch {
    // EINVAL on some filesystems that do not support fsync; nothing useful to
    // do — the rename below is still atomic against concurrent processes.
  }
}

/**
 * Flush the directory entry the rename just rewrote. This protects FRESHNESS,
 * not integrity: `rename(2)` mutates the parent directory, and without this
 * sync a crash can lose the rename itself, leaving the target naming the
 * *previous* complete generation. Either outcome is readable; this flush only
 * decides whether the newest save or the one before it survives a power loss.
 *
 * Best-effort by necessity: opening a directory is not portable (Windows
 * rejects it), and journalling filesystems usually replay the rename from the
 * log anyway. A failure here is therefore expected and silent.
 */
function fsyncParentDir(filePath: string): void {
  let dirFd: number | undefined
  try {
    dirFd = fs.openSync(path.dirname(filePath), 'r')
  } catch {
    return // No portable way to open the directory; skip the freshness flush.
  }
  try {
    fs.fsyncSync(dirFd)
  } catch {
    // See fsyncFile: unsupported on some filesystems, never fatal.
  } finally {
    try {
      if (dirFd !== undefined) {
        fs.closeSync(dirFd)
      }
    } catch {
      // Ignore; the data is already renamed into place.
    }
  }
}

/**
 * Write a file atomically AND durably: write to a temp file in the same
 * directory, fsync the data, rename over the target, then fsync the directory.
 * Chat files grow to multiple MB and are rewritten on every agent step, so a
 * plain writeFileSync interrupted by a crash/kill leaves truncated JSON that
 * hides the chat from /history — and without the data fsync, even this rename
 * pattern leaves a truncated file after a power loss (the name survives, the
 * data behind it does not; that torn file is what made resumed chats amnesiac).
 */
export function writeFileAtomic(filePath: string, data: string): void {
  const tmpPath = tempPathFor(filePath)
  try {
    const fd = fs.openSync(tmpPath, 'w')
    try {
      fs.writeFileSync(fd, data)
      fsyncFile(fd)
    } finally {
      fs.closeSync(fd)
    }
    fs.renameSync(tmpPath, filePath)
    fsyncParentDir(filePath)
  } catch (error) {
    try {
      fs.unlinkSync(tmpPath)
    } catch {
      // Ignore cleanup errors; the original error is what matters
    }
    throw error
  }
}

/**
 * Rename with a short bounded retry. On Windows the handle closed moments
 * earlier can take a beat to be released by the OS (antivirus/indexer hold a
 * scan lock), and the rename fails with EPERM/EBUSY/EACCES until it is — a
 * transient the sync path also experiences but rarely sees in tests.
 */
async function renameWithRetry(from: string, to: string): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      await fs.promises.rename(from, to)
      return
    } catch (error) {
      const code = (error as { code?: string }).code ?? ''
      if (attempt >= 4 || !/^(EPERM|EBUSY|EACCES)$/.test(code)) {
        throw error
      }
      await new Promise((resolve) => setTimeout(resolve, 10 * 2 ** attempt))
    }
  }
}

/**
 * Async twin of fsyncParentDir. It needs its own version because the whole
 * point of the async writer is to keep a multi-MB checkpoint off the
 * render/input thread, and a blocking directory sync would put it back.
 */
async function fsyncParentDirAsync(filePath: string): Promise<void> {
  let dirHandle: fs.promises.FileHandle | undefined
  try {
    dirHandle = await fs.promises.open(path.dirname(filePath), 'r')
  } catch {
    return // See fsyncParentDir: not portable, skip the freshness flush.
  }
  try {
    await dirHandle.sync()
  } catch {
    // See the sync path.
  }
  try {
    await dirHandle.close()
  } catch {
    // Ignore; the data is already renamed into place.
  }
}

/**
 * Async counterpart to writeFileAtomic. Used by the in-flight checkpoint
 * writer so serializing + flushing a multi-MB transcript doesn't block the
 * CLI's render/input thread. Same data-fsync, rename, directory-fsync order.
 */
export async function writeFileAtomicAsync(
  filePath: string,
  data: string,
): Promise<void> {
  const tmpPath = tempPathFor(filePath)
  let fileHandle: fs.promises.FileHandle | undefined
  try {
    fileHandle = await fs.promises.open(tmpPath, 'w')
    await fileHandle.writeFile(data)
    try {
      await fileHandle.sync()
    } catch {
      // See the sync path.
    }
    await fileHandle.close()
    fileHandle = undefined
    await renameWithRetry(tmpPath, filePath)
    await fsyncParentDirAsync(filePath)
  } catch (error) {
    // closeSync equivalents: FileHandle.close is idempotent-safe to attempt.
    try {
      await fileHandle?.close()
    } catch {
      // Ignore; the original error is what matters.
    }
    try {
      await fs.promises.unlink(tmpPath)
    } catch {
      // Ignore cleanup errors; the original error is what matters
    }
    throw error
  }
}
