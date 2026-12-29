package com.hippo.ehviewer.spider

import android.os.ParcelFileDescriptor
import android.system.Os
import android.system.OsConstants
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.exists
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.files.openFileDescriptor
import com.ehviewer.core.util.logcat
import com.ehviewer.core.util.withIOContext
import com.hippo.ehviewer.jni.abortZipWriter
import com.hippo.ehviewer.jni.finishZipWriter
import com.hippo.ehviewer.jni.newZipWriter
import com.hippo.ehviewer.jni.writeZipEntry
import com.hippo.ehviewer.util.sha1
import java.util.UUID
import java.util.zip.CRC32
import java.util.zip.ZipFile
import kotlinx.coroutines.CancellationException
import okio.Path

/** New-task-only verified CBZ writer. The old SpiderDen/libarchive batch path is unchanged. */
internal class NewCbzBuilder(private val dir: Path, private val task: NewDownloadTask) {
    suspend fun buildAndPublish(): NewDownloadTask {
        require(task.phase == TaskStorage.Phase.PACKING && task.archiveRequested && !task.archivePublished && !task.ownArchive) { "Unexpected archive state" }
        val final = dir / "${task.gid}.cbz"
        require(!final.exists() && !(dir / "${task.gid}.zip").exists()) { "An archive already occupies this gallery directory; nothing was overwritten" }
        val temp = dir / TaskStorage.archiveTemporaryName(task.gid, UUID.randomUUID().toString())
        var createdFd: ParcelFileDescriptor? = null
        var ownedStat: android.system.StructStat? = null
        var ownTempCreated = false
        try {
            // Exclusively create a fresh mirror. No existing same-named temp or final archive is overwritten.
            var openedStat: android.system.StructStat? = null
            var openedFd: ParcelFileDescriptor? = null
            withIOContext {
                val fresh = Os.open(temp.toString(), OsConstants.O_CREAT or OsConstants.O_EXCL or OsConstants.O_WRONLY, 420)
                ownTempCreated = true
                var duplicated: ParcelFileDescriptor? = null
                try {
                    val opened: ParcelFileDescriptor = ParcelFileDescriptor.dup(fresh)
                    duplicated = opened
                    val stat = Os.fstat(opened.fileDescriptor)
                    openedStat = stat
                    check((stat.st_mode and OsConstants.S_IFMT) == OsConstants.S_IFREG) { "Archive staging entry is not a regular file" }
                    openedFd = opened
                    duplicated = null
                } catch (e: Throwable) {
                    duplicated?.close()
                    throw e
                } finally {
                    Os.close(fresh)
                }
            }
            val output = openedFd ?: error("Missing archive staging descriptor")
            ownedStat = openedStat ?: error("Missing archive staging identity")
            createdFd = output
            val inputs = withIOContext { TaskStorage.verifiedPackInputs(dir, task) }
            // Finish the live candidate metadata while the build has not committed anything yet.
            val ordered = buildList {
                for (i in 0 until task.pages) add(inputs[TaskStorage.pageName(i, task.committed.getValue(i).extension)] ?: error("Missing verified page $i"))
                add(inputs[COMIC_INFO_FILE] ?: error("Missing verified XML"))
            }
            writeArchive(output.fd, ordered)
            withIOContext {
                val fd = output
                createdFd = null
                fd.close()
            }
            // Read the ZIP back through an independent reader before publishing its final name.
            withIOContext { inspectArchive(temp, ordered) }
            val stored = withIOContext {
                val size = temp.metadataOrNull()?.size ?: error("Archive staging file disappeared")
                require(size > 0) { "Empty archive staging file" }
                val identity = ownedStat ?: error("Missing archive staging identity")
                TaskStorage.publishPending(dir, PendingPublish(temp.name, final.name, size, temp.sha1(), isArchive = true, device = identity.st_dev, inode = identity.st_ino), task)
            }
            // Recheck every committed input after staging and before claiming the final name.
            withIOContext { TaskStorage.verifiedPackInputs(dir, stored) }
            var linkFailure: Throwable? = null
            try {
                // Link never replaces an existing path. A non-EEXIST failure is not proof the destination was taken.
                withIOContext { Os.link(temp.toString(), final.toString()) }
            } catch (e: Throwable) { linkFailure = e }
            if (linkFailure != null) {
                // Only reconcilePending may consume the durable intent, after checking the actual target
                // content. If it proves publication despite an ambiguous link error, return that success;
                // a foreign target remains untouched and only our own exclusive staging inode is removed.
                val confirmed = withIOContext {
                    val current = TaskStorage.load(dir) ?: stored
                    val reconciled = TaskStorage.reconcilePending(dir, current)
                    if (reconciled.phase == TaskStorage.Phase.RELEASING) return@withIOContext reconciled
                    val latest = TaskStorage.load(dir) ?: reconciled
                    TaskStorage.save(dir, latest.copy(error = "Final archive link was not confirmed; sources and XML were retained"))
                    null
                }
                if (confirmed != null) return confirmed
                throw IllegalStateException("Final archive link was not created or confirmed; sources and XML were retained", linkFailure)
            }
            // Reconcile against the durable digest. The inode check does not replace that content proof.
            // The staging name now still links the published inode; removing it below leaves exactly the final file.
            val finalStat = withIOContext { Os.stat(final.toString()) }
            val stagingStat = ownedStat ?: error("Missing staging inode identity")
            check(finalStat.st_dev == stagingStat.st_dev && finalStat.st_ino == stagingStat.st_ino && finalStat.st_size > 0) { "Published name does not match the staging inode" }
            val recovered = withIOContext { TaskStorage.reconcilePending(dir, stored) }
            check(recovered.archivePublished && recovered.ownArchive && recovered.phase == TaskStorage.Phase.RELEASING) { "Archive publication was not confirmed" }
            return recovered
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logcat(TAG, e)
            throw e
        } finally {
            createdFd?.let { pfd -> runCatching { withIOContext { pfd.close() } }.onFailure { logcat(TAG, it) } }
            val own = ownedStat
            // A confirmed final remains a hard link after this alias is removed. An unconfirmed/foreign
            // final is never touched; clean up only our exclusive staging inode by identity, not by name.
            if (own != null) runCatching { withIOContext {
                TaskStorage.unlinkOwnedAlias(temp, own.st_dev, own.st_ino)
            } }.onFailure { logcat(TAG, it) }
            if (ownTempCreated && own == null) runCatching { withIOContext { if (Os.stat(temp.toString()).st_mode != 0) Os.unlink(temp.toString()) } }.onFailure { logcat(TAG, it) }
        }
    }

    // Native read/write may block. Even callers within IO are moved to an IO dispatcher here.
    private suspend fun writeArchive(outputFd: Int, inputs: List<PageFileInfo>) = withIOContext {
        var handle = 0L
        var completed = false
        try {
            // Destination fd stays owned by buildAndPublish; native writer owns only its libarchive handle.
            handle = newZipWriter(outputFd)
            check(handle != 0L) { "Cannot open bounded ZIP writer" }
            for (input in inputs) {
                // Only one source at a time: it is closed before the next iteration opens anything.
                (dir / input.name).openFileDescriptor("r").use { source ->
                    check(writeZipEntry(handle, source.fd, input.name, input.size, input.sha1)) { "Archive entry failed validation: ${input.name}" }
                }
            }
            val ownedHandle = handle
            handle = 0
            // finishZipWriter always releases the native handle and drains/closes the ZIP only on success.
            check(finishZipWriter(ownedHandle)) { "Archive finalization failed" }
            completed = true
        } catch (e: Throwable) {
            // Native writer may own a partially filled entry or buffered fd. Abort it with a non-open fd,
            // which must never call archive_write_close on a partial archive. The output mirror is temporary and
            // is never published unless a fresh independent ZipFile readback succeeds.
            // A success/failure from finishZipWriter already released the handle; only unfinished sessions abort here.
            if (completed.not() && handle != 0L) runCatching { abortZipWriter(handle) }.onFailure { logcat(TAG, it) }
            throw e
        }
    }

    private fun inspectArchive(temp: Path, inputs: List<PageFileInfo>) {
        ZipFile(temp.toFile()).use { zip ->
            val entries = zip.entries().toList()
            check(entries.size == inputs.size) { "Archive entry count mismatch: ${entries.size} != ${inputs.size}" }
            for (i in inputs.indices) {
                val expected = inputs[i]
                val entry = entries[i]
                check(!entry.isDirectory && entry.name == expected.name) { "Archive member order/name mismatch at ${i + 1}" }
                check(entry.size == expected.size) { "Archive member size mismatch: ${expected.name}" }
                val crc = CRC32()
                val sha = java.security.MessageDigest.getInstance("SHA-1")
                // Validate the metadata entry during the same bounded streaming pass without keeping
                // a second unbounded copy of the comment/XML or reopening the archive stream.
                val xmlBytes = if (expected.name == COMIC_INFO_FILE) BoundedByteSink(expected.size) else null
                var count = 0L
                zip.getInputStream(entry).use { input ->
                    val buffer = ByteArray(128 * 1024)
                    while (true) {
                        val n = input.read(buffer)
                        if (n < 0) break
                        crc.update(buffer, 0, n)
                        sha.update(buffer, 0, n)
                        count += n
                        check(count <= expected.size) { "Archive member expanded beyond its committed size: ${expected.name}" }
                        xmlBytes?.write(buffer, 0, n)
                    }
                }
                check(count == expected.size) { "Archive member truncated: ${expected.name}" }
                check(entry.crc == -1L || entry.crc == crc.value) { "Archive member CRC mismatch: ${expected.name}" }
                check(sha.digest().joinToString("") { "%02x".format(it) } == expected.sha1) { "Archive member digest mismatch: ${expected.name}" }
                if (xmlBytes != null) {
                    val catalog = readComicInfoBytes(xmlBytes.snapshot()) ?: error("Packed ComicInfo cannot be parsed")
                    check(catalog.pageCount == task.pages && catalog.web?.trimEnd('/') == com.hippo.ehviewer.client.EhUrl.getGalleryDetailUrl(task.gid, task.token).trimEnd('/')) { "Packed ComicInfo identity mismatch" }
                }
            }
        }
    }

    /** The metadata digest already bounds the payload; refuse an overlong read and avoid readBytes growth. */
    private class BoundedByteSink(private val expected: Long) : java.io.ByteArrayOutputStream() {
        override fun write(b: ByteArray, off: Int, len: Int) {
            check(len >= 0 && size().toLong() + len <= expected) { "Archive XML expanded beyond its verified size" }
            super.write(b, off, len)
        }

        fun snapshot(): ByteArray = toByteArray()
    }

    companion object { private const val TAG = "NewCbzBuilder" }
}
