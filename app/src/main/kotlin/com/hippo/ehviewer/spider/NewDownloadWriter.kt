package com.hippo.ehviewer.spider

import android.webkit.MimeTypeMap
import com.ehviewer.core.util.logcat
import com.ehviewer.core.util.withIOContext
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.exists
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.files.openFileDescriptor
import com.hippo.ehviewer.client.ehRequest
import com.hippo.ehviewer.util.sha1
import io.ktor.client.statement.bodyAsChannel
import io.ktor.http.contentLength
import io.ktor.utils.io.readAvailable
import okio.Path

internal data class StagedPage(val pending: PendingPublish, val page: PageFileInfo)

/** One unpacked page writer for new tasks, regardless of whether CBZ was selected. */
internal object NewDownloadWriter {
    private const val TAG = "NewDownloadWriter"
    fun temporaryName(index: Int, extension: String): String = ".ehviewer-task.${TaskStorage.pageName(index, extension)}.tmp"

    fun temporaryNameForTarget(targetName: String): String = ".ehviewer-task.$targetName.tmp"

    suspend fun stage(
        directory: Path,
        index: Int,
        url: String,
        referer: String?,
        onProgress: suspend (Long, Long, Int) -> Unit,
    ): StagedPage {
        require(directory.toString().startsWith('/')) { "Selected directory cannot atomically commit images" }
        var staged = false
        var temporary: Path? = null
        var stat: android.system.StructStat? = null
        try {
            return timeoutBySpeed(url, { header -> ehRequest(url, referer, builder = header) }, onProgress, { response ->
                val ext = MimeTypeMap.getFileExtensionFromUrl(url).lowercase().ifEmpty { "jpg" }
                require(TaskStorage.isSupportedName(index, ext)) { "Unsupported image extension: $ext" }
                val name = TaskStorage.pageName(index, ext)
                val target = directory / name
                require(!target.exists()) { "Destination page already exists: $name" }
                val temp = directory / (temporaryName(index, ext) + "." + java.util.UUID.randomUUID().toString())
                // Create exclusively: a reusable staging name or a pre-existing file is never overwritten.
                // Capture the FileDescriptor's identity before dup; only our exclusive path or dup(FD) may
                // later anchor cleanup. An O_EXCL failure can never be charged to an earlier attempt's file.
                var owned: android.system.StructStat? = null
                val pfd = withIOContext {
                    val fresh = android.system.Os.open(temp.toString(), android.system.OsConstants.O_CREAT or android.system.OsConstants.O_EXCL or android.system.OsConstants.O_WRONLY, 420)
                    // From this point the unique name was created exclusively by this attempt.
                    temporary = temp
                    try {
                        android.os.ParcelFileDescriptor.dup(fresh)
                    } finally {
                        android.system.Os.close(fresh)
                    }
                }
                // Record the opened inode before entering the stream. Any failure below still closes pfd.
                try {
                    owned = android.system.Os.fstat(pfd.fileDescriptor)
                } catch (e: Throwable) {
                    pfd.close()
                    throw e
                }
                // AutoCloseOutputStream takes ownership of pfd, including when the body acquisition fails.
                android.os.ParcelFileDescriptor.AutoCloseOutputStream(pfd).use<Unit> { out ->
                    val opened: android.system.StructStat = owned ?: error("Missing staging identity")
                    require((opened.st_mode and android.system.OsConstants.S_IFMT) == android.system.OsConstants.S_IFREG) { "Staging entry is not a regular file" }
                    stat = opened
                    val channel = response.bodyAsChannel()
                    val buffer = ByteArray(128 * 1024)
                    while (true) {
                        val n = channel.readAvailable(buffer, 0, buffer.size)
                        if (n < 0) break
                        if (n == 0) continue
                        out.write(buffer, 0, n)
                    }
                    out.flush()
                    out.getFD().sync()
                }
                val size = temp.metadataOrNull()?.size ?: error("Missing temporary image")
                require(size > 0 && stat?.st_size == size) { "Empty or changing temporary image" }
                val expected = response.contentLength()
                check(expected == null || expected < 0 || size == expected) { "Image length mismatch: $size != $expected" }
                response.headers["Content-Type"]?.let { type ->
                    val fromType = MimeTypeMap.getSingleton().getExtensionFromMimeType(type.substringBefore(';').trim())?.lowercase()
                    if (!fromType.isNullOrBlank()) require(fromType.equals(ext, ignoreCase = true) || fromType == "jpg" && ext == "jpeg" || fromType == "jpeg" && ext == "jpg") { "Server image type does not match the destination extension: $type" }
                }
                val actual = temp.sha1()
                val decoded = java.net.URI(url).rawPath
                val urlSha = decoded?.let { Regex("/h/([0-9a-fA-F]{40})(?:/|$)").find(it)?.groupValues?.get(1)?.lowercase() }
                if (urlSha != null) check(actual == urlSha) { "Image hash mismatch" }
                staged = true
                val identity = requireNotNull(stat)
                StagedPage(PendingPublish(temp.name, name, size, actual, device = identity.st_dev, inode = identity.st_ino), PageFileInfo(name, ext, size, actual))
            })
        } finally {
            if (!staged) {
                val file = temporary
                val owned = stat
                if (file != null) runCatching {
                    if (owned != null) TaskStorage.unlinkOwnedAlias(file, owned.st_dev, owned.st_ino)
                    else if (file.exists()) android.system.Os.remove(file.toString())
                }.onFailure { logcat(TAG, it) }
                // O_CREAT|O_EXCL succeeded for this random name before fstat; clean our newly created
                // empty entry even when fstat itself failed. Existing names can never reach here.
            }
        }
    }
}
