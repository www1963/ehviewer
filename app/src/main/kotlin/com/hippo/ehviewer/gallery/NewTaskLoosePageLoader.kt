package com.hippo.ehviewer.gallery

import arrow.autoCloseScope
import com.ehviewer.core.files.isFile
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.files.read
import com.ehviewer.core.files.write
import com.ehviewer.core.model.GalleryInfo
import com.ehviewer.core.util.logcat
import com.hippo.ehviewer.client.EhUtils
import com.hippo.ehviewer.download.downloadLocation
import com.hippo.ehviewer.image.ImageSource
import com.hippo.ehviewer.image.byteBufferSource
import com.hippo.ehviewer.spider.NewDownloadTask
import com.hippo.ehviewer.spider.PageFileInfo
import com.hippo.ehviewer.spider.TaskStorage
import com.hippo.ehviewer.util.hasAds
import com.hippo.ehviewer.util.sha1
import java.nio.ByteBuffer
import java.security.MessageDigest
import kotlinx.coroutines.coroutineScope
import kotlinx.io.readByteArray
import moe.tarsin.kt.install
import okio.Path

/** Read-only unpacked-page view of a validated task snapshot. No page requests or manifest writes occur. */
suspend inline fun <T> useNewTaskLoosePageLoader(info: GalleryInfo, startPage: Int, task: NewDownloadTask, crossinline block: suspend (PageLoader) -> T): T = autoCloseScope {
    // PageLoader needs a real CoroutineScope receiver, as provided by the existing archive/legacy
    // loaders. The outer scope owns closure; the inner scope bounds all opened page resources.
    coroutineScope {
        val dir = downloadLocation / task.dirname
        val committed = task.committed.toMap()
        val loader = install(
            object : PageLoader(this, info, startPage, task.pages, info.hasAds) {
                override val title by lazy { EhUtils.getSuitableTitle(info) }
                override fun getImageExtension(index: Int): String? = committed[index]?.extension
                override fun prefetchPages(pages: List<Int>, bounds: IntRange) = Unit
                override fun onRequest(index: Int, force: Boolean, orgImg: Boolean) {
                    if (committed[index] == null) notifyPageFailed(index, "Page ${index + 1} has not been downloaded yet") else notifySourceReady(index)
                }

                override fun save(index: Int, file: Path): Boolean = runCatching {
                    val page = committed[index] ?: error("Page ${index + 1} is not committed")
                    val bytes = readVerifiedBytes(dir / page.name, page)
                    // Explicit export/share only. Source and commit state are not modified.
                    file.write { write(bytes) }
                    true
                }.getOrElse { logcat(it); false }

                override fun openSource(index: Int): ImageSource {
                    val page = committed[index] ?: error("Page ${index + 1} is not committed")
                    // An in-memory snapshot avoids handing a mutable file path to decoders. Verification precedes the read.
                    val bytes = readVerifiedBytes(dir / page.name, page)
                    return byteBufferSource(ByteBuffer.wrap(bytes)) {}
                }
            },
        )
        block(loader)
    }
}

private fun readVerifiedBytes(source: Path, page: PageFileInfo): ByteArray {
    fun verified(): Boolean {
        val metadata = source.metadataOrNull()
        return metadata?.isRegularFile == true && metadata.size == page.size && runCatching { source.sha1() }.getOrNull() == page.sha1
    }
    check(verified()) { "Committed page ${page.name} is missing or changed on disk" }
    val bytes = source.read { readByteArray() }
    require(bytes.size.toLong() == page.size) { "Page length changed" }
    val digest = MessageDigest.getInstance("SHA-1").digest(bytes).joinToString("") { "%02x".format(it) }
    check(digest == page.sha1) { "Page contents changed on disk" }
    return bytes
}
