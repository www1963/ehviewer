package com.hippo.ehviewer.spider

import arrow.fx.coroutines.parMapNotNull
import com.ehviewer.core.database.model.DownloadInfo
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.exists
import com.ehviewer.core.files.find
import com.ehviewer.core.files.isDirectory
import com.ehviewer.core.files.list
import com.ehviewer.core.model.GalleryInfo
import com.ehviewer.core.util.logcat
import com.hippo.ehviewer.client.EhUtils
import com.hippo.ehviewer.download.DownloadManager
import com.hippo.ehviewer.download.archiveFile
import com.hippo.ehviewer.download.downloadDir
import com.hippo.ehviewer.spider.SpiderQueen.Companion.SPIDER_INFO_FILENAME
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import moe.tarsin.coroutines.runSuspendCatching
import okio.Path

/**
 * Outcome of packing a single download item.
 */
sealed interface PackResult {
    /** A new archive was written, verified, and the loose images were removed. */
    data object Packed : PackResult

    /** Nothing to do: already archived, or the folder holds no packable images. */
    data object Skipped : PackResult
}

/**
 * Batch-converts loose-image download folders into CBZ archives.
 *
 * Each item is handled independently and in three steps: pack to `<gid>.cbz`, verify the archive
 * with the app's own reader ([verifyArchive]), and only then delete the images it contains. A
 * failure in any step leaves the previous state untouched, so the operation is always resumable.
 */
object DownloadPacker {
    /**
     * Items are examined in parallel, but directory listings go through FUSE on Android and
     * saturating it makes the whole phone sluggish; a modest bound keeps the scan responsive.
     */
    private const val SCAN_CONCURRENCY = 8

    /**
     * Download items that could be packed: finished, on disk, and without an existing archive.
     *
     * Reads [DownloadManager.downloadInfoList] rather than walking the download directory, so this
     * never touches folders the app did not create.
     *
     * Cost: only `stat` calls — one directory check plus one archive probe per candidate, both on
     * paths derived from the known gid. Deliberately no `list()` here: enumerating a folder's entries
     * costs far more than a lookup and would dominate the scan on a large library. Whether a folder
     * actually holds loose images is decided during packing, where the listing is unavoidable
     * anyway; an empty folder simply reports [PackResult.Skipped].
     *
     * [onProgress] receives (examined, total) so the caller can show that the scan is alive.
     */
    suspend fun scan(onProgress: suspend (Int, Int) -> Unit = { _, _ -> }): List<DownloadInfo> {
        val candidates = DownloadManager.downloadInfoList
        val total = candidates.size
        val examined = AtomicInteger(0)
        return candidates.parMapNotNull(concurrency = SCAN_CONCURRENCY) { info ->
            // Called from several coroutines at once; the caller must make its sink thread-safe.
            onProgress(examined.incrementAndGet(), total)
            if (info.state != DownloadInfo.STATE_FINISH || info.dirname == null) return@parMapNotNull null
            // One probe covers both "<gid>.cbz" and "<gid>.zip".
            if (info.archiveFile != null) return@parMapNotNull null
            val dir = info.downloadDir ?: return@parMapNotNull null
            runSuspendCatching { dir.isDirectory }.getOrDefault(false).let { exists -> info.takeIf { exists } }
        }
    }

    /**
     * How many pages this folder is supposed to hold, or null when no reliable source says.
     *
     * Two sources are consulted, most authoritative first:
     * - `SpiderInfo.pages` (`.ehviewer`), written by the downloader and therefore the true page count
     * - `ComicInfo.PageCount`, written when metadata was generated
     *
     * Returning null means "unknown", in which case packing proceeds: refusing to act on items with
     * no metadata would leave old downloads permanently unpackable.
     */
    private fun expectedPageCount(dir: Path): Int? {
        runSuspendCatching {
            dir.find(SPIDER_INFO_FILENAME)?.let { readCompatFromPath(it)?.pages }
        }.getOrNull()?.takeIf { it > 0 }?.let { return it }

        return runSuspendCatching {
            dir.find(COMIC_INFO_FILE)?.let { readComicInfo(it)?.pageCount }
        }.getOrNull()?.takeIf { it > 0 }
    }

    /**
     * Packs one item. Returns [PackResult.Packed] only when the archive was verified and the source
     * images were deleted.
     *
     * Never throws: any failure is logged and reported as [PackResult.Skipped] so a single bad item
     * cannot abort the batch.
     */
    suspend fun packOne(info: DownloadInfo): PackResult = runSuspendCatching {
        val dirname = info.dirname ?: return@runSuspendCatching PackResult.Skipped
        val dir = info.downloadDir?.takeIf { it.isDirectory } ?: return@runSuspendCatching PackResult.Skipped
        val gid = info.gid
        if (dir.find("$gid.zip") != null) return@runSuspendCatching PackResult.Skipped
        val archive = dir.find("$gid.cbz") ?: dir / "$gid.cbz"
        if (archive.exists()) return@runSuspendCatching PackResult.Skipped

        val images = dir.list().filter { it.name.matches(FileNameRegex) }
        if (images.isEmpty()) return@runSuspendCatching PackResult.Skipped

        // Completeness gate: a folder can be missing pages (interrupted download, manual deletion)
        // while still looking packable. Packing it would produce a truncated archive and, worse,
        // delete the originals, so the expected page count must match what is actually on disk.
        val expectedPages = expectedPageCount(dir)
        if (expectedPages != null && images.size < expectedPages) {
            logcat("DownloadPacker") {
                "incomplete: $gid has ${images.size} of $expectedPages pages, leaving it alone"
            }
            return@runSuspendCatching PackResult.Skipped
        }

        // DownloadInfo implements GalleryInfo, so it can be passed straight through.
        if (!SpiderDen(info, dirname).archiveExistingImages()) return@runSuspendCatching PackResult.Skipped

        if (!verifyArchive(archive, images.size)) {
            // The archive is unusable; drop it so the item stays eligible for a later retry.
            logcat("DownloadPacker") { "verification failed for $gid, discarding archive" }
            archive.delete()
            return@runSuspendCatching PackResult.Skipped
        }

        // Only now are the originals expendable. Keep .ehviewer (download bookkeeping) and the
        // thumbnail; delete just the page images that went into the archive.
        images.forEach { path -> runCatching { path.delete() }.onFailure { e -> logcat("DownloadPacker", e) } }
        PackResult.Packed
    }.getOrElse { throwable ->
        logcat("DownloadPacker", throwable)
        PackResult.Skipped
    }

    /**
     * Packs [items] one at a time, stopping at the next item boundary once [cancelled] is set.
     *
     * Progress is reported through [onProgress] as (finished, current item name). Packing a single
     * item is never interrupted, so cancellation cannot leave a half-written archive behind.
     */
    suspend fun packAll(
        items: List<DownloadInfo>,
        cancelled: AtomicBoolean,
        onProgress: suspend (Int, String) -> Unit,
    ): Int {
        var packed = 0
        items.forEachIndexed { index, info ->
            if (cancelled.get()) return packed
            onProgress(index, info.galleryInfo.getSuitableTitleForPacking())
            if (packOne(info) == PackResult.Packed) packed++
        }
        onProgress(items.size, "")
        return packed
    }
    private fun GalleryInfo.getSuitableTitleForPacking(): String = runCatching {
        EhUtils.getSuitableTitle(this)
    }.getOrDefault(gid.toString())
}
