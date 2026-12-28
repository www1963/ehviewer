package com.hippo.ehviewer.spider

import com.ehviewer.core.database.model.DownloadInfo
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.exists
import com.ehviewer.core.files.find
import com.ehviewer.core.files.isDirectory
import com.ehviewer.core.files.list
import com.ehviewer.core.util.logcat
import com.hippo.ehviewer.download.downloadDir
import com.hippo.ehviewer.spider.SpiderQueen.Companion.SPIDER_INFO_FILENAME
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import moe.tarsin.coroutines.runSuspendCatching
import okio.Path

/**
 * Outcome of packing a single download item.
 */
sealed interface PackResult {
    /** A new archive was written, verified, and the loose images were removed. */
    data object Packed : PackResult

    /** Nothing to do: already archived, or the folder holds no packable images, or packing failed. */
    data object Skipped : PackResult
}

/**
 * Packs loose-image download folders into CBZ archives, one item at a time.
 *
 * The download list asks [probe] about rows as they become visible and offers [requestPack] only for
 * items whose folder holds loose images. Each item is handled independently in three steps: pack to
 * `<gid>.cbz`, verify the archive with the app's own reader ([verifyArchive]), and only then delete
 * the images it contains. A failure in any step leaves the previous state untouched, so the
 * operation is always resumable.
 */
object DownloadPacker {
    /** What the download list should show for an item's pack button. */
    enum class State {
        /** The finished folder still holds pages matching the download filename pattern. */
        PACKABLE,

        /** A pack is in flight for this item. */
        PACKING,

        /** Nothing to pack: already archived, no loose pages, or the folder is unreadable. */
        UNAVAILABLE,
    }

    private val _states = MutableStateFlow<Map<Long, State>>(emptyMap())

    /**
     * Probe results and in-flight markers keyed by gid. Entries only exist for items the list has
     * actually shown; clearing is handled by [clearProbeCache].
     */
    val states: StateFlow<Map<Long, State>> = _states.asStateFlow()

    /**
     * Outlives the download list so a pack keeps running after the screen is left. Packing is
     * serialized because the native archive verification uses global state.
     */
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val packMutex = Mutex()

    /**
     * Classifies [info] from a single directory listing: finished, readable folder and at least
     * one loose page. An existing final archive does not hide remaining pages. Page completeness
     * and image integrity are deliberately left to [packOne], which only runs after the user taps
     * the button.
     *
     * Must be called from an IO context. Items already being packed keep [State.PACKING].
     */
    suspend fun probe(info: DownloadInfo) {
        if (info.state != DownloadInfo.STATE_FINISH) return
        val gid = info.gid
        if (_states.value[gid] == State.PACKING) return
        // list() yields an empty list for an unreadable or unmounted folder, which is classified as
        // unavailable; a folder that cannot be read right now simply gets no pack button.
        val names = info.downloadDir?.list()?.map { it.name }.orEmpty()
        // Archives can look like page names when the gid has eight digits. They are not loose pages.
        fun isLoosePage(name: String) = name.matches(FileNameRegex) &&
            name != "$gid.cbz" && name != "$gid.zip" && name != "$gid.cbz$TEMP_SUFFIX"
        val state = when {
            names.isEmpty() -> State.UNAVAILABLE
            names.any(::isLoosePage) -> State.PACKABLE
            else -> State.UNAVAILABLE
        }
        // The caller may cancel while the blocking listing runs (left the screen, or a newer finish
        // event superseded this probe); a cancelled probe must not leave its result behind.
        currentCoroutineContext().ensureActive()
        _states.update { current -> if (current[gid] == State.PACKING) current else current + (gid to state) }
    }

    /**
     * Packs [info] if it is currently [State.PACKABLE]; repeated taps and non-packable items are
     * ignored. [onFinished] is invoked on a background thread after the state has been updated.
     */
    fun requestPack(info: DownloadInfo, onFinished: (PackResult) -> Unit = {}) {
        val gid = info.gid
        val previous = _states.getAndUpdate { current ->
            if (current[gid] == State.PACKABLE) current + (gid to State.PACKING) else current
        }
        if (previous[gid] != State.PACKABLE) return
        scope.launch {
            val result = packMutex.withLock { packOne(info) }
            _states.update { current ->
                current + (gid to if (result == PackResult.Packed) State.UNAVAILABLE else State.PACKABLE)
            }
            onFinished(result)
        }
    }

    /** Drops cached probe results for the download list, keeping in-flight pack markers. */
    fun clearProbeCache() {
        _states.update { current -> current.filterValues { it == State.PACKING } }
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
     * Never throws: any failure is logged and reported as [PackResult.Skipped] so the item can be
     * retried without affecting other items.
     */
    private suspend fun packOne(info: DownloadInfo): PackResult = runSuspendCatching {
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
}
