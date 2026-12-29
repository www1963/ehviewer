package com.hippo.ehviewer.spider

import com.ehviewer.core.files.list
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.util.withIOContext
import com.hippo.ehviewer.util.sha1
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write
import okio.Path

/** In-memory page lookup for one new task; never scans the legacy cache or names of other pages. */
internal class NewDownloadPageIndex(val directory: Path) {
    private val lock = ReentrantReadWriteLock()
    private val byPage = HashMap<Int, PageFileInfo>()

    init {
        require(directory.toString().startsWith('/')) { "New tasks require a local directory" }
    }

    fun reset(committed: Map<Int, PageFileInfo>) = lock.write {
        byPage.clear()
        byPage.putAll(committed)
    }

    /** One recovery enumeration for names only; actual existence/content recheck happens before commit. */
    fun resetExisting(names: Set<String>, committed: Map<Int, PageFileInfo>): Map<Int, PageFileInfo> {
        return lock.write {
            byPage.clear()
            for ((index, page) in committed) {
                if (index >= 0 && page.name == TaskStorage.pageName(index, page.extension) && page.name in names) byPage[index] = page
            }
            LinkedHashMap(byPage.toSortedMap())
        }
    }

    suspend fun listNames(): Set<String> = withIOContext { directory.list().map { it.name }.toSet() }

    fun record(index: Int, page: PageFileInfo): Map<Int, PageFileInfo> = lock.write {
        require(index >= 0 && page.name == TaskStorage.pageName(index, page.extension)) { "Unexpected committed page" }
        byPage[index] = page
        LinkedHashMap(byPage).toSortedMap()
    }

    fun forget(index: Int): Map<Int, PageFileInfo> = lock.write {
        byPage.remove(index)
        LinkedHashMap(byPage).toSortedMap()
    }

    fun snapshot(): Map<Int, PageFileInfo> = lock.read { LinkedHashMap(byPage).toSortedMap() }

    fun locate(index: Int): Path? = lock.read { byPage[index] }?.let { directory / it.name }

    /** Read-only existence/content recheck outside the index lock. No legacy or download state effect. */
    suspend fun verify(index: Int): Boolean {
        val page = lock.read { byPage[index] } ?: return false
        val file = directory / page.name
        val ok = withIOContext {
            val metadata = file.metadataOrNull()
            metadata?.isRegularFile == true && metadata.size == page.size && runCatching { file.sha1() }.getOrNull() == page.sha1
        }
        if (!ok) lock.write { if (byPage[index] == page) byPage.remove(index) }
        return ok
    }

    suspend fun readOnlyFile(index: Int): Path? = locate(index)?.takeIf { verify(index) }
}
