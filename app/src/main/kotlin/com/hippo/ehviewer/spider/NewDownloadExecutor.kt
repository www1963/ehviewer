package com.hippo.ehviewer.spider

import com.ehviewer.core.database.model.DownloadInfo
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.exists
import com.ehviewer.core.files.isFile
import com.ehviewer.core.files.mkdirs
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.files.moveTo
import com.ehviewer.core.util.logcat
import com.ehviewer.core.util.withIOContext
import com.hippo.ehviewer.Settings
import com.hippo.ehviewer.client.EhEngine
import com.hippo.ehviewer.client.EhUrl
import com.hippo.ehviewer.client.EhUtils
import com.hippo.ehviewer.client.exception.FatalException
import com.hippo.ehviewer.client.exception.QuotaExceededException
import com.hippo.ehviewer.download.DownloadManager
import com.hippo.ehviewer.util.displayString
import com.hippo.ehviewer.util.sha1
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import okio.Path

/** Executes only new tasks. Whether CBZ was chosen changes only the post-download stage. */
internal class NewDownloadExecutor(private val info: DownloadInfo, private val listener: DownloadManager?) {
    private val gid = info.gid
    private val token = info.token
    private val directory = TaskStorage.dirOf(info, requireNotNull(info.dirname) { "Download directory is not assigned" })
    private val stateLock = Any()
    // Holds an entire durable manifest read-modify-write (including a pending rename) across IO hops.
    private val manifestLock = Mutex()
    private val metadataLock = Mutex()
    private val pTokenLock = Mutex()
    private val showKeyLock = Mutex()
    private var showKey: String? = null
    private var pTokens: Map<Int, String> = emptyMap()
    private var task: NewDownloadTask = NewDownloadTask(
        gid = gid, token = token, dirname = info.dirname!!,
        pages = info.pages.coerceAtLeast(0), archiveRequested = false, phase = Phase.META,
    )
    private val index = NewDownloadPageIndex(directory)

    /** Synchronous final snapshot after manifestLock is released; publish and release are separate outcomes. */
    fun latestSnapshot(): NewDownloadTask = synchronized(stateLock) { task }

    private suspend fun write(next: NewDownloadTask): NewDownloadTask = manifestLock.withLock { writeUnlocked(next) }

    private suspend fun writeUnlocked(next: NewDownloadTask): NewDownloadTask = withIOContext {
        try {
            TaskStorage.save(directory, next)
        } catch (e: Throwable) {
            // A failed manifest write may race with a rollback of in-memory state; always leave reload authoritative.
            runCatching { TaskStorage.load(directory)?.let { persisted -> synchronized(stateLock) { task = persisted } } }
            throw e
        }
        synchronized(stateLock) { task = next }
        next
    }

    private suspend fun reload(): NewDownloadTask = manifestLock.withLock { reloadUnlocked() }

    private suspend fun reloadUnlocked(): NewDownloadTask = withIOContext {
        val loaded = TaskStorage.load(directory) ?: error("Task manifest disappeared")
        require(loaded.gid == gid && loaded.token == token && loaded.dirname == info.dirname) { "Task manifest belongs to another gallery" }
        val recovered = TaskStorage.reconcilePending(directory, loaded)
        val updated = if (recovered.committed.size > loaded.committed.size) {
            val indexAfter = recovered.committed.keys.first { it !in loaded.committed.keys }
            val page = recovered.committed[indexAfter]!!
            // Fresh page recovery: the target was checked by reconciliation before it is indexed.
            val indexed = recovered.copy(committed = index.record(indexAfter, page))
            TaskStorage.save(directory, indexed)
            indexed
        } else recovered
        // Publish the snapshot only after IO and persistence finish. No suspension or persistent
        // reconciliation may happen while holding this JVM monitor.
        synchronized(stateLock) {
            task = updated
            if (recovered.committed.size > loaded.committed.size) {
                info.finished = updated.committed.size
                info.downloaded = updated.committed.size
                info.total = updated.pages
            }
        }
        updated
    }

    /** Only first creation captures the switch; retries keep the original task's scope. */
    suspend fun awaitReady(): NewDownloadTask {
        require(recoveredDirIsLocal()) { "New tasks require a local download directory" }
        val loaded = withIOContext {
            require(directory.toString().startsWith('/')) { "New tasks require a local directory" }
            // A dispatched task must not take over a directory with an existing manifest for another
            // gallery. Only resume a validated manifest for this gid or report a damaged own claim;
            // never adopt unrelated existing files as a new task.
            val persisted = TaskStorage.load(directory)
            when {
                persisted != null && persisted.gid != gid -> error("Task manifest belongs to another gallery; existing files are untouched")
                persisted != null && persisted.token != token -> error("Task manifest token does not match the requested gallery; existing files are untouched")
                persisted != null -> persisted
                TaskStorage.hasNewTaskClaim(directory) -> error("Task manifest is damaged or unrecognized; existing files are untouched")
                else -> {
                    // Retry may encounter files restored or removed while queued. Only an unused local
                    // directory with no task claim is eligible for first creation.
                    require(!TaskStorage.freshCreationBlocked(directory, gid)) { "Directory already contains existing files or another task; nothing was claimed" }
                    directory.mkdirs()
                    // The first and only creation point captures the switch. Retries never overwrite it.
                    val created = NewDownloadTask(gid = gid, token = token, dirname = info.dirname!!, pages = info.pages.coerceAtLeast(0), archiveRequested = Settings.saveAsCbz.value, phase = Phase.META)
                    TaskStorage.save(directory, created)
                    TaskStorage.markTask(directory, gid)
                    created
                }
            }
        }
        require(loaded.gid == gid && loaded.token == token && loaded.dirname == info.dirname) { "Task manifest belongs to another gallery" }
        synchronized(stateLock) { task = loaded }
        // The durable manifest is authoritative after restart, including when the initial gallery record
        // supplied a zero page count. Publish that count in memory now; completion persists the row.
        if (loaded.pages > 0) info.pages = loaded.pages
        info.total = loaded.pages.takeIf { it > 0 } ?: info.pages
        if (loaded.phase == Phase.IMAGES) {
            val intact = withIOContext { TaskStorage.verifiedPages(directory, loaded) }
            if (intact.size != loaded.committed.size) {
                val names = index.listNames()
                write(loaded.copy(committed = index.resetExisting(names, intact), error = null))
            } else index.reset(loaded.committed)
            info.finished = intact.size
            info.downloaded = intact.size
        } else if (loaded.archivePublished) {
            // Published tasks need no page-by-page hash pass to complete unrelated bookkeeping.
            index.reset(emptyMap())
            info.finished = loaded.committed.size
            info.downloaded = loaded.committed.size
        } else if (loaded.phase != Phase.META) index.reset(loaded.committed)
        listener?.onNewTaskPages(info, info.total)
        return loaded
    }

    private fun recoveredDirIsLocal() = directory.toString().startsWith('/')

    private suspend fun metadataFirst(): NewDownloadTask {
        val loaded = reload()
        // Once this task has published its own final CBZ, the external XML is just a source
        // pending release. Cleanup retries must not re-require it or issue any new downloads.
        if (loaded.archivePublished) {
            loaded.committed.keys.firstOrNull()?.let { index.record(it, loaded.committed.getValue(it)) }
            return loaded
        }
        if (loaded.phase != Phase.META) {
            check(TaskStorage.comicInfoOk(directory, loaded)) { "Committed metadata is missing or changed; inputs were retained for recovery" }
            return loaded
        }
        var current: NewDownloadTask
        return metadataLock.withLock {
            current = reload()
            if (current.archivePublished) {
                current.committed.keys.firstOrNull()?.let { index.record(it, current.committed.getValue(it)) }
                return@withLock current
            }
            if (current.phase != Phase.META) {
                check(TaskStorage.comicInfoOk(directory, current)) { "Metadata is not valid" }
                return@withLock current
            }
            try {
                val meta = TaskStorage.prepareComicInfo(current, info, directory)
                val next = current.copy(pages = meta.pages, comicInfoSha1 = meta.sha1, phase = Phase.IMAGES, error = null)
                write(next)
                info.pages = meta.pages
                info.total = meta.pages
                next
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                // Only publish a metadata error while still in META. Never roll back committed XML or IMAGES state.
                manifestLock.withLock {
                    val persisted = runCatching { reloadUnlocked() }.getOrNull()
                    if (persisted?.phase == Phase.META) {
                        runCatching { writeUnlocked(persisted.copy(error = e.displayString())) }.onFailure { logcat(TAG, it) }
                        info.error = e.displayString()
                    }
                }
                throw e
            }
        }
    }

    private suspend fun emitProgress(index: Int, error: String? = null) {
        val cur = synchronized(stateLock) { task }
        if (error == null) listener?.onNewTaskPageSucceeded(info, index, cur.committed.size, cur.pages)
        else listener?.onNewTaskPageFailed(info, index, error, cur.committed.size, cur.pages)
    }

    private suspend fun requireMetadataAndInputs(t: NewDownloadTask) {
        check(TaskStorage.comicInfoOk(directory, t)) { "Metadata is not valid; page requests are stopped" }
        val actual = withIOContext { TaskStorage.verifiedPages(directory, t) }
        val missing = (0 until t.pages).any { it !in actual }
        if (missing || actual.size != t.committed.size) {
            val names = index.listNames()
            val corrected = t.copy(committed = index.resetExisting(names, actual), error = null)
            write(corrected)
            error("Committed inputs are incomplete or changed; resume downloads missing pages")
        }
    }

    suspend fun run(onFinished: suspend (Throwable?) -> Unit) {
        var failure: Throwable? = null
        try {
            var t = awaitReady()
            val beforeMetadata = t
            t = metadataFirst()
            val restored = if (beforeMetadata.phase == Phase.IMAGES || beforeMetadata.phase == Phase.PACKING) withIOContext { TaskStorage.verifiedPages(directory, t) } else emptyMap()
            when (t.phase) {
                Phase.PACKING -> {
                    // No archive has been published in this phase. A source file removed by someone else may be
                    // fetched again; changed files at existing names are never overwritten or deleted here.
                    if (restored.size != t.committed.size || index.snapshot() != restored) {
                        val names = index.listNames()
                        t = write(t.copy(phase = Phase.IMAGES, committed = index.resetExisting(names, restored), error = null))
                    } else {
                        val names = index.listNames()
                        index.resetExisting(names, restored)
                    }
                }
                Phase.IMAGES -> {
                    if (restored.size != t.committed.size) {
                        val names = index.listNames()
                        t = write(t.copy(committed = index.resetExisting(names, restored), error = null))
                    } else {
                        val names = index.listNames()
                        index.resetExisting(names, restored)
                    }
                }
                // After publication the manifest is the cleanup record, not a demand to redownload sources.
                // A RELEASING row with a still-recorded pending link must be reconciled before cleanup.
                Phase.RELEASING -> {
                    val persisted = reload()
                    t = persisted
                    if (persisted.phase == Phase.IMAGES) {
                        val names = index.listNames()
                        t = write(persisted.copy(committed = index.resetExisting(names, restored), error = null))
                    } else index.reset(persisted.committed)
                }
                Phase.COMPLETE -> index.reset(t.committed)
                Phase.META -> Unit
            }
            when (t.phase) {
                Phase.META -> error("Metadata stage did not finish")
                Phase.IMAGES -> {
                    var errors: Map<Int, Throwable> = emptyMap()
                    for (attempt in 0 until 3) {
                        // A scheduled batch is not a completed page set. Hash the eligible candidates to
                        // select the exact missing ordinals before breaking on an already complete index.
                        val outstanding = (0 until t.pages).filter { page -> index.locate(page)?.let { !index.verify(page) } ?: true }
                        if (outstanding.isEmpty()) break
                        val batch = coroutineScope {
                            val permits = Semaphore(Settings.multiThreadDownload.value.coerceAtLeast(1))
                            val pageErrors = ConcurrentHashMap<Int, Throwable>()
                            for (page in outstanding) {
                                launch {
                                    permits.withPermit {
                                        try {
                                            // Earlier permits may already have recovered this page by reload.
                                            if (index.locate(page) == null || !index.verify(page)) downloadPage(page)
                                            else emitProgress(page)
                                        } catch (e: CancellationException) { throw e } catch (e: FatalException) { throw e } catch (e: QuotaExceededException) { throw e } catch (e: Throwable) {
                                            pageErrors[page] = e
                                            logcat(TAG, e)
                                        }
                                    }
                                }
                            }
                            pageErrors
                        }
                        errors = batch
                        t = reload()
                        if (index.snapshot().size != t.pages) {
                            val missing = (0 until t.pages).any { index.locate(it) == null || !index.verify(it) }
                            if (missing) {
                                if (attempt == 2) error(errors.values.firstOrNull()?.displayString() ?: "Some pages were not committed")
                                continue
                            }
                        }
                        if (errors.isNotEmpty()) {
                            if (attempt == 2 && index.snapshot().size != t.pages) error(errors.values.first().displayString())
                        }
                        requireMetadataAndInputs(t)
                        break
                    }
                    requireMetadataAndInputs(t)
                    t = reload()
                    if (t.phase == Phase.IMAGES) {
                        if (index.snapshot().size != t.pages) error("Some pages are still missing; remaining sources kept")
                        // Another attempt may already have advanced the task. Only the current persisted
                        // IMAGES task may acquire the archive stage; never regress a published task.
                        t = manifestLock.withLock {
                            val persisted = reloadUnlocked()
                            if (persisted.phase == Phase.IMAGES) {
                                writeUnlocked(persisted.copy(phase = TaskStorage.phaseAfterPages(persisted), error = null))
                            } else persisted
                        }
                    }
                    onFinished(finish(t))
                    return
                }
                Phase.PACKING, Phase.RELEASING, Phase.COMPLETE -> {
                    onFinished(finish(t))
                    return
                }
            }
        } catch (e: CancellationException) {
            // A stop racing with archive publication must preserve the harvested result. Only
            // reconcile that exact persisted state here; no new download/image request is started.
            val snapshot = latestSnapshot()
            val published = snapshot.archivePublished && snapshot.ownArchive && snapshot.archiveRequested && snapshot.committed.size == snapshot.pages
            if (!published) throw e
            withContext(NonCancellable) {
                val outcome: Throwable? = try {
                    val persisted = reload()
                    if (!TaskStorage.archivePublishedByTask(directory, persisted)) error("Published archive could not be confirmed")
                    finish(persisted)
                } catch (error: Throwable) {
                    logcat(TAG, error)
                    error
                }
                onFinished(outcome)
            }
            return
        } catch (e: Throwable) {
            failure = e
            val cur = runCatching { reload() }.getOrElse { synchronized(stateLock) { task } }
            when (cur.phase) {
                // Never turn an already-published archive into a failed download. Validation errors after publication
                // stay in RELEASING so a retry rechecks ownership and completes only the remaining cleanup.
                Phase.META, Phase.IMAGES, Phase.PACKING -> manifestLock.withLock {
                    // Another operation or a committed phase may have changed disk since the error snapshot.
                    // A failed reload is not permission to replace a possibly advanced manifest with this
                    // executor's stale in-memory copy. Preserve the failure for the user and next recovery.
                    val persisted = runCatching { reloadUnlocked() }.getOrNull()
                    if (persisted != null && (persisted.phase == Phase.META || persisted.phase == Phase.IMAGES || persisted.phase == Phase.PACKING)) {
                        runCatching { writeUnlocked(persisted.copy(error = e.displayString())) }.onFailure { logcat(TAG, it) }
                    }
                    synchronized(stateLock) { task = persisted ?: cur }
                }
                Phase.RELEASING, Phase.COMPLETE -> Unit
            }
            if (cur.phase == Phase.IMAGES) listener?.onNewTaskPageFailed(info, -1, e.displayString(), cur.committed.size, cur.pages)
            logcat(TAG, e)
        }
        // The manager records archive publication independently. An exception after an actually
        // verified publication must not undo that successful download; a mere stale manifest flag or
        // final filename cannot prove it. Optional cleanup errors are already handled inside finish.
        withContext(NonCancellable) {
            val finalTask = runCatching { reload() }.getOrElse { synchronized(stateLock) { task } }
            val published = runCatching { TaskStorage.archivePublishedByTask(directory, finalTask) }.getOrDefault(false)
            // A confirmed archive gets the same verified release path as normal completion. Its
            // pending cleanup errors remain retryable on the next click; unconfirmed ownership must
            // never be converted into success and must retain every source file.
            val outcome: Throwable? = if (published) {
                try { finish(finalTask) } catch (error: Throwable) { logcat(TAG, error); error }
            } else failure
            onFinished(outcome)
        }
    }

    // Returns the failure to report; the caller sends exactly one completion notification after settling.
    private suspend fun finish(t: NewDownloadTask): Throwable? {
        if (t.phase == Phase.RELEASING || (t.phase == Phase.COMPLETE && t.archivePublished)) {
            // Once this task's archive was verified and published, pause must not interrupt the
            // bounded release and own-bookkeeping commit mid-way. Keep this ordered with retries
            // by acquiring manifestLock inside the non-cancellable region, never around it.
            return withContext(NonCancellable) {
                manifestLock.withLock { finishPublishedArchiveUnlocked(t) }
            }
        }
        return manifestLock.withLock { finishUnlocked(t) }
    }

    private suspend fun finishUnlocked(t: NewDownloadTask): Throwable? {
        // Published archive failures are release/cleanup pending records, never DOWNLOAD failures or retries
        // of the builder. Release success is reported independently from any nonessential housekeeping errors.
        if (t.phase == Phase.RELEASING || (t.phase == Phase.COMPLETE && t.archivePublished)) {
            return finishPublishedArchiveUnlocked(t)
        }
        if (t.phase == Phase.COMPLETE) {
            require(t.archivePublished == t.ownArchive) { "Inconsistent release state" }
            completeIfNeeded(t)
            return null
        }
        if (t.phase == Phase.META) error("Metadata stage did not finish")
        requireMetadataAndInputs(t)
        if (!t.archiveRequested) {
            val done = t.copy(phase = Phase.COMPLETE, error = null)
            writeUnlocked(done)
            completeIfNeeded(done)
            return null
        }
        require(task.phase == Phase.IMAGES || task.phase == Phase.PACKING) { "Another archive attempt already started" }
        val preparing = if (t.phase == Phase.IMAGES) writeUnlocked(t.copy(phase = Phase.PACKING, error = null)) else t
        val published = try {
            NewCbzBuilder(directory, preparing).buildAndPublish()
        } catch (e: Throwable) {
            if (e is CancellationException) throw e
            // Do not write an in-memory fallback over a manifest that could not be re-read: it may be
            // older than the durable pending intent. The final reload in run() decides success.
            val persisted = runCatching { reloadUnlocked() }.getOrNull()
            if (persisted != null) {
                // A link confirmed by the final target and durable intent must never be reported as a
                // failed build. finishPublishedArchiveUnlocked rechecks actual ownership before cleanup.
                val confirmed = runCatching { TaskStorage.archivePublishedByTask(directory, persisted) }.getOrDefault(false)
                if (confirmed) {
                    logcat(TAG, e)
                    synchronized(stateLock) { task = persisted }
                    return finishPublishedArchiveUnlocked(persisted)
                }
                if (persisted.phase == Phase.IMAGES || persisted.phase == Phase.PACKING) {
                    runCatching { writeUnlocked(persisted.copy(error = e.displayString())) }.onFailure { logcat(TAG, it) }
                }
            }
            logcat(TAG, e)
            return e
        }
        val releasing = writeUnlocked(published.copy(phase = Phase.RELEASING, ownArchive = true, archivePublished = true, error = null))
        return finishPublishedArchiveUnlocked(releasing)
    }

    private suspend fun finishPublishedArchiveUnlocked(t: NewDownloadTask): Throwable? {
        val actual = runCatching { reloadUnlocked() }.getOrNull()
        if (actual == null || !TaskStorage.archivePublishedByTask(directory, actual)) {
            // Never assume the final archive is ours from its name. A changed/missing archive or unreadable
            // manifest leaves all sources untouched; report pending release without rerunning the builder.
            val error = "The published archive or its manifest could not be confirmed; source files were retained. Retry cleanup later."
            if (actual != null && actual.archivePublished && actual.ownArchive) {
                runCatching { writeUnlocked(actual.copy(error = error)) }.onFailure { logcat(TAG, it) }
            }
            synchronized(stateLock) { task = actual ?: task }
            if (actual != null) completeIfNeeded(actual)
            return IllegalStateException(error)
        }
        val cleanup = runCatching {
            if (actual.phase == Phase.RELEASING) releaseSourceFilesUnlocked(actual)
            else {
                check(TaskStorage.archiveReleaseCompleted(directory, actual)) { "Completed archive householding was already confirmed" }
                actual
            }
        }
        if (cleanup.isFailure) {
            val why = cleanup.exceptionOrNull() ?: error("Source release failed")
            if (why is CancellationException) throw why
            logcat(TAG, why)
            val persisted = runCatching { reloadUnlocked() }.getOrElse { actual }
            if (persisted.archivePublished && persisted.ownArchive) {
                runCatching { writeUnlocked(persisted.copy(error = why.displayString())) }.onFailure { logcat(TAG, it) }
                // Reload is suspending and belongs outside the in-memory monitor. Publish the freshly
                // observed record without changing the already-confirmed archive success or its sources.
                val recorded = runCatching { reloadUnlocked() }.getOrDefault(persisted)
                synchronized(stateLock) { task = recorded }
            }
            completeIfNeeded(persisted)
            return null
        }
        val released = cleanup.getOrThrow()
        // A verified published archive remains a completed download even if optional deletion of our own
        // hidden bookkeeping fails. The manifest error records that residual cleanup; the user can click
        // the download row again to repeat only this idempotent cleanup. Never roll back the archive.
        val notes = runCatching { withIOContext { TaskStorage.removeOwnTaskBookkeeping(directory, released) } }
        if (notes.isFailure) {
            val why = notes.exceptionOrNull() ?: error("Task bookkeeping cleanup failed")
            if (why is CancellationException) throw why
            logcat(TAG, why)
            val persisted = runCatching { reloadUnlocked() }.getOrDefault(released)
            // Keep the successful archive recorded with the residual cleanup error when the manifest
            // still exists. If bookkeeping already removed it, there is nothing left to persist.
            val recorded = runCatching {
                val current = reloadUnlocked()
                if (current.phase == Phase.COMPLETE && current.archivePublished && current.ownArchive) {
                    writeUnlocked(current.copy(error = why.displayString()))
                } else current
            }.getOrElse { persisted }
            synchronized(stateLock) { task = recorded }
            completeIfNeeded(recorded)
            return null
        }
        synchronized(stateLock) { task = released }
        completeIfNeeded(released)
        return null
    }
    private suspend fun releaseSourceFilesUnlocked(t: NewDownloadTask): NewDownloadTask {
        require(t.archiveRequested && t.committed.size == t.pages) { "Task has no complete committed source set" }
        require(t.phase == Phase.RELEASING && !t.pending?.isArchive.let { it == true }) { "Archive publication has not been reconciled yet" }
        require(TaskStorage.ownsPublished(directory, t)) { "Archive was not verified and published by this task" }
        val carried = t
        for ((_, page) in carried.committed.toSortedMap()) {
            // Pages already removed by an interrupted earlier release are complete work. Only existing
            // leaves are verified and deleted; a changed one stops release without touching the rest.
            if (!(directory / page.name).exists()) continue
            withIOContext { TaskStorage.removeVerifiedSourceFile(directory, carried.gid, page.name, page.size, page.sha1) }
            check(!(directory / page.name).exists()) { "Source page could not be removed: ${page.name}" }
        }
        val xml = directory / COMIC_INFO_FILE
        val expectedXml = carried.comicInfoSha1 ?: error("Missing metadata identity")
        if (xml.exists()) {
            withIOContext { TaskStorage.removeVerifiedSourceFile(directory, carried.gid, COMIC_INFO_FILE, null, expectedXml) }
        }
        if (xml.exists()) error("External XML could not be removed")
        return writeUnlocked(carried.copy(phase = Phase.COMPLETE, error = null, pending = null))
    }


    /** Completion notification is sent once by DownloadManager after run() settles, never by this low-level stage. */
    private fun completeIfNeeded(t: NewDownloadTask) {
        synchronized(stateLock) {
            if (t.pages > 0) info.pages = t.pages
            info.total = t.pages
            info.finished = t.committed.size
            info.downloaded = t.committed.size
        }
    }

    private suspend fun downloadPage(page: Int) {
        var last: Throwable? = null
        for (attempt in 0 until 3) {
            try {
                val t = reload()
                check(t.phase == Phase.IMAGES) { "Task phase does not allow page transfers" }
                check(TaskStorage.comicInfoOk(directory, t)) { "Metadata is not ready; no image requests allowed" }
                val pToken = getPToken(page)
                val imageUrl = EhUrl.getPageUrl(gid, page, pToken)
                val resolved = resolveImageUrl(page, imageUrl, pToken, pTokens[page - 1])
                var staged: StagedPage? = null
                try {
                    staged = NewDownloadWriter.stage(directory, page, resolved.url, resolved.referer, { total, done, bytes ->
                        listener?.onNewTaskPageProgress(info, page, total, done, bytes)
                    })
                    commitPage(page, staged)
                    return
                } finally {
                    // Stage success transfers exclusive ownership to this commit attempt. After link,
                    // pending intent already protects a committed target. Before staging returns, the
                    // writer handles its own exclusive temp, so this path only handles a failed commit.
                    val cleanup = staged
                    if (cleanup != null) {
                        withContext(NonCancellable) {
                            val safeToDiscard = manifestLock.withLock {
                                val onDisk = runCatching { reloadUnlocked() }.getOrNull()
                                // Never delete a temp if persistence cannot prove whether another recovery owns it.
                                val intended = onDisk?.pending?.takeIf { !it.isArchive }?.temporaryName == cleanup.pending.temporaryName
                                onDisk != null && !intended
                            }
                            // IO and stat calls stay outside manifestLock; inode checks protect a newly
                            // committed target or a later same-named staging attempt from this alias cleanup.
                            if (safeToDiscard) withIOContext { TaskStorage.discardOwnStagingAlias(directory, cleanup.pending) }
                        }
                    }
                }
            } catch (e: FatalException) { throw e } catch (e: QuotaExceededException) { throw e } catch (e: CancellationException) { throw e } catch (e: Throwable) {
                last = e
                if (attempt < 2) delay((attempt + 1) * 1000L)
            }
        }
        throw last ?: IllegalStateException("Image $page failed")
    }

    private suspend fun commitPage(page: Int, staged: StagedPage) {
        val temp = directory / staged.pending.temporaryName
        var committed = false
        var transferredToPending = false
        try {
            manifestLock.withLock {
                val before = reloadUnlocked()
                check(before.phase == Phase.IMAGES && TaskStorage.comicInfoOk(directory, before)) { "Task no longer accepts committed pages" }
                // A prior publication is never rewritten, even if this attempt has different random staging.
                if (before.committed[page] != null || before.pending?.isArchive == false && before.pending?.targetName == staged.pending.targetName) return@withLock
                writeUnlocked(before.copy(pending = staged.pending, error = null))
                // Once published, this intent owns the exclusive alias even if cancellation interrupts
                // the upcoming link. Only recovery may remove it after that transfer.
                transferredToPending = true
                val target = directory / staged.pending.targetName
                withIOContext {
                    require(staged.page.name == TaskStorage.pageName(page, staged.page.extension) && staged.pending.targetName == staged.page.name) { "Unexpected page output" }
                    require(staged.page.extension.equals(staged.page.name.substringAfterLast('.'), ignoreCase = true)) { "Unexpected page extension" }
                    check(!target.exists()) { "A page already occupies the commit destination: ${staged.page.name}" }
                    // Pending intent precedes the hard link. If unlinking our alias fails after the link
                    // committed, the page target is still real and the pending intent remains recoverable.
                    TaskStorage.linkLocalExclusive(temp, target)
                    TaskStorage.unlinkStagingAlias(temp)
                }
                val recovered = reloadUnlocked()
                check(recovered.committed[page] == staged.page && recovered.pending == null) { "Page publication did not commit with matching content" }
                // Never count a source which was replaced after its link. Verify the actual target now.
                val committedFile = directory / staged.page.name
                check(withIOContext { committedFile.metadataOrNull()?.isRegularFile == true && committedFile.metadataOrNull()?.size == staged.page.size && runCatching { committedFile.sha1() }.getOrNull() == staged.page.sha1 }) {
                    "Committed page changed after link; keep the file and retry recovery"
                }
                committed = true
            }
        } finally {
            // The rollback below is separate from the one-time commit notification. On link failure the
            // target is not counted; a successfully linked page remains recoverable even if cancellation
            // prevented recording the commit. The pending page target itself is never removed here.
            if (!committed && !transferredToPending) withContext(NonCancellable) {
                val safeToDiscard = manifestLock.withLock {
                    val onDisk = runCatching { reloadUnlocked() }.getOrNull()
                    val intended = onDisk?.pending?.takeIf { !it.isArchive }?.temporaryName == staged.pending.temporaryName
                    onDisk != null && !intended
                }
                // Check ownership without holding manifestLock across IO. Identity checks preserve a target
                // or a later alias that just reused the same name. Never unlink the destination page.
                if (safeToDiscard) withIOContext { TaskStorage.discardOwnStagingAlias(directory, staged.pending) }
            }
        }
        // A confirmed commit reports only this task's newly recorded page, never a cancelled attempt.
        if (committed) emitProgress(page)
    }

    private suspend fun getPToken(page: Int): String = pTokenLock.withLock {
        pTokens[page]?.let { return it }
        val previews = runCatching { EhEngine.getPageTokens(gid, token, page) }.onFailure { logcat(TAG, it) }.getOrDefault(emptyMap())
        pTokens = pTokens + previews
        pTokens[page]?.let { return it }
        if (EhUtils.isMpvAvailable) {
            val fromMpv = runCatching { EhEngine.getPageTokensFromMpv(gid, token) }.onFailure { logcat(TAG, it) }.getOrDefault(emptyMap())
            pTokens = pTokens + fromMpv
        }
        pTokens[page] ?: error("Image $page has no page token")
    }
    private data class ResolvedImage(val url: String, val referer: String?)

    private suspend fun resolveImageUrl(page: Int, pageUrl: String, pToken: String, previousPToken: String?): ResolvedImage {
        var target: String? = null
        var localShowKey: String?
        showKeyLock.withLock {
            localShowKey = showKey
            if (localShowKey == null) {
                val html = EhEngine.getGalleryPage(pageUrl, gid, token)
                checkNotQuota(html.imageUrl)
                target = html.imageUrl
                showKey = html.showKey
            }
        }
        if (target == null) {
            val page = try {
                EhEngine.getGalleryPageApi(gid, page, pToken, localShowKey, previousPToken)
            } catch (e: FatalException) { throw e } catch (e: QuotaExceededException) { throw e } catch (e: CancellationException) { throw e } catch (e: Exception) {
                val html = EhEngine.getGalleryPage(pageUrl, gid, token)
                checkNotQuota(html.imageUrl)
                showKey = html.showKey
                return ResolvedImage(html.imageUrl, EhUrl.referer)
            }
            checkNotQuota(page.imageUrl)
            target = page.imageUrl
            return ResolvedImage(page.imageUrl, EhUrl.referer)
        }
        return ResolvedImage(target!!, EhUrl.referer)
    }

    private fun checkNotQuota(url: String) {
        if (Regex("https://(?:ehgt\\.org/|exhentai\\.org/im)g/509s?\\.gif").matches(url)) throw QuotaExceededException()
    }

    companion object {
        private const val TAG = "NewDownloadExecutor"
    }
}