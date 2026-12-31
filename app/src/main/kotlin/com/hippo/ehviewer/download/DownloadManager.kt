/*
 * Copyright 2016 Hippo Seven
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.hippo.ehviewer.download

import android.net.Uri
import android.util.SparseLongArray
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisallowComposableCalls
import androidx.compose.runtime.Stable
import androidx.compose.runtime.State
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateListOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.core.util.size
import arrow.fx.coroutines.parMapNotNull
import com.ehviewer.core.data.model.asEntity
import com.ehviewer.core.database.model.DownloadArtist
import com.ehviewer.core.database.model.DownloadInfo
import com.ehviewer.core.database.model.DownloadLabel
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.find
import com.ehviewer.core.files.toOkioPath
import com.ehviewer.core.files.toUri
import com.ehviewer.core.model.BaseGalleryInfo
import com.ehviewer.core.model.GalleryInfo
import com.ehviewer.core.preferences.edit
import com.ehviewer.core.util.logcat
import com.ehviewer.core.util.mapNotNull
import com.hippo.ehviewer.EhDB
import com.hippo.ehviewer.Settings
import com.hippo.ehviewer.client.exception.FatalException
import com.hippo.ehviewer.spider.COMIC_INFO_FILE
import com.hippo.ehviewer.spider.NewDownloadExecutor
import com.hippo.ehviewer.spider.TaskStorage
import com.hippo.ehviewer.util.displayString
import kotlinx.coroutines.CancellationException
import com.hippo.ehviewer.spider.SpeedTracker
import com.hippo.ehviewer.spider.SpiderQueen
import com.hippo.ehviewer.spider.SpiderQueen.Companion.SPIDER_INFO_FILENAME
import com.hippo.ehviewer.spider.SpiderQueen.OnSpiderListener
import com.hippo.ehviewer.spider.downloadDirname
import com.hippo.ehviewer.spider.readComicInfo
import com.hippo.ehviewer.spider.readCompatFromPath
import com.hippo.ehviewer.spider.toSimpleTags
import com.hippo.ehviewer.util.AppConfig
import com.hippo.ehviewer.util.insertWith
import com.hippo.ehviewer.util.runAssertingNotMainThread
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.flow.transform
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import logcat.LogPriority
import okio.Path
import okio.Path.Companion.toOkioPath
import okio.Path.Companion.toPath

object DownloadManager : OnSpiderListener, CoroutineScope {
    override val coroutineContext = Dispatchers.IO + Job()

    /**
     * One-shot requests to scroll the downloads list to a gallery. A bounded channel is the right
     * primitive here: the event must survive the gap until the screen starts collecting, and only
     * one consumer handles it. It is deliberately not navigation state, so it never enters the
     * back stack and never replays after process death.
     */
    private val scrollRequestChannel = Channel<Long>(Channel.BUFFERED)
    val scrollRequests: Flow<Long> = scrollRequestChannel.receiveAsFlow()

    fun requestScrollTo(gid: Long) {
        scrollRequestChannel.trySend(gid)
    }

    // All download info list
    private val allInfoList = runAssertingNotMainThread { EhDB.getAllDownloadInfo() as MutableList }

    val downloadInfoList: List<DownloadInfo>
        get() = allInfoList

    // All download info map
    private val mAllInfoMap = allInfoList.associateBy { it.gid } as MutableMap<Long, DownloadInfo>

    // All labels without default label
    // Create the SnapshotStateList first in case the database query is time-consuming
    val labelList = mutableStateListOf<DownloadLabel>().apply {
        addAll(runAssertingNotMainThread { EhDB.getAllDownloadLabelList() })
    }

    // Store download info wait to start
    private val mWaitList = ArrayDeque<DownloadInfo>()
    private var mDownloadListener: DownloadListener? = null
    @Volatile
    private var mCurrentTask: DownloadInfo? = null
    @Volatile
    private var mCurrentSpider: SpiderQueen? = null
    @Volatile
    private var mCurrentNewJob: Job? = null
    @Volatile
    private var mCurrentNewExecutor: NewDownloadExecutor? = null

    @Volatile
    private var mCurrentArchivePublished = false

    // A cancelled new-task job may still be finishing non-cancellable cleanup of its own private
    // staging files. Keep it here until a later dispatch of that gid has joined it, so a quick
    // retry never runs a second executor against the same manifest and source files concurrently.
    // A single gid may have multiple cancelled jobs awaiting their finalizers. Key by unique id.
    private var nextRetiringId = 0L
    private val mRetiringNewJobs = mutableMapOf<Long, Job>()
    // Guarded by mutex: no second dequeue bypasses an in-flight unlocked join.
    private var mRetireWaiterActive = false

    fun isActiveLegacyTask(): Boolean = mCurrentTask != null && mCurrentNewJob == null && mCurrentNewExecutor == null && mCurrentSpider != null

    /** Snapshot for UI/error routing, not a persistence mechanism. */
    fun isOwnedByNewTask(gid: Long): Boolean {
        val current = mCurrentTask ?: return false
        if (current.gid != gid) return false
        mCurrentNewJob?.let { return true }
        val dir = current.dirname ?: return false
        return runCatching { TaskStorage.hasNewTaskClaim(TaskStorage.dirOf(current, dir)) }.getOrDefault(false)
    }

    /** The download currently being written, if any. Used to resolve what a notification tap refers to. */
    val currentTask: DownloadInfo?
        get() = mCurrentTask

    private val mutableNotifyFlow = MutableSharedFlow<DownloadInfo>(extraBufferCapacity = 1)
    val notifyFlow = mutableNotifyFlow.asSharedFlow()

    private val mutex = Mutex()
    private val sortMutex = Mutex()
    private val sortMode
        get() = SortMode.from(Settings.downloadSortMode.value)

    var isInitialized by mutableStateOf(false)
        private set

    init {
        launch {
            val mode = sortMode
            if (mode != SortMode.Default) sortDownloads(mode)
            isInitialized = true
        }
    }

    fun containLabel(label: String?): Boolean {
        if (label == null) {
            return false
        }
        return labelList.any { it.label == label }
    }

    fun containDownloadInfo(gid: Long) = mAllInfoMap.containsKey(gid)

    fun getDownloadInfo(gid: Long) = mAllInfoMap[gid]

    fun getDownloadState(gid: Long): Int {
        val info = mAllInfoMap[gid]
        return info?.state ?: DownloadInfo.STATE_INVALID
    }

    fun setDownloadListener(listener: DownloadListener?) {
        mDownloadListener = listener
    }

    private suspend fun ensureDownload() {
        // Starting a lazy job is done only after releasing the mutex. The new task body acquires the
        // same mutex itself, so starting it inline here would deadlock a non-reentrant coroutine Mutex.
        val queued = mutex.withLock { ensureDownloadLocked() }
        queued?.start()
    }

    // Caller holds mutex for this dequeue/dispatch/handoff transaction. Returns a LAZY job to start
    // after unlocking; all other paths return null.
    private suspend fun ensureDownloadLocked(): Job? {
        if (mCurrentTask != null) return null
        // Retiring executors are joined ONLY outside manager.mutex. An old callback may need that
        // mutex before its job can settle, so waiting here under the lock could deadlock the queue.
        // Keep the retired handles and a single waiter gate until the join has actually finished,
        // otherwise a second dequeue could race past the not-yet-started waiter and overlap cleanup.
        if (mWaitList.isNotEmpty() && mRetiringNewJobs.isNotEmpty()) {
            if (mRetireWaiterActive) return null
            val retiring = mRetiringNewJobs.values.toList()
            mRetireWaiterActive = true
            return launch(start = CoroutineStart.LAZY) {
                try {
                    for (job in retiring) job.join()
                } finally {
                    withContext(NonCancellable) {
                        mutex.withLock {
                            mRetiringNewJobs.entries.removeAll { (_, value) -> value in retiring }
                            mRetireWaiterActive = false
                        }
                    }
                }
                ensureDownload()
            }
        }
        run {
            if (mWaitList.isEmpty()) return null
            val info = mWaitList.removeFirst()
            mCurrentTask = info
            mCurrentNewJob = null
            mCurrentNewExecutor = null
            mCurrentSpider = null
            mCurrentArchivePublished = false
            // Imported/restored legacy rows may carry an unsafe directory component. They must
            // never escape the selected download root or enter a destructive new-task helper.
            val validName = TaskStorage.isSafeDirname(info.dirname)
            val taskDir = if (validName) info.dirname?.let { TaskStorage.dirOf(info, it) } else null
            val localDirectory = taskDir != null && taskDir.toString().startsWith('/')
            // A row created by this start flow already owns its durable new-task manifest. Rows
            // restored/imported without such a manifest stay on their legacy path; a damaged claim
            // is surfaced as a failure and never silently converted to a new or legacy task.
            val hasClaim = localDirectory && withContext(Dispatchers.IO) { TaskStorage.hasNewTaskClaim(taskDir!!) }
            val newTask = localDirectory && withContext(Dispatchers.IO) { TaskStorage.ownsNewTask(taskDir!!, info.gid) }
            val damagedNewTask = hasClaim && !newTask
            with(info) {
                if (!newTask) {
                    // Legacy invalid directory names keep their original reader/extraction behavior,
                    // but are never fed an unsafe filename to a filesystem delete operation.
                    val archive = if (localDirectory) archiveFile else null
                    if (archive != null) {
                        info.total = info.pages
                        info.finished = info.pages
                        info.downloaded = info.pages
                        info.legacy = 0
                        info.state = DownloadInfo.STATE_FINISH
                        EhDB.putDownloadInfo(info)
                        mDownloadListener?.onFinish(info)
                        mutableNotifyFlow.emit(info)
                        // Classic archives keep their legacy shortcut; only genuine new tasks or
                        // damaged new-task manifests enter the new executor.
                        mCurrentTask = null
                        return if (!mWaitList.isEmpty()) {
                            // This classic archive shortcut remains legacy-only.
                            ensureDownloadLocked()
                        } else null
                    }
                }
                state = DownloadInfo.STATE_DOWNLOAD
                speed = -1
                remaining = -1
                total = -1
                finished = 0
                downloaded = 0
                legacy = -1
            }
            if (newTask || damagedNewTask) {
                // New tasks always use the new executor. A damaged new manifest never falls back to legacy archive shortcuts.
                if (newTask) info.legacy = 0
                EhDB.putDownloadInfo(info)
                mSpeedReminder.start()
                mDownloadListener?.onStart(info)
                mutableNotifyFlow.emit(info)
                // The job must not start before its handle is published to the queue state.
                val job = launch(start = CoroutineStart.LAZY) { launchNewTask(info, newTask) }
                mCurrentNewJob = job
                return job
            }
            val spider = SpiderQueen.obtainSpiderQueen(info, SpiderQueen.MODE_DOWNLOAD)
            mCurrentSpider = spider
            spider.addOnSpiderListener(this)
            EhDB.putDownloadInfo(info)
            mSpeedReminder.start()
            mDownloadListener?.onStart(info)
            mutableNotifyFlow.emit(info)
        }
        return null
    }
    private suspend fun launchNewTask(info: DownloadInfo, valid: Boolean) {
        // DownloadManager is itself a CoroutineScope: unqualified coroutineContext resolves to its
        // root member Job, not this launched child. Use the actual coroutine context or ownership
        // comparisons against mCurrentNewJob will always fail and no new task can execute or finish.
        val ownJob = currentCoroutineContext()[Job] ?: error("New download job has no Job context")
        // Retained outside the branch so the outer catch can read the executor's final durable
        // snapshot; a local declared inside `if (launchExecutor)` is out of scope in that handler.
        var executor: NewDownloadExecutor? = null
        try {
            var accepted = false
            val launchExecutor = mutex.withLock {
                if (mCurrentTask === info && mCurrentNewJob === ownJob) {
                    if (!valid) {
                        info.state = DownloadInfo.STATE_FAILED
                        info.error = "New task manifest is missing or damaged; existing files were kept"
                        EhDB.putDownloadInfo(info)
                        mutableNotifyFlow.tryEmit(info)
                        mDownloadListener?.onFinish(info)
                    } else accepted = true
                }
                accepted && isActive && !ownJob.isCancelled
            }
            if (launchExecutor) {
                // Both a validated new-task manifest and a fresh task directory enter the executor.
                // awaitReady creates the one-time manifest/marker for a fresh local directory.
                val created = NewDownloadExecutor(info, this@DownloadManager)
                executor = created
                val published = mutex.withLock {
                    if (mCurrentTask === info && mCurrentNewJob === ownJob && isActive && !ownJob.isCancelled) {
                        mCurrentNewExecutor = executor
                        true
                    } else false
                }
                if (published) created.run { e ->
                    // The executor sets these flags only after its staged archive is verified and
                    // reconciled as ours. Passing that proof separately lets a post-publication
                    // cleanup/bookkeeping problem remain a successful download, while a builder
                    // failure (whose flags stay false) is reported as failed.
                    val snapshot = created.latestSnapshot()
                    val archivePublished = snapshot.archivePublished && snapshot.ownArchive && snapshot.archiveRequested && snapshot.committed.size == snapshot.pages
                    // A manifest publication flag with a failure can mean final archive identity
                    // was not confirmed. Only an already verified archive reported without failure is
                    // permitted to keep this row successful.
                    if (archivePublished && e == null) {
                        withContext(NonCancellable) {
                            mutex.withLock {
                                if (mCurrentTask === info && mCurrentNewJob === ownJob) mCurrentArchivePublished = true
                            }
                        }
                    }
                    onNewTaskFinished(info, ownJob, e)
                }
            }
        } catch (e: CancellationException) {
            // Pause already reported the state; finally only releases this job if it still owns the queue.
        } catch (e: Throwable) {
            // A normal idle/cancelled owner is excluded; for an owned wrapper failure hold the returned
            // lazy job until the manager lock is released, exactly as in onNewTaskFinished.
            var nextAfterFailure: Job? = null
            withContext(NonCancellable) {
                mutex.withLock {
                    if (mCurrentTask === info && mCurrentNewJob === ownJob) {
                        logcat(TAG, e)
                        // An exception after confirmed publication cannot undo that successful download.
                        // A boolean snapshot or an earlier memo alone does not prove the final
                        // file is still present and intact. Confirm it using the same actual size/SHA
                        // and ownership proof as the executor before keeping this row successful.
                        val snapshot = executor?.latestSnapshot()
                        val candidate = mCurrentArchivePublished || snapshot?.let { s -> s.archivePublished && s.ownArchive && s.archiveRequested && s.committed.size == s.pages } == true
                        val archivePublished = candidate && snapshot != null && TaskStorage.isSafeDirname(info.dirname) && withContext(Dispatchers.IO) {
                            runCatching { TaskStorage.archivePublishedByTask(TaskStorage.dirOf(info, requireNotNull(info.dirname)), snapshot) }.getOrDefault(false)
                        }
                        info.error = if (archivePublished) null else e.displayString()
                        info.state = if (archivePublished) DownloadInfo.STATE_FINISH else DownloadInfo.STATE_FAILED
                        mCurrentArchivePublished = false
                        mCurrentTask = null
                        mCurrentNewJob = null
                        mCurrentNewExecutor = null
                        mSpeedReminder.stop()
                        EhDB.putDownloadInfo(info)
                        if (!archivePublished && e is FatalException) mDownloadListener?.onFatal(e)
                        mDownloadListener?.onFinish(info)
                        mutableNotifyFlow.tryEmit(info)
                        // Hand the queue to the next item even when the wrapper, rather than executor.run,
                        // consumed the exception. The finally sees no current owner and will not repeat this.
                        nextAfterFailure = ensureDownloadLocked()
                    }
                }
            }
            nextAfterFailure?.start()
        } finally {
            // If pause/stop already atomically cleared ownership, keep this tail lock-free: the
            // dispatcher may now be joining this retiring job while holding the manager mutex.
            val current = if (mCurrentTask !== info || mCurrentNewJob !== ownJob) false else mutex.withLock {
                if (mCurrentTask === info && mCurrentNewJob === ownJob) {
                    mCurrentTask = null
                    mCurrentNewJob = null
                    mCurrentNewExecutor = null
                    mCurrentArchivePublished = false
                    mSpeedReminder.stop()
                    // Normally onNewTaskFinished already sent the one completion notification; a
                    // cancellation that slipped past executor completion still needs a final state.
                    if (info.state == DownloadInfo.STATE_DOWNLOAD) {
                        info.state = DownloadInfo.STATE_NONE
                        EhDB.putDownloadInfo(info)
                        mDownloadListener?.onCancel(info)
                        mutableNotifyFlow.tryEmit(info)
                    }
                    true
                } else false
            }
            if (current) {
                withContext(NonCancellable) { ensureDownload() }
            }
        }
    }

    // Direct progress sinks for the new executor. Call them only under the manager coroutine mutex or
    // from the executor coroutine; never mix JVM synchronized(mutex) with coroutine mutex.withLock.
    suspend fun onNewTaskPages(info: DownloadInfo, pages: Int) {
        withContext(NonCancellable) {
            mutex.withLock {
                if (mCurrentTask !== info || mCurrentNewJob == null) return@withLock
                info.total = pages
                mutableNotifyFlow.tryEmit(info)
            }
        }
    }

    suspend fun onNewTaskPageProgress(info: DownloadInfo, index: Int, contentLength: Long, received: Long, bytes: Int) {
        mutex.withLock {
            if (mCurrentTask !== info || mCurrentNewJob == null) return@withLock
            val token = mSpeedReminder.activeToken() ?: return@withLock
            // Keep recording in the manager transaction. stop() clears the generation under the same
            // lock, so a late callback cannot update the successor's samples or speed tracker.
            mSpeedReminder.record(token, index, contentLength, received, bytes)
        }
    }

    // Must be called without holding mutex/stateLock. A pause or finish may remove ownership while an older
    // page was finalising; a non-owner must not update the next task's progress or metrics.
    private suspend fun sendNewTaskPageProgress(info: DownloadInfo, index: Int, finished: Int, total: Int, failed: Boolean) {
        var owned = false
        mutex.withLock {
            owned = mCurrentTask === info && mCurrentNewJob != null
            if (owned) {
                // A newer successful page can emit before this older callback arrives. Committed progress
                // is monotonic for the same attempt; don't visually roll it back while metadata is total.
                info.finished = maxOf(info.finished, finished)
                info.downloaded = maxOf(info.downloaded, finished)
                info.total = total
                mSpeedReminder.activeToken()?.let { token -> mSpeedReminder.done(token, index) }
            }
        }
        if (!owned) return
        if (!failed) mDownloadListener?.onDownload(info)
        mutableNotifyFlow.tryEmit(info)
    }

    suspend fun onNewTaskPageSucceeded(info: DownloadInfo, index: Int, finished: Int, total: Int) {
        sendNewTaskPageProgress(info, index, finished, total, failed = false)
    }

    suspend fun onNewTaskPageFailed(info: DownloadInfo, index: Int, error: String?, finished: Int, total: Int) {
        sendNewTaskPageProgress(info, index, finished, total, failed = true)
    }

    suspend fun onNewTaskFinished(info: DownloadInfo, ownJob: Job?, failure: Throwable?) {
        // ownJob was captured before any NonCancellable context. The Job in that inner context is the
        // NonCancellable singleton, not our launch handle, and cannot be compared with mCurrentNewJob.
        val finalized = withContext(NonCancellable) {
            mutex.withLock {
                if (mCurrentTask !== info || mCurrentNewJob !== ownJob) return@withLock false
                // Published archives remain a successful download even when release or bookkeeping is
                // waiting for an idempotent retry. The separate final state on success is not a rollback.
                val archivePublished = mCurrentArchivePublished
                mCurrentArchivePublished = false
                mCurrentTask = null
                mCurrentNewJob = null
                mCurrentNewExecutor = null
                mSpeedReminder.stop()
                val succeeded = failure == null || archivePublished
                info.state = if (succeeded) DownloadInfo.STATE_FINISH else DownloadInfo.STATE_FAILED
                info.error = if (succeeded) null else failure?.displayString()
                EhDB.putDownloadInfo(info)
                if (!succeeded && failure is FatalException) {
                    // Same local fatal notice, but never call the legacy global stop callback.
                    mDownloadListener?.onFatal(failure)
                }
                mDownloadListener?.onFinish(info)
                mutableNotifyFlow.tryEmit(info)
                true
            }
        }
        if (!finalized) return
        ensureDownload()
    }

    suspend fun startDownload(galleryInfo: BaseGalleryInfo, label: String?) {
        // Register a wait-list row under the same coroutine mutex used by all queue transitions.
        // A new LAZY job is started only after releasing the lock so the executor can acquire it.
        val queued = mutex.withLock { startDownloadLocked(galleryInfo, label) }
        queued?.start()
    }

    private suspend fun startDownloadLocked(galleryInfo: BaseGalleryInfo, label: String?): Job? {
        if (mCurrentTask?.gid == galleryInfo.gid) return null
        val existing = mAllInfoMap[galleryInfo.gid]
        if (existing != null) {
            if (existing.state == DownloadInfo.STATE_WAIT) return null
            existing.state = DownloadInfo.STATE_WAIT
            existing.error = null
            mWaitList.add(existing)
            EhDB.putDownloadInfo(existing)
            mutableNotifyFlow.emit(existing)
            return ensureDownloadLocked()
        }
        // Reserve the real folder name while all queue/row mutations are serialized.
        val dirname = galleryInfo.downloadDirname()
        val info = DownloadInfo(galleryInfo.asEntity(), dirname)
        info.label = label
        info.state = DownloadInfo.STATE_WAIT
        info.error = null
        // Reserve the durable META manifest now, while the row is being created and before it is
        // persisted or queued. The original CBZ choice is captured here even if dispatch is delayed
        // or the process stops before dequeue. Existing legacy files are never claimed.
        val taskDir = if (TaskStorage.isSafeDirname(dirname)) TaskStorage.dirOf(info, dirname) else null
        if (taskDir == null) {
            logcat(TAG, IllegalStateException("Invalid gallery directory name; nothing was queued or changed"))
            return null
        }
        if (taskDir.toString().startsWith('/')) {
            val admitted = withContext(Dispatchers.IO) {
                // A different task or pre-existing files at this directory cannot become a fresh new
                // task. Keep the row out of the queue; never hand those files to the legacy downloader.
                runCatching {
                    if (TaskStorage.freshCreationBlocked(taskDir, info.gid)) {
                        false
                    } else {
                        TaskStorage.initFresh(taskDir, info.gid, info.token, info.pages, Settings.saveAsCbz.value)
                    }
                }.getOrElse { e -> logcat(TAG, e); false }
            }
            if (!admitted) {
                // Discard only the filename this call may have assigned. Nothing was inserted, no
                // task manifest was created and the other task's directory/files were not changed.
                if (EhDB.getDownloadDirname(info.gid) == dirname) EhDB.removeDownloadDirname(info.gid)
                logcat(TAG, LogPriority.WARN) { "Download directory is owned by another task or contains existing files: $dirname (gid=${info.gid})" }
                return null
            }
        }
        sortMutex.withLock { allInfoList.insertWith(info, sortMode.comparator()) }
        mAllInfoMap[info.gid] = info
        mWaitList.add(info)
        EhDB.putDownloadInfo(info)
        mutableNotifyFlow.emit(info)
        val queued = ensureDownloadLocked()
        // Complete the legacy history record while the lock is held, before the new job is started.
        EhDB.putHistoryInfo(info)
        return queued
    }

    suspend fun startRangeDownload(gidList: LongArray) {
        val queued = mutex.withLock {
            val updateList = gidList.mapNotNull { mAllInfoMap[it] }.filter {
                it.state == DownloadInfo.STATE_NONE || it.state == DownloadInfo.STATE_FAILED || it.state == DownloadInfo.STATE_FINISH
            }
            if (updateList.isEmpty()) return@withLock null
            for (item in updateList) {
                item.state = DownloadInfo.STATE_WAIT
                item.error = null
                EhDB.putDownloadInfo(item)
                mutableNotifyFlow.emit(item)
            }
            mWaitList.addAll(updateList)
            ensureDownloadLocked()
        }
        queued?.start()
    }

    @Stable
    @Composable
    fun collectDownloadState(gid: Long): State<Int> = remember {
        notifyFlow.transform { if (it.gid == gid) emit(getDownloadState(gid)) }
    }.collectAsState(getDownloadState(gid))

    @Stable
    @Composable
    fun collectContainDownloadInfo(gid: Long): State<Boolean> = remember {
        notifyFlow.transform { if (it.gid == gid) emit(containDownloadInfo(gid)) }
    }.collectAsState(containDownloadInfo(gid))

    @Stable
    @Composable
    inline fun <T> updatedDownloadInfo(info: DownloadInfo, crossinline transform: @DisallowComposableCalls DownloadInfo.() -> T): T = remember {
        notifyFlow.transform { if (it.gid == info.gid) emit(transform(it)) }
    }.collectAsState(transform(info)).value

    suspend fun startAllDownload() {
        val queued = mutex.withLock {
            val updateList = sortMutex.withLock {
                allInfoList.filter { it.state == DownloadInfo.STATE_NONE || it.state == DownloadInfo.STATE_FAILED }
            }
            if (updateList.isEmpty()) return@withLock null
            for (item in updateList) {
                item.state = DownloadInfo.STATE_WAIT
                item.error = null
                EhDB.putDownloadInfo(item)
                mutableNotifyFlow.emit(item)
            }
            mWaitList.addAll(updateList)
            ensureDownloadLocked()
        }
        queued?.start()
    }

    suspend fun addDownload(downloadInfoList: List<DownloadInfo>) {
        // Import is serialized with dequeue/delete as well as list sorting. A queued row is never reset to NONE.
        mutex.withLock {
            sortMutex.withLock {
                val comparator = sortMode.comparator()
                for (info in downloadInfoList) {
                    if (containDownloadInfo(info.gid)) continue
                    if (info.state == DownloadInfo.STATE_WAIT || info.state == DownloadInfo.STATE_DOWNLOAD) {
                        info.state = DownloadInfo.STATE_NONE
                    }
                    allInfoList.insertWith(info, comparator)
                    mAllInfoMap[info.gid] = info
                    EhDB.putDownloadInfo(info)
                    EhDB.putDownloadArtist(info.gid, info.artistInfoList)
                }
            }
        }
    }

    suspend fun addDownloadLabel(downloadLabelList: List<DownloadLabel>) {
        val offset = downloadLabelList.size
        downloadLabelList.forEachIndexed { index, label ->
            if (!containLabel(label.label)) {
                label.position = index + offset
                labelList.add(EhDB.addDownloadLabel(label))
            }
        }
    }

    suspend fun restoreDownload(galleryInfo: BaseGalleryInfo, dirname: String) {
        mutex.withLock {
            val info = DownloadInfo(galleryInfo.asEntity(), dirname)
            info.state = DownloadInfo.STATE_NONE
            sortMutex.withLock { allInfoList.insertWith(info, sortMode.comparator()) }
            mAllInfoMap[galleryInfo.gid] = info
            EhDB.putDownloadInfo(info)
            mutableNotifyFlow.emit(info)
        }
    }

    suspend fun stopDownload(gid: Long) {
        val queued = mutex.withLock {
            val info = stopDownloadInternal(gid)
            if (info != null) {
                mutableNotifyFlow.emit(info)
                ensureDownloadLocked()
            } else null
        }
        queued?.start()
    }

    suspend fun stopRangeDownload(gidList: LongArray) {
        val queued = mutex.withLock {
            stopRangeDownloadInternal(gidList)
            for (info in gidList.mapNotNull { mAllInfoMap[it] }) mutableNotifyFlow.emit(info)
            ensureDownloadLocked()
        }
        queued?.start()
    }


    suspend fun stopAllDownload() {
        mutex.withLock { stopAllDownloadLocked() }
    }

    private suspend fun stopAllDownloadLocked() {
        for (item in mWaitList) {
            item.state = DownloadInfo.STATE_NONE
            EhDB.putDownloadInfo(item)
            mutableNotifyFlow.emit(item)
        }
        mWaitList.clear()
        stopCurrentDownloadInternal()?.let { mutableNotifyFlow.emit(it) }
    }

    /** Removal uses the same serialized ownership guard as a range deletion, including active new tasks. */
    suspend fun deleteDownload(gid: Long, deleteFiles: Boolean = false) = deleteRangeDownload(longArrayOf(gid), deleteFiles)


    suspend fun deleteRangeDownload(gidList: LongArray, deleteFiles: Boolean = false) {
        var removedFiles: List<DownloadInfo> = emptyList()
        var next: Job? = null
        mutex.withLock {
            stopRangeDownloadInternal(gidList)
            val list = gidList.mapNotNull { gid -> mAllInfoMap.remove(gid) }
            if (deleteFiles) {
                removedFiles = list.filter { info ->
                    // Only a valid single component under the selected local download root may be
                    // recursively deleted. Never interpret an imported name as another path or URI.
                    if (!TaskStorage.isSafeDirname(info.dirname)) return@filter false
                    val exactName = info.dirname!!
                    val dir = TaskStorage.dirOf(info, exactName)
                    // Ownership is checked while removal is serialized. Keep the manager lock through
                    // recursive deletion so a same-gid/same-dir retry cannot start and inherit an open
                    // directory being removed by this older delete operation.
                    dir.toString().startsWith('/') && withContext(Dispatchers.IO) {
                        runCatching { !TaskStorage.hasNewTaskClaim(dir) }.getOrDefault(false)
                    }
                }
            }
            EhDB.removeDownloadInfo(list)
            sortMutex.withLock { allInfoList.removeAll(list.toSet()) }
            list.forEach { mutableNotifyFlow.emit(it) }
            if (removedFiles.isNotEmpty()) {
                withContext(NonCancellable) {
                    withContext(Dispatchers.IO) {
                        for (info in removedFiles) {
                            info.downloadDir?.delete()
                            info.tempDownloadDir?.delete()
                        }
                    }
                    for (info in removedFiles) {
                        EhDB.removeDownloadDirname(info.gid)
                    }
                }
            }
            next = ensureDownloadLocked()
        }
        next?.start()
    }

    suspend fun sortDownloads(mode: SortMode) = sortMutex.withLock {
        allInfoList.sortWith(mode.comparator())
    }

    suspend fun resetAllReadingProgress() = runCatching {
        EhDB.clearProgressInfo()
    }.onFailure { logcat(it) }

    // Caller holds the manager coroutine mutex. Update in DB and listener; no ensureDownload.
    private suspend fun stopDownloadInternal(gid: Long): DownloadInfo? {
        // Check current task
        if (mCurrentTask?.gid == gid) {
            // Stop current
            return stopCurrentDownloadInternal()
        }
        val iterator = mWaitList.iterator()
        while (iterator.hasNext()) {
            val info = iterator.next()
            if (info.gid == gid) {
                // Remove from wait list
                iterator.remove()
                // Update state
                info.state = DownloadInfo.STATE_NONE
                // Update in DB
                EhDB.putDownloadInfo(info)
                return info
            }
        }
        return null
    }

    // Caller holds the manager coroutine mutex.
    private suspend fun stopCurrentDownloadInternal(): DownloadInfo? {
        val info = mCurrentTask
        // New tasks have a separate coroutine; cancel it without touching the legacy SpiderQueen.
        if (mCurrentNewJob != null || mCurrentNewExecutor != null) {
            val job = mCurrentNewJob
            if (job != null) {
                // Never overwrite a still-retiring job for the same gid on a rapid pause/restart cycle.
                val retiringId = nextRetiringId++
                mRetiringNewJobs[retiringId] = job
            }
            mCurrentNewJob = null
            mCurrentNewExecutor = null
            mCurrentTask = null
            mCurrentArchivePublished = false
            // Retire this job's speed interval before cancelling it. Its pending async progress callbacks
            // cannot land after a retry has started, and its old onNewTaskFinished no longer owns the queue.
            mSpeedReminder.stop()
            job?.cancel()
            if (info != null) {
                info.error = null
                info.state = DownloadInfo.STATE_NONE
                info.speed = 0
                info.remaining = -1
                EhDB.putDownloadInfo(info)
                mDownloadListener?.onCancel(info)
            }
            return info
        }
        val spider = mCurrentSpider
        // Release spider
        if (spider != null) {
            spider.removeOnSpiderListener(this@DownloadManager)
            SpiderQueen.releaseSpiderQueen(spider, SpiderQueen.MODE_DOWNLOAD)
        }
        mCurrentTask = null
        mCurrentSpider = null
        // Stop speed reminder
        mSpeedReminder.stop()
        if (info == null) {
            return null
        }

        // Update state
        info.state = DownloadInfo.STATE_NONE
        // Update in DB
        EhDB.putDownloadInfo(info)
        // Listener
        mDownloadListener?.onCancel(info)
        return info
    }

    // Caller holds the manager coroutine mutex.
    private suspend fun stopRangeDownloadInternal(gidList: LongArray) {
        // Two way
        if (gidList.size < mWaitList.size) {
            for (element in gidList) {
                stopDownloadInternal(element)
            }
        } else {
            // Check current task
            if (mCurrentTask != null && gidList.contains(mCurrentTask!!.gid)) {
                // Stop current
                stopCurrentDownloadInternal()
            }

            // Check all in wait list
            val iterator = mWaitList.iterator()
            while (iterator.hasNext()) {
                val info = iterator.next()
                if (gidList.contains(info.gid)) {
                    // Remove from wait list
                    iterator.remove()
                    // Update state
                    info.state = DownloadInfo.STATE_NONE
                    // Update in DB
                    EhDB.putDownloadInfo(info)
                }
            }
        }
    }

    /**
     * @param label Not allow new label
     */
    suspend fun changeLabel(list: Collection<DownloadInfo>, label: String?) {
        if (null != label && !containLabel(label)) {
            logcat(TAG, LogPriority.ERROR) { "Not exits label: $label" }
            return
        }
        list.forEach {
            it.label = label
        }
        EhDB.updateDownloadInfo(list)
    }

    suspend fun addLabel(label: String?) {
        if (label == null || containLabel(label)) {
            return
        }
        labelList.add(EhDB.addDownloadLabel(DownloadLabel(label, labelList.size)))
    }

    suspend fun renameLabel(from: String, to: String) {
        val index = labelList.indexOfFirst { it.label == from }
        if (index != -1) {
            val exist = labelList.removeAt(index)
            val new = exist.copy(label = to)
            labelList.add(index, new)
            EhDB.updateDownloadLabel(new)
            sortMutex.withLock {
                allInfoList.forEach {
                    if (it.label == from) {
                        it.label = to
                    }
                }
            }
        }
    }

    suspend fun deleteLabel(label: String) {
        with(labelList) {
            val index = indexOfFirst { it.label == label }
            val item = get(index)
            EhDB.removeDownloadLabel(item)
            subList(index + 1, size).forEach {
                it.position--
            }
            removeAt(index)
        }
        sortMutex.withLock {
            allInfoList.forEach {
                if (it.label == label) {
                    it.label = null
                }
            }
        }
    }

    suspend fun readMetadataFromLocal() {
        val list = sortMutex.withLock {
            allInfoList.mapNotNull {
                val updateGallery = it.pages == 0 || it.simpleTags == null
                val updateArtist = it.artistInfoList.isEmpty()
                if (updateGallery || updateArtist) {
                    Triple(it, updateGallery, updateArtist)
                } else {
                    null
                }
            }
        }.parMapNotNull(concurrency = 5) { (info, updateGallery, updateArtist) ->
            info.downloadDir?.run {
                val comicInfo = find(COMIC_INFO_FILE)?.let { readComicInfo(it) }
                if (comicInfo != null) {
                    val galleryInfo = if (updateGallery) {
                        info.pages = comicInfo.pageCount
                        info.simpleTags = comicInfo.toSimpleTags()
                        info.galleryInfo
                    } else {
                        null
                    }

                    val artistList = if (updateArtist && comicInfo.penciller != null) {
                        info.artistInfoList = DownloadArtist.from(info.gid, comicInfo.penciller)
                        info.gid to info.artistInfoList
                    } else {
                        null
                    }

                    if (galleryInfo != null || artistList != null) {
                        galleryInfo to artistList
                    } else {
                        null
                    }
                } else if (info.pages == 0) {
                    val galleryInfo = find(SPIDER_INFO_FILENAME)?.let {
                        readCompatFromPath(it)?.run {
                            info.pages = pages
                            info.galleryInfo
                        }
                    }

                    galleryInfo?.let { it to null }
                } else {
                    null
                }
            }
        }

        val galleryInfoList = buildList {
            list.forEach { (info, artists) ->
                info?.let {
                    add(it)
                }
                artists?.let { (gid, updateList) ->
                    EhDB.putDownloadArtist(gid, updateList)
                }
            }
        }
        if (galleryInfoList.isNotEmpty()) EhDB.updateGalleryInfo(galleryInfoList)
    }

    val isIdle: Boolean
        get() = mCurrentTask == null && mWaitList.isEmpty()

    // Legacy SpiderQueen callbacks are isolated from a new task; new tasks call the manager methods below
    // directly, on the same coroutine after publishing their committed state.
    // Legacy SpiderQueen events are accepted only while the same classic queen/current row still owns
    // the queue. Locking the complete state read/update prevents stale paused events and callbacks racing
    // with a new row. No manager lock is released here (apart from callback-owned metric locks).
    private fun legacyActiveLocked(): Boolean =
        mCurrentTask != null && mCurrentSpider != null && mCurrentNewJob == null && mCurrentNewExecutor == null

    override fun onGetPages(pages: Int) {
        launch {
            mutex.withLock {
                if (!legacyActiveLocked()) return@withLock
                val info = mCurrentTask ?: return@withLock
                info.total = pages
                mutableNotifyFlow.emit(info)
            }
        }
    }

    override fun onFatal(error: FatalException) {
        // Preserve the classic global stop/notification only for a still-active classic download.
        // A new task uses its own local fatal notification and never enters this branch.
        launch {
            mutex.withLock {
                if (!legacyActiveLocked()) return@withLock
                mDownloadListener?.onFatal(error)
                stopAllDownloadLocked()
            }
        }
    }

    override fun onPageDownload(index: Int, contentLength: Long, receivedSize: Long, bytesRead: Int) {
        // Capture the generation at callback receipt, then verify both ownership and generation under
        // the manager lock. Pending old callbacks must not reach a successor's statistics.
        val token = mSpeedReminder.activeToken() ?: return
        launch {
            mutex.withLock {
                if (!legacyActiveLocked() || !mSpeedReminder.isActive(token)) return@withLock
                mSpeedReminder.record(token, index, contentLength, receivedSize, bytesRead)
            }
        }
    }

    override fun onPageSuccess(index: Int, finished: Int, downloaded: Int, total: Int) {
        launch {
            mutex.withLock {
                if (!legacyActiveLocked()) return@withLock
                val info = mCurrentTask ?: return@withLock
                mSpeedReminder.activeToken()?.let { token -> mSpeedReminder.done(token, index) }
                info.finished = finished
                info.downloaded = downloaded
                info.total = total
                mDownloadListener?.onDownload(info)
                mutableNotifyFlow.emit(info)
            }
        }
    }

    override fun onPageFailure(index: Int, error: String?, finished: Int, downloaded: Int, total: Int) {
        launch {
            mutex.withLock {
                if (!legacyActiveLocked()) return@withLock
                val info = mCurrentTask ?: return@withLock
                mSpeedReminder.activeToken()?.let { token -> mSpeedReminder.done(token, index) }
                info.finished = finished
                info.downloaded = downloaded
                info.total = total
                mutableNotifyFlow.emit(info)
            }
        }
    }

    override fun onFinish(finished: Int, downloaded: Int, total: Int, failed: Boolean) {
        launch {
            var next: Job? = null
            mutex.withLock {
                if (!legacyActiveLocked()) return@withLock
                val info = mCurrentTask ?: return@withLock
                val spider = mCurrentSpider
                mCurrentSpider = null
                mCurrentTask = null
                if (spider != null) {
                    spider.removeOnSpiderListener(DownloadManager)
                    SpiderQueen.releaseSpiderQueen(spider, SpiderQueen.MODE_DOWNLOAD)
                }
                mSpeedReminder.stop()
                info.finished = finished
                info.downloaded = downloaded
                info.total = total
                info.legacy = total - finished
                info.state = if (failed) DownloadInfo.STATE_FAILED else DownloadInfo.STATE_FINISH
                EhDB.putDownloadInfo(info)
                mDownloadListener?.onFinish(info)
                mutableNotifyFlow.emit(info)
                next = ensureDownloadLocked()
            }
            next?.start()
        }
    }

    interface DownloadListener {
        /**
         * Fatal error
         */
        fun onFatal(error: FatalException)

        /**
         * Start download
         */
        fun onStart(info: DownloadInfo)

        /**
         * Update download speed
         */
        fun onDownload(info: DownloadInfo)

        /**
         * Download done
         */
        fun onFinish(info: DownloadInfo)

        /**
         * Download done
         */
        fun onCancel(info: DownloadInfo)
    }

    private data class MetricsToken(val owner: Job)

    private val mSpeedReminder = object {
        // Async metrics callbacks are admitted only for the interval that scheduled them.
        @Volatile
        private var interval: Job? = null
        private val contentLengthMap = SparseLongArray()
        private val receivedSizeMap = SparseLongArray()
        private val tracker = SpeedTracker()
        private val mutex = Mutex()
        private var currentJob: Job? = null
        fun start() {
            if (currentJob == null) {
                lateinit var token: MetricsToken
                token = MetricsToken(launch(start = CoroutineStart.LAZY) {
                    tracker.speedFlow().collect { speed -> updateSpeed(token, speed) }
                })
                interval = token.owner
                currentJob = token.owner
                token.owner.start()
            }
        }

        // Called while holding the manager mutex. Never join the old interval here: its updateSpeed
        // may be waiting for this same mutex. Cancellation plus a generation check prevents late
        // ticks, and resetting under the metrics/tracker locks makes the next run start clean.
        suspend fun stop() {
            withContext(NonCancellable) {
                val owner = interval ?: currentJob
                interval = null
                currentJob = null
                owner?.cancel()
                mutex.withLock {
                    contentLengthMap.clear()
                    receivedSizeMap.clear()
                    tracker.reset()
                }
            }
        }

        fun activeToken(): MetricsToken? = interval?.let { owner -> if (owner.isActive) MetricsToken(owner) else null }
        fun isActive(token: MetricsToken): Boolean = interval === token.owner && token.owner.isActive
        // Caller holds the manager coroutine mutex: token check, map edits and samples share the same transaction.
        suspend fun record(token: MetricsToken, index: Int, contentLength: Long, received: Long, bytes: Int) {
            if (!isActive(token)) return
            mutex.withLock {
                if (!isActive(token)) return@withLock
                contentLengthMap.put(index, contentLength)
                receivedSizeMap.put(index, received)
                tracker.track(bytes)
            }
        }
        suspend fun done(token: MetricsToken, index: Int) {
            if (!isActive(token)) return
            mutex.withLock {
                if (!isActive(token)) return@withLock
                contentLengthMap.delete(index)
                receivedSizeMap.delete(index)
            }
        }
        suspend fun onDone(index: Int) {
            mutex.withLock {
                contentLengthMap.delete(index)
                receivedSizeMap.delete(index)
            }
        }

        suspend fun onFinish() {
            mutex.withLock {
                contentLengthMap.clear()
                receivedSizeMap.clear()
            }
        }

        private suspend fun updateSpeed(token: MetricsToken, speed: Long) {
            // Check the generation and ownership under the same manager lock. Stopping clears the token
            // for both classic and new tasks, so a paused run cannot write a tick into its successor.
            var update: DownloadInfo? = null
            // This object also has its own metrics lock. The ownership/generation check must take the
            // enclosing DownloadManager lock explicitly, never the shadowing metrics lock.
            this@DownloadManager.mutex.withLock {
                if (!isActive(token)) return@withLock
                val info = mCurrentTask ?: return@withLock
                info.speed = speed
                if (info.total <= 0) {
                    info.remaining = -1
                } else if (speed == 0L) {
                    info.remaining = 300L * 24L * 60L * 60L * 1000L
                } else {
                    var downloadingCount = 0
                    var downloadingContentLengthSum = 0L
                    var totalSize = 0L
                    mutex.withLock {
                        for (i in 0..<contentLengthMap.size) {
                            val contentLength = contentLengthMap.valueAt(i)
                            val receivedSize = receivedSizeMap.valueAt(i)
                            downloadingCount++
                            downloadingContentLengthSum += contentLength
                            totalSize += contentLength - receivedSize
                        }
                    }
                    if (downloadingCount != 0) {
                        totalSize += downloadingContentLengthSum * (info.total - info.downloaded - downloadingCount) / downloadingCount
                        info.remaining = totalSize / speed * 1000
                    }
                }
                update = info
            }
            update?.let { info ->
                mDownloadListener?.onDownload(info)
                mutableNotifyFlow.emit(info)
            }
        }
    }

    private const val TAG = "DownloadManager"
}

var downloadLocation: Path
    get() = with(Settings) {
        if (downloadScheme != null) {
            Uri.Builder().apply {
                scheme(downloadScheme)
                encodedAuthority(downloadAuthority)
                encodedPath(downloadPath)
                encodedQuery(downloadQuery)
                encodedFragment(downloadFragment)
            }.build().toOkioPath()
        } else {
            AppConfig.defaultDownloadDir?.toOkioPath() ?: "".toPath()
        }
    }
    set(value) = with(value.toUri()) {
        Settings.edit {
            downloadScheme = scheme
            downloadAuthority = encodedAuthority
            downloadPath = encodedPath
            downloadQuery = encodedQuery
            downloadFragment = encodedFragment
        }
    }

/** A persisted row whose directory already carries new-task ownership, including idle rows. */
suspend fun DownloadInfo.isNewDownloadTask(): Boolean {
    val dirname = dirname ?: return false
    return withContext(Dispatchers.IO) {
        runCatching { TaskStorage.hasNewTaskClaim(downloadLocation / dirname) }.getOrDefault(false)
    }
}

val DownloadInfo.downloadDir get() = dirname?.let { downloadLocation / it }
val DownloadInfo.archiveFile get() = downloadDir?.run { find("$gid.cbz") ?: find("$gid.zip") }
val GalleryInfo.tempDownloadDir get() = AppConfig.externalTempPersistDir?.let { it / "$gid" }