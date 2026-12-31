package com.hippo.ehviewer.spider

import com.ehviewer.core.files.delete
import com.ehviewer.core.files.exists
import com.ehviewer.core.files.find
import com.ehviewer.core.files.isFile
import com.ehviewer.core.files.mkdirs
import com.ehviewer.core.files.moveTo
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.files.read
import com.ehviewer.core.files.write
import com.ehviewer.core.database.model.DownloadInfo
import com.ehviewer.core.model.BaseGalleryInfo
import com.ehviewer.core.model.GalleryDetail
import com.ehviewer.core.model.GalleryInfo
import com.ehviewer.core.util.logcat
import com.ehviewer.core.util.unescapeXml
import com.hippo.ehviewer.client.EhEngine
import com.hippo.ehviewer.client.EhUrl
import com.hippo.ehviewer.client.EhUtils.getCategory
import com.hippo.ehviewer.client.getThumbKey
import com.hippo.ehviewer.client.parser.ParserUtils
import com.hippo.ehviewer.download.downloadLocation
import com.hippo.ehviewer.util.sha1
import com.hippo.ehviewer.jni.sha1 as nativeSha1
import com.ehviewer.core.files.list
import kotlinx.io.readString
import kotlinx.io.writeString
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okio.Path

/** Durable stages of a new task. The task owns this type so its serializer always sees the same enum. */
@Serializable
internal enum class Phase { META, IMAGES, PACKING, RELEASING, COMPLETE }

/** Ordinary unpacked image names and actual formats. Kept independent of the CBZ choice. */
@Serializable
internal data class PageFileInfo(
    val name: String,
    val extension: String,
    val size: Long,
    val sha1: String,
)

@Serializable
internal data class PendingPublish(
    val temporaryName: String,
    val targetName: String,
    val size: Long,
    val sha1: String,
    val isArchive: Boolean = false,
    /** Local staging identity captured from its open descriptor; older manifests have no identity. */
    val device: Long? = null,
    val inode: Long? = null,
)

/**
 * The exclusive durable state of a new task. Legacy tasks and read-only page caches never
 * use these phases, and neither reading nor sharing a page may advance them.
 */
@Serializable
internal data class NewDownloadTask(
    val schemaVersion: Int = 1,
    val gid: Long,
    val token: String,
    val dirname: String,
    val pages: Int,
    val archiveRequested: Boolean,
    val phase: Phase,
    /** Zero-based page ordinal -> committed unpacked file. JSON keys are strings on disk. */
    val committed: Map<Int, PageFileInfo> = emptyMap(),
    val comicInfoSha1: String? = null,
    val pending: PendingPublish? = null,
    val archiveSize: Long = 0,
    val archiveSha1: String? = null,
    val archivePublished: Boolean = false,
    /** Only an archive built and verified by this task may consume this task's sources. */
    val ownArchive: Boolean = false,
    val error: String? = null,
)

internal data class PreparedMetadata(val pages: Int, val sha1: String)

internal object TaskStorage {
    private val json = Json { encodeDefaults = true; ignoreUnknownKeys = false }
    const val FILE_NAME = ".ehviewer-task"
    private val COMMITTED_EXTENSIONS = listOf("jpg", "jpeg", "png", "gif", "webp", "bmp", "ico", "wbmp")
    private fun tempXmlName() = ".ehviewer-task-XML." + java.util.UUID.randomUUID().toString() + ".tmp"

    fun load(dir: Path): NewDownloadTask? {
        val file = dir.find(FILE_NAME)
            ?.takeIf { it.isFile }
            ?: return null
        return runCatching { json.decodeFromString<NewDownloadTask>(file.read { readString() }) }.onFailure {
            logcat(TAG, it)
        }.getOrNull()?.takeIf { task -> validShape(task) && task.dirname == dir.name }
    }

    /** Read a validated new task owned by the matching directory and gallery. This never creates or promotes a task. */
    fun readOnlyOwnedTask(info: GalleryInfo, dirname: String): NewDownloadTask? {
        if (info.gid <= 0 || !isSafeDirname(dirname)) return null
        val dir = downloadLocation / dirname
        if (!dir.toString().startsWith('/') || dir.name != dirname) return null
        // Reader routing checks a final archive first. If none exists, any validated owned task can
        // expose only its actual committed loose pages; publication state is not an archive availability test.
        return load(dir)?.takeIf { it.gid == info.gid && it.token == info.token && it.dirname == dirname }
    }

    fun exists(dir: Path): Boolean = TaskStorage.load(dir) != null

    /** Publish a locally created staging entry without replacing any existing destination. */
    fun linkLocalExclusive(source: Path, target: Path) {
        require(source.parent == target.parent) { "Exclusive publication requires one task directory" }
        requireOwnedLocalDirectory(requireNotNull(target.parent) { "Publication target has no parent" })
        // link is the no-clobber commit point; it never replaces a foreign destination.
        android.system.Os.link(source.toString(), target.toString())
    }

    /** Remove only our own old staging pathname after the target hard link committed. */
    fun unlinkStagingAlias(staging: Path) {
        requireOwnedLocalDirectory(requireNotNull(staging.parent) { "Staging alias has no parent" })
        android.system.Os.remove(staging.toString())
    }

    fun publishLocalExclusive(source: Path, target: Path) {
        linkLocalExclusive(source, target)
        runCatching { unlinkStagingAlias(source) }.onFailure { logcat(TAG, it) }
    }

    /** Remove a known local regular-file alias only while its path still identifies this inode. */
    fun unlinkOwnedAlias(path: Path, device: Long, inode: Long) {
        requireOwnedLocalDirectory(requireNotNull(path.parent) { "Staging alias has no parent" })
        val now = android.system.Os.stat(path.toString())
        if (now.st_dev == device && now.st_ino == inode && (now.st_mode and android.system.OsConstants.S_IFMT) == android.system.OsConstants.S_IFREG) {
            android.system.Os.remove(path.toString())
        }
    }

    private fun unlinkPendingAlias(dir: Path, pending: PendingPublish) {
        val device = pending.device ?: return
        val inode = pending.inode ?: return
        runCatching { unlinkOwnedAlias(dir / pending.temporaryName, device, inode) }.onFailure { logcat(TAG, it) }
    }

    /** Remove this attempt's random source alias by its recorded inode, never by a guessed filename. */
    fun discardOwnStagingAlias(dir: Path, pending: PendingPublish) {
        requireOwnedLocalDirectory(dir)
        require(!pending.isArchive) { "Only this task's local page staging alias can be discarded" }
        val device = pending.device ?: return
        val inode = pending.inode ?: return
        val base = NewDownloadWriter.temporaryNameForTarget(pending.targetName)
        val suffix = pending.temporaryName.removePrefix(base + ".")
        require(pending.temporaryName.startsWith(base + ".") && taskUuid.matches(suffix)) { "Not this task's page staging alias" }
        runCatching {
            val alias = dir / pending.temporaryName
            if (alias.exists()) unlinkOwnedAlias(alias, device, inode)
        }.onFailure { logcat(TAG, it) }
    }

    /** Ensure destructive helpers only operate on a direct task directory below the selected root. */
    fun requireOwnedLocalDirectory(dir: Path) {
        require(dir.toString().startsWith('/') && dir.parent?.toString() == downloadLocation.toString() && isSafeDirname(dir.name)) { "Refusing to modify outside a local task directory" }
    }

    /** Validate a single gallery directory component before using stored names in delete operations. */
    fun isSafeDirname(dirname: String?): Boolean = dirname != null && dirname.isNotBlank() && dirname != "." && dirname != ".." && dirname.none { it == '/' || it == '\\' }

    private fun releasePinName(gid: Long, ordinal: String): String = ".ehviewer-release.$gid.$ordinal.tmp"
    private fun isOwnReleasePinName(gid: Long, name: String): Boolean {
        val prefix = ".ehviewer-release.$gid."
        if (!name.startsWith(prefix) || !name.endsWith(".tmp")) return false
        return isTaskUuid(name.removePrefix(prefix).dropLast(4))
    }

    /** Verify the actually opened inode, then remove it through a named private link. A surviving pin is recognizable and resumable. */
    fun removeVerifiedSourceFile(dir: Path, gid: Long, fileName: String, expectedSize: Long?, expectedSha1: String) {
        requireOwnedLocalDirectory(dir)
        require(fileName == COMIC_INFO_FILE || isStrictPageName(fileName)) { "Unexpected source name for release" }
        val original = dir / fileName
        val named = original.metadataOrNull() ?: return
        require(named.isRegularFile) { "Source no longer names a regular file: $fileName" }
        val opened = android.system.Os.open(original.toString(), android.system.OsConstants.O_RDONLY or android.system.OsConstants.O_CLOEXEC or android.system.OsConstants.O_NOFOLLOW, 0)
        var pinToClean: Path? = null
        var createdThisAttempt = false
        var verifiedDevice: Long? = null
        var verifiedInode: Long? = null
        try {
            val before = android.system.Os.fstat(opened)
            require(isRegular(before) && (before.st_nlink == 1L || before.st_nlink == 2L) && (expectedSize == null || before.st_size == expectedSize)) { "Source changed before release: $fileName" }
            if (before.st_nlink == 2L) {
                // Resume only when an earlier attempt lost its public name after creating this exact
                // strict private link. A foreign or ambiguous extra hard link is never removed.
                val matches = dir.list().mapNotNull { candidate ->
                    if (!isOwnReleasePinName(gid, candidate.name)) return@mapNotNull null
                    val pin = runCatching { android.system.Os.stat(candidate.toString()) }.getOrNull()
                    if (pin != null && isRegular(pin) && pin.st_dev == before.st_dev && pin.st_ino == before.st_ino) candidate to pin else null
                }
                val existing = matches.singleOrNull() ?: error("Unrecognized hard link on a committed source; refusing to release: $fileName")
                val pin = existing.second
                require(pin.st_nlink == 2L && pin.st_size == before.st_size && pin.st_mode == before.st_mode &&
                    pin.st_mtim.tv_sec == before.st_mtim.tv_sec && pin.st_mtim.tv_nsec == before.st_mtim.tv_nsec) { "Private release link changed; refusing to release: $fileName" }
                pinToClean = existing.first
            }
            verifiedDevice = before.st_dev
            verifiedInode = before.st_ino
            // Hash a duplicate fd so this descriptor stays owned here until all identity checks finish.
            val digest = android.os.ParcelFileDescriptor.dup(opened).use { nativeSha1(it.fd) }
            val afterHash = android.system.Os.fstat(opened)
            require(isRegular(afterHash) && before.st_dev == afterHash.st_dev && before.st_ino == afterHash.st_ino && before.st_size == afterHash.st_size && before.st_mode == afterHash.st_mode && before.st_nlink == afterHash.st_nlink && before.st_mtim.tv_sec == afterHash.st_mtim.tv_sec && before.st_mtim.tv_nsec == afterHash.st_mtim.tv_nsec && before.st_ctim.tv_sec == afterHash.st_ctim.tv_sec && before.st_ctim.tv_nsec == afterHash.st_ctim.tv_nsec) { "Source changed while it was verified: $fileName" }
            require(digest == expectedSha1) { "Source bytes no longer match this task's committed digest: $fileName" }
            val atName = android.system.Os.stat(original.toString())
            require(atName.st_dev == before.st_dev && atName.st_ino == before.st_ino && isRegular(atName)) { "Source path was replaced; refusing to delete: $fileName" }
            if (pinToClean == null) {
                val pinPath = dir / releasePinName(gid, java.util.UUID.randomUUID().toString())
                android.system.Os.link(original.toString(), pinPath.toString())
                createdThisAttempt = true
                pinToClean = pinPath
                val linked = android.system.Os.stat(pinPath.toString())
                require(isRegular(linked) && linked.st_dev == before.st_dev && linked.st_ino == before.st_ino && linked.st_nlink == before.st_nlink + 1L &&
                    linked.st_size == before.st_size && linked.st_mode == before.st_mode && linked.st_mtim.tv_sec == before.st_mtim.tv_sec && linked.st_mtim.tv_nsec == before.st_mtim.tv_nsec) { "Pinned inode does not match the verified source: $fileName" }
            }
            val current = android.system.Os.stat(original.toString())
            require(current.st_dev == before.st_dev && current.st_ino == before.st_ino && isRegular(current) && current.st_nlink == 2L) { "Source path changed before unlinking: $fileName" }
            android.system.Os.remove(original.toString())
            val ownedPin = pinToClean ?: error("Missing private release link")
            val pin = android.system.Os.stat(ownedPin.toString())
            require(isRegular(pin) && pin.st_dev == before.st_dev && pin.st_ino == before.st_ino && pin.st_nlink == 1L && pin.st_size == before.st_size) { "Source changed during deletion; retained the verified inode at the private name" }
            // This strict private name owns the last link to the verified bytes. Deleting it finishes
            // source release. If interrupted before this point, the named pin is recovered next time.
            android.system.Os.remove(ownedPin.toString())
            pinToClean = null
        } finally {
            val pin = pinToClean
            val dev = verifiedDevice
            val ino = verifiedInode
            // Only undo the fresh pin created and checked by this call. A pin resumed from an
            // earlier interrupted attempt is not garbage-collected here; recovery or final
            // task bookkeeping owns it after verifying its strict name and inode.
            if (createdThisAttempt && pin != null && dev != null && ino != null) runCatching {
                val stat = android.system.Os.stat(pin.toString())
                if (isRegular(stat) && stat.st_dev == dev && stat.st_ino == ino) android.system.Os.remove(pin.toString())
            }.onFailure { logcat(TAG, it) }
            android.system.Os.close(opened)
        }
    }
    private fun isRegular(value: android.system.StructStat): Boolean =
        (value.st_mode and android.system.OsConstants.S_IFMT) == android.system.OsConstants.S_IFREG

    private fun isStrictPageName(value: String): Boolean {
        if (value.length <= 9 || value[8] != '.') return false
        val index = value.substring(0, 8).toIntOrNull() ?: return false
        if (index < 0) return false
        val extension = value.substring(9)
        return extension in COMMITTED_EXTENSIONS && pageName(index, extension) == value
    }

    fun initFresh(dir: Path, gid: Long, token: String, pages: Int, archiveRequested: Boolean): Boolean {
        require(dir.toString().startsWith('/') && dir.parent?.toString() == downloadLocation.toString() && isSafeDirname(dir.name)) { "New tasks require a local task directory" }
        if (hasNewTaskClaim(dir)) return ownsNewTask(dir, gid)
        if (dir.exists() && runCatching { dir.list().isNotEmpty() }.getOrDefault(true)) return false
        dir.mkdirs()
        val created = NewDownloadTask(gid = gid, token = token, dirname = dir.name, pages = pages.coerceAtLeast(0), archiveRequested = archiveRequested, phase = Phase.META)
        val saved = runCatching { save(dir, created) }
        if (saved.isFailure) {
            saved.exceptionOrNull()?.let { logcat(TAG, it) }
            // Ambiguous failures can occur after the atomic manifest was already published. Only
            // report success if the exact new task is actually readable and self-identifying.
            return load(dir) == created && ownsNewTask(dir, gid)
        }
        // If the process stops before the marker, the valid manifest is already a durable claim.
        // A failed sidecar leaves that valid task resumable rather than admitting an unlinked
        // orphan or discarding a committed manifest. Its write error is logged for diagnostics.
        runCatching { markTask(dir, gid) }.onFailure { logcat(TAG, it) }
        return true
    }

    /** One-way creation claim for this task. It is not an archive ownership or legacy migration marker. */
    fun markerExists(dir: Path): Boolean = hasNewTaskClaim(dir)

    /** Written only when first creating the new task, before its manifest is published. */
    fun markTask(dir: Path, gid: Long) {
        val marker = dir / PENDING_MARKER
        dir.mkdirs()
        // The owning manifest may already have been atomically saved when this runs. Its presence is
        // not a reason to skip marking our own just-created task; only an already-published marker is.
        // A failed previous marker publication may leave a random staging file; never delete by pattern.
        if (marker.exists()) return
        val staging = dir / (PENDING_MARKER + "." + java.util.UUID.randomUUID().toString() + ".tmp")
        try {
            val fd = android.system.Os.open(staging.toString(), android.system.OsConstants.O_CREAT or android.system.OsConstants.O_EXCL or android.system.OsConstants.O_WRONLY, 420)
            android.system.Os.close(fd)
            staging.write { writeString("new-task-1:gid=" + gid) }
            // Publication is exclusive: never replace any existing marker.
            android.system.Os.link(staging.toString(), marker.toString())
        } finally {
            // Only remove our own exclusive staging name, never the published marker.
            if (staging.exists()) staging.delete()
        }
    }

    private fun validShape(task: NewDownloadTask): Boolean {
        if (task.schemaVersion != 1 || task.gid <= 0 || task.dirname.isBlank() || task.dirname == "." || task.dirname == ".." || task.dirname.any { it == '/' || it == '\\' } || task.pages < 0) return false
        if (task.committed.size > task.pages || task.committed.any { (i, page) -> i !in 0 until task.pages || page.size <= 0 || page.sha1.length != 40 || !isSupportedName(i, page.extension) || pageName(i, page.extension) != page.name }) return false
        if (task.committed.values.map { it.name }.toSet().size != task.committed.size) return false
        val archiveName = "${task.gid}.cbz"
        val hasArchiveIntent = task.pending?.isArchive == true
        if (task.pending != null) {
            val pending = task.pending
            if (pending.size <= 0 || pending.sha1.length != 40 || pending.targetName == COMIC_INFO_FILE || pending.targetName == FILE_NAME || pending.temporaryName == FILE_NAME) return false
            if (pending.device == null || pending.inode == null || pending.device < 0 || pending.inode <= 0) return false
            if (hasArchiveIntent) {
                if (task.phase != Phase.PACKING || !task.archiveRequested || pending.targetName != archiveName) return false
                val archivePrefix = ".ehviewer-task.${task.gid}."
                val attempt = pending.temporaryName.removePrefix(archivePrefix).removeSuffix(".cbz.tmp")
                if (!pending.temporaryName.startsWith(archivePrefix) || !pending.temporaryName.endsWith(".cbz.tmp") || !isTaskUuid(attempt)) return false
                if (pending.temporaryName != archiveTemporaryName(task.gid, attempt)) return false
            } else {
                if (task.phase != Phase.IMAGES) return false
                val matched = (0 until task.pages).firstOrNull { i -> COMMITTED_EXTENSIONS.any { pageName(i, it) == pending.targetName } } ?: return false
                val ext = pending.targetName.substringAfterLast('.')
                // Stage names include the creator's random suffix; the exclusive file name is recorded in pending.
                val base = NewDownloadWriter.temporaryName(matched, ext)
                val suffix = pending.temporaryName.removePrefix(base + ".")
                if (matched in task.committed || !pending.temporaryName.startsWith(base + ".") || !Regex("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}").matches(suffix)) return false
            }
        }
        val hasComicSha = task.comicInfoSha1 != null
        if (hasComicSha && task.comicInfoSha1!!.length != 40) return false
        return when (task.phase) {
            // The choice is captured at first creation, before META. Both choices permit metadata and page stages.
            Phase.META -> task.committed.isEmpty() && !task.archivePublished && !task.ownArchive && !hasArchiveIntent && !hasComicSha && task.archiveSize == 0L && task.archiveSha1 == null
            Phase.IMAGES -> task.pages > 0 && !task.archivePublished && !task.ownArchive && hasComicSha && !hasArchiveIntent && task.archiveSize == 0L && task.archiveSha1 == null
            Phase.PACKING -> task.pages > 0 && task.archiveRequested && !task.archivePublished && !task.ownArchive && hasComicSha && task.committed.size == task.pages && task.archiveSize == 0L && task.archiveSha1 == null
            Phase.RELEASING -> task.pages > 0 && task.archiveRequested && task.archivePublished && task.ownArchive && hasComicSha && !hasArchiveIntent && task.archiveSize > 0 && task.archiveSha1?.length == 40 && task.committed.size == task.pages
            Phase.COMPLETE -> if (task.archivePublished) {
                task.archiveRequested && task.ownArchive && task.archiveSize > 0 && task.archiveSha1?.length == 40 && task.comicInfoSha1 != null && task.pending == null
            } else {
                !task.ownArchive && !task.archiveRequested && task.archiveSize == 0L && task.archiveSha1 == null && task.pending == null && !hasArchiveIntent
            }
        }
    }

    /** Exclusive sidecar written by the new executor, never by legacy download or read-only code. */
    fun ownsNewTask(dir: Path, gid: Long): Boolean {
        if (!dir.toString().startsWith('/')) return false
        // A validated manifest is self-identifying, even when a crash lands between its commit and markTask.
        // A sidecar for another gallery blocks recovery; this task's own tag or absent sidecar is sufficient.
        val task = load(dir) ?: return false
        if (task.gid != gid) return false
        val marker = dir / PENDING_MARKER
        if (!marker.exists()) {
            // An interrupted markTask creates a random sidecar temp first. Only this gallery's explicit tag
            // may complete ownership while the final marker is still absent.
            val tags = dir.list().filter { path -> path.name.startsWith(PENDING_MARKER + ".") }
            return tags.isEmpty() || tags.any { path ->
                runCatching { path.metadataOrNull()?.isRegularFile == true && path.read { readString() } == "new-task-1:gid=$gid" }.getOrDefault(false)
            }
        }
        if (!marker.isFile) return false
        return runCatching { marker.read { readString() } }.getOrNull() == "new-task-1:gid=$gid"
    }

    /** Existing sidecar or manifest names belong to a new task even if damaged. Unknown files are never claimed. */
    fun hasNewTaskClaim(dir: Path): Boolean {
        if (!dir.toString().startsWith('/')) return false
        // Actual files only. A stale directory listing made during a concurrent cleanup must never
        // resurrect an already-removed task claim when creating/opening a different download.
        val names = runCatching { dir.list().map { it.name } }.getOrNull() ?: return false
        return names.any { name ->
            if (name == FILE_NAME || name.startsWith(FILE_NAME + ".")) {
                (dir / name).let { path -> runCatching { path.metadataOrNull()?.isRegularFile == true }.getOrDefault(false) }
            } else if (name == PENDING_MARKER || name.startsWith(PENDING_MARKER + ".")) {
                (dir / name).let { path -> runCatching { path.metadataOrNull()?.isRegularFile == true }.getOrDefault(false) }
            } else false
        }
    }

    fun pageName(index: Int, extension: String): String = perFilename(index, extension)

    // These are the only source formats consumed by the new bounded writer/readback. Never
    // commit an arbitrary file extension just because it happens to contain four word characters.
    fun isSupportedName(index: Int, extension: String): Boolean =
        COMMITTED_EXTENSIONS.any { it == extension } && FileNameRegex.matches(pageName(index, extension))

    /** New tasks always write to the selected download directory, never the legacy page temp root. */
    fun dirOf(info: GalleryInfo, dirname: String): Path {
        require(isSafeDirname(dirname)) { "Download directory name must be exactly one local path component" }
        return downloadLocation / dirname
    }

    fun dirOf(info: DownloadInfo): Path = dirOf(info, requireNotNull(info.dirname) { "Download directory is not assigned" })

    /** New tasks always write to the selected download directory, never the legacy page temp root. */
    fun phaseAfterPages(task: NewDownloadTask): Phase =
        if (task.archiveRequested) Phase.PACKING else Phase.COMPLETE

    /** Must be called on IO, not while another manifest mutation is in flight. */
    /** A known foreign claim or existing files cannot be adopted as this row's fresh new task. */
    fun freshCreationBlocked(dir: Path, gid: Long): Boolean =
        hasNewTaskClaim(dir) && !ownsNewTask(dir, gid) || dir.exists() && !hasNewTaskClaim(dir) && runCatching { dir.list().isNotEmpty() }.getOrDefault(true)

    fun save(dir: Path, task: NewDownloadTask) {
        require(validShape(task)) { "Invalid task manifest: $task" }
        val file = dir / FILE_NAME
        require(dir.toString().startsWith('/')) { "New task manifests require an atomic local directory" }
        if (file.exists()) require(ownsNewTask(dir, task.gid) || load(dir)?.gid == task.gid) { "Refusing to replace an unrecognized task manifest" }
        dir.mkdirs()
        val staging = dir / (FILE_NAME + "." + java.util.UUID.randomUUID().toString() + ".tmp")
        val freshFd = android.system.Os.open(staging.toString(), android.system.OsConstants.O_CREAT or android.system.OsConstants.O_EXCL or android.system.OsConstants.O_WRONLY, 420)
        android.system.Os.close(freshFd)
        staging.write { writeString(json.encodeToString(NewDownloadTask.serializer(), task)) }
        val readback = json.decodeFromString<NewDownloadTask>(staging.read { readString() })
        try {
            check(readback == task) { "Task manifest readback failed" }
            staging moveTo file // same-directory atomic rename, preserves the previous manifest on failure
        } finally {
            // Publishing replaces this name. On failure only our unique exclusive staging entry remains here.
            if (staging.exists()) staging.delete()
        }
        check(load(dir) == task) { "Task manifest commit failed" }
    }

    /** True only if the manifest past it was committed and the actual on-disk XML still matches it. */
    fun comicInfoOk(dir: Path, task: NewDownloadTask): Boolean {
        val sha = task.comicInfoSha1 ?: return false
        if (task.pages <= 0) return false
        val file = dir / COMIC_INFO_FILE
        if (!file.isFile) return false
        if (runCatching { file.sha1() }.getOrNull() != sha) return false
        val info = readComicInfo(file) ?: return false
        return info.pageCount == task.pages && info.web?.let { sameGalleryUrl(it, task) } == true
    }

    private fun sameGalleryUrl(value: String, task: NewDownloadTask): Boolean =
        value.trimEnd('/') == EhUrl.getGalleryDetailUrl(task.gid, task.token).trimEnd('/')

    /**
     * Obtain metadata first. A request result, not a request flag, supplies all fields when
     * the task only has a brief gallery record. The XML is renamed into place only after parsing.
     */
    suspend fun prepareComicInfo(task: NewDownloadTask, info: GalleryInfo, dir: Path): PreparedMetadata {
        require(task.gid == info.gid && task.token == info.token && task.dirname == dir.name) { "Metadata identity mismatch" }
        // A previously committed valid XML is authoritative for this same gallery/task. Recover it
        // without another network request, regeneration, or rewrite. Anything else already occupying
        // the final metadata path is left untouched and stops preparation before any page transfer.
        val existingXml = dir / COMIC_INFO_FILE
        if (existingXml.exists()) {
            check(existingXml.isFile) { "An unrelated object occupies ComicInfo.xml; refusing to replace it" }
            val prior = readComicInfo(existingXml) ?: error("Existing ComicInfo.xml cannot be parsed; it was not changed")
            val priorPages = prior.pageCount
            val priorSha = existingXml.sha1()
            check(priorPages > 0 && (task.pages == 0 || task.pages == priorPages) && prior.web?.let { sameGalleryUrl(it, task) } == true &&
                comicInfoOk(dir, task.copy(pages = priorPages, comicInfoSha1 = priorSha))) {
                "Existing ComicInfo.xml does not match this gallery/task; it was not changed"
            }
            return PreparedMetadata(priorPages, priorSha)
        }
        val resolved: GalleryInfo
        val pages: Int
        if (info.pages > 0 && (info is GalleryDetail || !info.simpleTags.isNullOrEmpty())) {
            resolved = info
            pages = info.pages
        } else {
            val response = EhEngine.getGalleryApiMetadata(task.gid, task.token)
            require(response.gid == task.gid && response.pages > 0) { "Metadata response mismatch" }
            pages = response.pages
            resolved = BaseGalleryInfo(gid = response.gid, token = task.token).apply {
                title = response.title.unescapeXml()
                titleJpn = response.titleJpn.unescapeXml()
                category = getCategory(response.category)
                thumbKey = getThumbKey(response.thumb)
                uploader = response.uploader?.unescapeXml()
                posted = ParserUtils.formatDate(response.posted * 1000)
                rating = response.rating
                simpleTags = response.tags
                this.pages = response.pages
                generateSLang()
            }
        }
        if (task.pages > 0) require(task.pages == pages) { "Metadata page count changed" }
        val xml = resolved.getComicInfo()
        val expectedUrl = resolved.token.let { EhUrl.getGalleryDetailUrl(resolved.gid, it) }
        val file = dir / COMIC_INFO_FILE
        val staging = dir / tempXmlName()
        dir.mkdirs()
        try {
            // Never remove a pre-existing name: the staging name is random, and clearing it here adds no safety.
            writeComicInfo(xml, staging)
            val parsed = readComicInfo(staging) ?: error("Cannot parse staged ComicInfo")
            check(parsed.pageCount == pages && parsed.web?.trimEnd('/') == expectedUrl.trimEnd('/')) { "Metadata validation failed" }
            val sha = staging.sha1()
            // Never overwrite a different external XML or a prior valid committed XML.
            if (file.exists()) {
                // A valid metadata file already committed for this same gallery/page count is reused,
                // even when a fresh library serialization differs in bytes/formatting. Never overwrite it.
                val existing = readComicInfo(file)
                check(existing?.pageCount == pages && existing.web?.let { sameGalleryUrl(it, task) } == true) { "An unrelated XML already exists; refusing to overwrite it" }
                val existingSha = file.sha1()
                check(comicInfoOk(dir, task.copy(pages = pages, comicInfoSha1 = existingSha))) { "Existing metadata is not valid for this task" }
                check(task.pages == 0 || task.pages == pages) { "Prepared page count disagrees with the committed task" }
                return PreparedMetadata(pages, existingSha)
            } else {
                // Validate again before the atomic, exclusive publication of the XML.
                check(staging.sha1() == sha && readComicInfo(staging)?.let { it.pageCount == pages && sameGalleryUrl(it.web.orEmpty(), task) } == true) { "Staged XML changed before commit" }
                publishLocalExclusive(staging, file)
            }
            check(comicInfoOk(dir, task.copy(pages = pages, comicInfoSha1 = sha))) { "Metadata commit failed" }
            check(task.pages == 0 || task.pages == pages) { "Prepared page count disagrees with the committed task" }
            return PreparedMetadata(pages, sha)
        } finally {
            if (staging.exists()) staging.delete() // staging is exclusively this task's XML temp
        }
    }

    /** Intent is durable before a same-directory rename. Only the caller holding the task mutex may use it. */
    fun publishPending(dir: Path, pending: PendingPublish, task: NewDownloadTask): NewDownloadTask {
        val recorded = task.copy(pending = pending, error = null)
        save(dir, recorded)
        return recorded
    }

    /**
     * Recover an interrupted page or archive rename using the recorded complete-file digest.
     * A temporary file alone never commits a result. No unrelated file is removed here.
     */
    fun reconcilePending(dir: Path, task: NewDownloadTask): NewDownloadTask {
        val pending = task.pending ?: return task
        val target = dir / pending.targetName
        val metadata = target.metadataOrNull()
        val targetMatches = metadata != null && metadata.isRegularFile && metadata.size == pending.size && runCatching { target.sha1() }.getOrNull() == pending.sha1
        val cleared = task.copy(pending = null)
        if (targetMatches) {
            // The verified target and this task's staging alias were linked from the same open file.
            // The durable digest proves content; the recorded identifier limits removal to our alias.
            unlinkPendingAlias(dir, pending)
            if (pending.isArchive) {
                val archiveName = "${task.gid}.cbz"
                require(task.archiveRequested && pending.targetName == archiveName && task.phase == Phase.PACKING) { "Unexpected archive publication" }
                val published = cleared.copy(phase = Phase.RELEASING, archivePublished = true, ownArchive = true, archiveSize = pending.size, archiveSha1 = pending.sha1)
                save(dir, published)
                return published
            }
            val extension = pending.targetName.substringAfterLast('.', "")
            val index = (0 until task.pages).firstOrNull { pageName(it, extension) == pending.targetName } ?: error("Pending page has invalid target")
            require(task.phase == Phase.IMAGES && task.committed[index] == null) { "Unexpected pending page state" }
            val pages = LinkedHashMap(task.committed).apply { put(index, PageFileInfo(pending.targetName, extension, pending.size, pending.sha1)) }
            val recovered = cleared.copy(committed = pages)
            save(dir, recovered)
            return recovered
        }
        // Either the link did not occur, or the destination is foreign. Only a staging alias whose
        // recorded inode still matches is removed; a foreign or replaced target is never touched.
        unlinkPendingAlias(dir, pending)
        if (!pending.isArchive) logcat(TAG) { "Unconfirmed page publication kept for recovery: ${pending.targetName}" }
        save(dir, cleared.copy(error = null))
        return cleared
    }

    private fun pageIndexOfTarget(targetName: String, task: NewDownloadTask): Int =
        (0 until task.pages).firstOrNull { i -> COMMITTED_EXTENSIONS.any { pageName(i, it) == targetName } } ?: error("Pending page has invalid target")

    /** Recheck actual file sizes and contents. Returned pages are only those committed and intact. */
    fun verifiedPages(dir: Path, task: NewDownloadTask): Map<Int, PageFileInfo> = buildMap {
        for ((index, page) in task.committed) {
            val file = dir / page.name
            val metadata = file.metadataOrNull()
            if (metadata?.isRegularFile == true && metadata.size == page.size && runCatching { file.sha1() }.getOrNull() == page.sha1) {
                put(index, page)
            }
        }
    }

    /** A published archive belongs to this task only after its complete digest is checked. */
    fun archiveMatches(file: Path, expectedSize: Long, expectedSha1: String?): Boolean {
        val m = file.metadataOrNull()
        return expectedSha1 != null && expectedSize > 0 && m?.isRegularFile == true && m.size == expectedSize &&
            runCatching { file.sha1() }.getOrNull() == expectedSha1
    }

    /** Verify committed inputs immediately before building. Never use a missing page or altered XML. */
    fun verifiedPackInputs(dir: Path, task: NewDownloadTask): Map<String, PageFileInfo> {
        require(task.archiveRequested && task.pages > 0 && task.committed.size == task.pages && comicInfoOk(dir, task)) { "Pack inputs are incomplete" }
        val pages = verifiedPages(dir, task)
        require(pages.size == task.pages) { "Committed source pages changed or are missing" }
        val xmlSha = requireNotNull(task.comicInfoSha1)
        return buildMap {
            for ((i, p) in pages) {
                require(p.name == pageName(i, p.extension)) { "Unexpected source page name" }
                put(p.name, p)
            }
            put(COMIC_INFO_FILE, PageFileInfo(COMIC_INFO_FILE, "xml", (dir / COMIC_INFO_FILE).metadataOrNull()?.size ?: error("XML disappeared"), xmlSha))
        }
    }

    fun ownsPublished(dir: Path, task: NewDownloadTask): Boolean =
        task.archivePublished && task.ownArchive && task.archiveRequested && archiveMatches(dir / "${task.gid}.cbz", task.archiveSize, task.archiveSha1)

    fun archivePublishedByTask(dir: Path, task: NewDownloadTask): Boolean =
        task.archivePublished && task.ownArchive && task.archiveRequested && task.committed.size == task.pages &&
            task.committed.isNotEmpty() && task.comicInfoSha1 != null && ownsPublished(dir, task)

    fun isArchiveReleasePending(dir: Path, task: NewDownloadTask): Boolean {
        if (task.phase == Phase.RELEASING) return true
        if (task.phase != Phase.COMPLETE || !task.archivePublished) return false
        return task.pending != null || (dir / COMIC_INFO_FILE).exists() || task.committed.any { (dir / it.value.name).exists() }
    }

    fun archiveReleaseCompleted(dir: Path, task: NewDownloadTask): Boolean =
        task.phase == Phase.COMPLETE && task.archivePublished && task.ownArchive && task.archiveRequested &&
            !(dir / COMIC_INFO_FILE).exists() && task.committed.none { (dir / it.value.name).exists() } &&
            archiveMatches(dir / "${task.gid}.cbz", task.archiveSize, task.archiveSha1)

    /** Only deterministic names generated by the bounded writer for this task. */
    fun archiveTemporaryName(gid: Long, attempt: String): String = ".ehviewer-task.$gid.$attempt.cbz.tmp"
    const val PENDING_MARKER = ".ehviewer-task-pending"

    private val taskUuid = Regex("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    private val pageTempBase = Regex("^\\d{8}\\.(?:jpg|jpeg|png|gif|webp|bmp|ico|wbmp)$")
    private fun markerTag(gid: Long): String = "new-task-1:gid=$gid"
    private fun isTaskUuid(value: String): Boolean = taskUuid.matches(value)

    /** Strict names emitted by this task's exclusive staging operations; never a generic *.tmp cleanup. */
    private fun isOwnTaskTemporaryName(gid: Long, name: String): Boolean {
        val pendingPrefix = "$PENDING_MARKER."
        if (name.startsWith(pendingPrefix)) {
            val suffix = name.removePrefix(pendingPrefix)
            return suffix.endsWith(".tmp") && isTaskUuid(suffix.dropLast(4))
        }
        val xmlPrefix = ".ehviewer-task-XML."
        if (name.startsWith(xmlPrefix)) {
            val suffix = name.removePrefix(xmlPrefix)
            return suffix.endsWith(".tmp") && isTaskUuid(suffix.dropLast(4))
        }
        if (isOwnReleasePinName(gid, name)) return true
        val manifestPrefix = "$FILE_NAME."
        if (!name.startsWith(manifestPrefix)) return false
        val rest = name.removePrefix(manifestPrefix)
        if (rest.endsWith(".tmp") && isTaskUuid(rest.dropLast(4))) return true
        val archivePrefix = "$gid."
        if (rest.startsWith(archivePrefix) && rest.endsWith(".cbz.tmp")) {
            val suffix = rest.removePrefix(archivePrefix).dropLast(8)
            if (isTaskUuid(suffix)) return true
        }
        val separator = ".tmp."
        val split = rest.lastIndexOf(separator)
        if (split >= 0) {
            val base = rest.substring(0, split)
            val suffix = rest.substring(split + separator.length)
            if (isTaskUuid(suffix) && pageTempBase.matches(base)) return true
        }
        return false
    }

    /**
     * Delete only this successfully archived task's own hidden staging entries, exact marker and manifest.
     * Marker and manifest are last so any earlier deletion failure remains recorded for an idempotent retry.
     * The final CBZ, package XML, unrelated files and legacy cache/temp names are never candidates.
     */
    fun removeOwnTaskBookkeeping(dir: Path, task: NewDownloadTask) {
        require(task.phase == Phase.COMPLETE && task.archivePublished && task.ownArchive && archiveReleaseCompleted(dir, task)) { "Archive cleanup is not ready" }
        // Do not return early when the manifest has already disappeared: the exact task marker may still
        // prove ownership of this task's hidden staging entries, and their cleanup must be retryable.
        val names = dir.list().map { it.name }
        val manifest = dir / FILE_NAME
        val marker = dir / PENDING_MARKER
        if (!manifest.exists()) {
            val markerOwned = runCatching { marker.isFile && marker.read { readString() } == markerTag(task.gid) }.getOrDefault(false)
            if (!markerOwned) {
                val ownResiduals = names.filter { isOwnTaskTemporaryName(task.gid, it) }
                require(!marker.exists() && ownResiduals.isEmpty()) { "Task manifest is missing; task records or staging entries were retained for recovery" }
                return
            }
            // This is our exact marker. With no manifest left, it is the only remaining ownership proof.
            for (name in names) {
                if (!isOwnTaskTemporaryName(task.gid, name)) continue
                val file = dir / name
                val metadata = file.metadataOrNull() ?: continue
                require(metadata.isRegularFile) { "Unexpected directory or special file at our temporary name: $name" }
                file.delete()
                if (file.exists()) error("Could not remove this task's temporary file: $name")
            }
            marker.delete()
            if (marker.exists()) error("Could not remove this task's marker")
            return
        }
        require(manifest.isFile) { "Task manifest is not a regular file; task records were retained" }
        val loaded = load(dir) ?: error("Task manifest is unreadable or damaged; task records were retained")
        require(loaded.gid == task.gid && loaded.dirname == task.dirname && loaded.phase == Phase.COMPLETE && loaded.archivePublished && loaded.ownArchive) { "Refusing to remove another task's bookkeeping" }
        for (name in names) {
            if (!isOwnTaskTemporaryName(task.gid, name)) continue
            val file = dir / name
            val metadata = file.metadataOrNull() ?: continue
            require(metadata.isRegularFile) { "Unexpected directory or special file at our temporary name: $name" }
            file.delete()
            if (file.exists()) error("Could not remove this task's temporary file: $name")
        }
        if (marker.exists()) {
            val metadata = marker.metadataOrNull()
            require(metadata?.isRegularFile == true && marker.read { readString() } == markerTag(task.gid)) { "Refusing to remove an unrecognized task marker" }
            marker.delete()
            if (marker.exists()) error("Could not remove this task's marker")
        }
        val metadata = manifest.metadataOrNull()
        require(metadata?.isRegularFile == true) { "Task manifest changed before cleanup" }
        manifest.delete()
        if (manifest.exists()) error("Could not remove this task's manifest")
    }



    private const val TAG = "TaskStorage"
}