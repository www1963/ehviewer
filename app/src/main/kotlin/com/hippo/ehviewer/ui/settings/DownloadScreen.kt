package com.hippo.ehviewer.ui.settings

import android.Manifest
import android.content.ActivityNotFoundException
import android.content.Context
import android.content.Intent.FLAG_GRANT_READ_URI_PERMISSION
import android.content.Intent.FLAG_GRANT_WRITE_URI_PERMISSION
import android.os.Environment
import android.provider.DocumentsContract
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.AnimatedVisibilityScope
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.input.nestedscroll.nestedScroll
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.unit.dp
import arrow.fx.coroutines.parMap
import arrow.fx.coroutines.parMapNotNull
import com.ehviewer.core.database.model.DownloadInfo
import com.ehviewer.core.files.delete
import com.ehviewer.core.files.find
import com.ehviewer.core.files.isDirectory
import com.ehviewer.core.files.list
import com.ehviewer.core.files.metadataOrNull
import com.ehviewer.core.files.mkdirs
import com.ehviewer.core.files.toOkioPath
import com.ehviewer.core.files.toUri
import com.ehviewer.core.i18n.R
import com.ehviewer.core.model.BaseGalleryInfo
import com.ehviewer.core.model.GalleryInfo
import com.ehviewer.core.util.isAtLeastQ
import com.ehviewer.core.util.launch
import com.ehviewer.core.util.launchIO
import com.ehviewer.core.util.logcat
import com.hippo.ehviewer.EhDB
import com.hippo.ehviewer.Settings
import com.hippo.ehviewer.asMutableState
import com.hippo.ehviewer.client.EhEngine.fillGalleryListByApi
import com.hippo.ehviewer.client.EhUrl
import com.hippo.ehviewer.client.parser.GalleryDetailUrlParser
import com.hippo.ehviewer.client.parser.ParserUtils
import com.hippo.ehviewer.download.DownloadManager
import com.hippo.ehviewer.download.downloadDir
import com.hippo.ehviewer.download.downloadLocation
import com.hippo.ehviewer.spider.COMIC_INFO_FILE
import com.hippo.ehviewer.spider.DownloadPacker
import com.hippo.ehviewer.spider.MIN_SPEED_LEVEL
import com.hippo.ehviewer.spider.SpiderDen
import com.hippo.ehviewer.spider.SpiderQueen.Companion.SPIDER_INFO_FILENAME
import com.hippo.ehviewer.spider.readComicInfo
import com.hippo.ehviewer.spider.readCompatFromPath
import com.hippo.ehviewer.spider.speedLevelToSpeed
import com.hippo.ehviewer.ui.Screen
import com.hippo.ehviewer.ui.keepNoMediaFileStatus
import com.hippo.ehviewer.ui.main.NavigationIcon
import com.hippo.ehviewer.ui.tools.LocalGlobalDialogState
import com.hippo.ehviewer.ui.tools.awaitConfirmationOrCancel
import com.hippo.ehviewer.ui.tools.observed
import com.hippo.ehviewer.util.AppConfig
import com.hippo.ehviewer.util.DeterminateProgressDialog
import com.hippo.ehviewer.util.displayPath
import com.hippo.ehviewer.util.displayString
import com.hippo.ehviewer.util.requestPermission
import com.ramcosta.composedestinations.annotation.Destination
import com.ramcosta.composedestinations.annotation.RootGraph
import com.ramcosta.composedestinations.navigation.DestinationsNavigator
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import moe.tarsin.coroutines.runSuspendCatching
import moe.tarsin.snackbar
import moe.tarsin.string
import okio.Path
import okio.Path.Companion.toOkioPath
import splitties.init.appCtx

private const val URI_FLAGS = FLAG_GRANT_READ_URI_PERMISSION or FLAG_GRANT_WRITE_URI_PERMISSION

@Destination<RootGraph>
@Composable
fun AnimatedVisibilityScope.DownloadScreen(navigator: DestinationsNavigator) = Screen(navigator) {
    val scrollBehavior = TopAppBarDefaults.pinnedScrollBehavior()
    fun launchSnackbar(message: String) = launch { snackbar(message) }
    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text(text = stringResource(id = R.string.settings_download)) },
                navigationIcon = { NavigationIcon() },
                scrollBehavior = scrollBehavior,
            )
        },
    ) { paddingValues ->
        Column(modifier = Modifier.nestedScroll(scrollBehavior.nestedScrollConnection).verticalScroll(rememberScrollState()).padding(paddingValues)) {
            var downloadLocationState by ::downloadLocation.observed
            val cannotGetDownloadLocation = stringResource(id = R.string.settings_download_cant_get_download_location)
            val selectDownloadDirLauncher = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { treeUri ->
                treeUri?.run {
                    launchIO {
                        contextOf<Context>().contentResolver.runCatching {
                            persistedUriPermissions.forEach {
                                releasePersistableUriPermission(it.uri, URI_FLAGS)
                            }
                            takePersistableUriPermission(treeUri, URI_FLAGS)
                            val path = DocumentsContract.buildDocumentUriUsingTree(treeUri, DocumentsContract.getTreeDocumentId(treeUri)).toOkioPath()
                            check(path.isDirectory) { "$path is not a directory" }
                            keepNoMediaFileStatus(path) // Check if the directory is writable
                            downloadLocationState = path
                        }.onFailure {
                            logcat(it)
                            launchSnackbar(cannotGetDownloadLocation)
                        }
                    }
                }
            }
            Preference(
                title = stringResource(id = R.string.settings_download_download_location),
                summary = downloadLocationState.toUri().displayPath,
            ) {
                launchIO {
                    val defaultDownloadDir = AppConfig.defaultDownloadDir
                    if (defaultDownloadDir?.delete() == false) {
                        val path = defaultDownloadDir.toOkioPath()
                        awaitConfirmationOrCancel(
                            confirmText = R.string.pick_new_download_location,
                            dismissText = if (downloadLocationState != path) {
                                R.string.reset_download_location
                            } else {
                                android.R.string.cancel
                            },
                            title = R.string.waring,
                            onCancelButtonClick = {
                                if (downloadLocationState != path) {
                                    contextOf<Context>().contentResolver.run {
                                        persistedUriPermissions.forEach {
                                            releasePersistableUriPermission(it.uri, URI_FLAGS)
                                        }
                                    }
                                    downloadLocationState = path
                                }
                            },
                        ) {
                            Text(stringResource(id = R.string.default_download_dir_not_empty))
                        }
                    }
                    try {
                        selectDownloadDirLauncher.launch(null)
                    } catch (_: ActivityNotFoundException) {
                        // Best effort for devices without DocumentsUI
                        if (!isAtLeastQ && requestPermission(Manifest.permission.WRITE_EXTERNAL_STORAGE)) {
                            runCatching {
                                val path = Environment.getExternalStorageDirectory().toOkioPath() / AppConfig.APP_DIRNAME
                                path.mkdirs()
                                check(path.isDirectory) { "$path is not a directory" }
                                keepNoMediaFileStatus(path) // Check if the directory is writable
                                downloadLocationState = path
                                return@launchIO
                            }.onFailure {
                                logcat(it)
                            }
                        }
                        launchSnackbar(cannotGetDownloadLocation)
                    }
                }
            }
            val mediaScan = Settings.mediaScan.asMutableState()
            SwitchPreference(
                title = stringResource(id = R.string.settings_download_media_scan),
                summary = if (mediaScan.value) stringResource(id = R.string.settings_download_media_scan_summary_on) else stringResource(id = R.string.settings_download_media_scan_summary_off),
                state = mediaScan,
            )
            val multiThreadDownload = Settings.multiThreadDownload.asMutableState()
            SimpleMenuPreferenceInt(
                title = stringResource(id = R.string.settings_download_concurrency),
                summary = stringResource(id = R.string.settings_download_concurrency_summary, multiThreadDownload.value),
                entry = com.hippo.ehviewer.R.array.multi_thread_download_entries,
                entryValueRes = com.hippo.ehviewer.R.array.multi_thread_download_entry_values,
                state = multiThreadDownload,
            )
            val downloadDelay = Settings.downloadDelay.asMutableState()
            SimpleMenuPreferenceInt(
                title = stringResource(id = R.string.settings_download_download_delay),
                summary = stringResource(id = R.string.settings_download_download_delay_summary, downloadDelay.value),
                entry = com.hippo.ehviewer.R.array.download_delay_entries,
                entryValueRes = com.hippo.ehviewer.R.array.download_delay_entry_values,
                state = downloadDelay,
            )
            IntSliderPreference(
                maxValue = 10,
                minValue = MIN_SPEED_LEVEL,
                title = stringResource(id = R.string.settings_download_timeout_speed),
                pref = Settings.timeoutSpeed,
                display = ::speedLevelToSpeed,
            )
            val preloadImage = Settings.preloadImage.asMutableState()
            SimpleMenuPreferenceInt(
                title = stringResource(id = R.string.settings_download_preload_image),
                summary = stringResource(id = R.string.settings_download_preload_image_summary, preloadImage.value),
                entry = com.hippo.ehviewer.R.array.preload_image_entries,
                entryValueRes = com.hippo.ehviewer.R.array.preload_image_entry_values,
                state = preloadImage,
            )
            SwitchPreference(
                title = stringResource(id = R.string.settings_download_download_origin_image),
                summary = stringResource(id = R.string.settings_download_download_origin_image_summary),
                state = Settings.downloadOriginImage.asMutableState(),
            )
            SwitchPreference(
                title = stringResource(id = R.string.settings_download_save_as_cbz),
                state = Settings.saveAsCbz.asMutableState(),
            )
            SwitchPreference(
                title = stringResource(id = R.string.settings_download_archive_metadata),
                summary = stringResource(id = R.string.settings_download_archive_metadata_summary),
                state = Settings.archiveMetadata.asMutableState(),
            )
            WorkPreference(
                title = stringResource(id = R.string.settings_download_reload_metadata),
                summary = stringResource(id = R.string.settings_download_reload_metadata_summary),
            ) {
                fun DownloadInfo.isStable(): Boolean {
                    val downloadTime = downloadDir?.resolve(COMIC_INFO_FILE)?.metadataOrNull()?.lastModifiedAtMillis ?: return false
                    val postedTime = posted?.let { ParserUtils.parseDate(it) } ?: return false
                    // stable 30 days after posted
                    val stableTime = postedTime + 30L * 24L * 60L * 60L * 1000L
                    return downloadTime > stableTime
                }

                runSuspendCatching {
                    DownloadManager.downloadInfoList.parMapNotNull {
                        if (it.state == DownloadInfo.STATE_FINISH && !it.isStable()) it else null
                    }.apply {
                        fillGalleryListByApi(this, EhUrl.referer)
                        val toUpdate = parMap { di ->
                            di.galleryInfo.also { SpiderDen(it, di.dirname!!).writeComicInfo(false) }
                        }
                        EhDB.updateGalleryInfo(toUpdate)
                        launchSnackbar(string(R.string.settings_download_reload_metadata_successfully, toUpdate.size))
                    }
                }.onFailure {
                    launchSnackbar(string(R.string.settings_download_reload_metadata_failed, it.displayString()))
                }
            }
            val restoreFailed = stringResource(id = R.string.settings_download_restore_failed)
            WorkPreference(
                title = stringResource(id = R.string.settings_download_restore_download_items),
                summary = stringResource(id = R.string.settings_download_restore_download_items_summary),
            ) {
                var restoreDirCount = 0
                suspend fun getRestoreItem(file: Path): RestoreItem? {
                    if (!file.isDirectory) return null
                    return runSuspendCatching {
                        val (gid, token) = file.find(SPIDER_INFO_FILENAME)?.let {
                            readCompatFromPath(it)?.run {
                                GalleryDetailUrlParser.Result(gid, token)
                            }
                        } ?: file.find(COMIC_INFO_FILE)?.let {
                            readComicInfo(it)?.run {
                                GalleryDetailUrlParser.parse(web)
                            }
                        } ?: return null
                        val dirname = file.name
                        if (DownloadManager.containDownloadInfo(gid)) {
                            // Restore download dir to avoid redownload
                            val dbdirname = EhDB.getDownloadDirname(gid)
                            if (null == dbdirname || dirname != dbdirname) {
                                EhDB.putDownloadDirname(gid, dirname)
                                restoreDirCount++
                            }
                            return null
                        }
                        RestoreItem(dirname, gid, token)
                    }.onFailure {
                        logcat(it)
                    }.getOrNull()
                }
                runSuspendCatching {
                    val result = downloadLocation.list().parMapNotNull { getRestoreItem(it) }.also {
                        fillGalleryListByApi(it, EhUrl.referer)
                    }
                    if (result.isEmpty()) {
                        launchSnackbar(RESTORE_COUNT_MSG(restoreDirCount))
                    } else {
                        val count = result.parMap {
                            if (it.pages != 0) {
                                EhDB.putDownloadDirname(it.gid, it.dirname)
                                DownloadManager.restoreDownload(it.galleryInfo, it.dirname)
                                SpiderDen(it.galleryInfo, it.dirname).writeComicInfo(false)
                            }
                        }.size
                        launchSnackbar(RESTORE_COUNT_MSG(count + restoreDirCount))
                    }
                }.onFailure {
                    logcat(it)
                    launchSnackbar(restoreFailed)
                }
            }
            PackUncompressedPreference(launchSnackbar = ::launchSnackbar)
            WorkPreference(
                title = stringResource(id = R.string.settings_download_clean_redundancy),
                summary = stringResource(id = R.string.settings_download_clean_redundancy_summary),
            ) {
                fun isRedundant(file: Path): Boolean {
                    if (!file.isDirectory) return false
                    val name = file.name
                    val gid = name.substringBefore('-').toLongOrNull() ?: return false
                    return name != DownloadManager.getDownloadInfo(gid)?.dirname
                }
                val list = downloadLocation.list().filter(::isRedundant)
                if (list.isNotEmpty()) {
                    awaitConfirmationOrCancel(
                        confirmText = R.string.delete,
                        title = R.string.settings_download_clean_redundancy,
                    ) {
                        LazyColumn {
                            items(list) {
                                Text(it.name, modifier = Modifier.padding(vertical = 8.dp))
                            }
                        }
                    }
                }
                val cnt = list.count { runCatching { it.delete() }.getOrNull() != null }
                launchSnackbar(FINAL_CLEAR_REDUNDANCY_MSG(cnt))
            }
        }
    }
}

private class RestoreItem(
    val dirname: String,
    gid: Long,
    token: String,
    val galleryInfo: BaseGalleryInfo = BaseGalleryInfo(gid, token),
) : GalleryInfo by galleryInfo
private val RESTORE_NOT_FOUND = appCtx.getString(R.string.settings_download_restore_not_found)
private val RESTORE_COUNT_MSG = { cnt: Int -> if (cnt == 0) RESTORE_NOT_FOUND else appCtx.getString(R.string.settings_download_restore_successfully, cnt) }
private val NO_REDUNDANCY = appCtx.getString(R.string.settings_download_clean_redundancy_no_redundancy)
private val CLEAR_REDUNDANCY_DONE = { cnt: Int -> appCtx.getString(R.string.settings_download_clean_redundancy_done, cnt) }
private val FINAL_CLEAR_REDUNDANCY_MSG = { cnt: Int -> if (cnt == 0) NO_REDUNDANCY else CLEAR_REDUNDANCY_DONE(cnt) }

/**
 * Entry point for the batch CBZ conversion. Unlike [WorkPreference] this owns its dialog so the
 * operation can report a determinate progress bar and be stopped at an item boundary.
 */
@Composable
private fun PackUncompressedPreference(launchSnackbar: (String) -> Unit) {
    // Captured here because the work runs on an IO scope that has no CompositionLocal access.
    val dialogState = LocalGlobalDialogState.current
    val scope = rememberCoroutineScope { Dispatchers.IO }
    // Snapshot-backed so the dialog and the worker coroutine can share it safely.
    var running by remember { mutableStateOf(false) }
    var done by remember { mutableIntStateOf(0) }
    var total by remember { mutableIntStateOf(0) }
    var currentName by remember { mutableStateOf("") }
    var scanning by remember { mutableStateOf(false) }
    val cancelled = remember { AtomicBoolean(false) }

    if (running || scanning) {
        DeterminateProgressDialog(
            current = done,
            total = total,
            message = currentName,
            // Scanning cannot be stopped mid-flight, so only the packing phase offers a stop button.
            onCancel = if (running) ({ cancelled.set(true) }) else null,
        )
    }

    Preference(
        title = stringResource(id = R.string.settings_download_pack_uncompressed),
        summary = stringResource(id = R.string.settings_download_pack_uncompressed_summary),
    ) {
        if (running || scanning) return@Preference
        scope.launch {
            runSuspendCatching {
                // Scanning walks thousands of directories and can take minutes; report progress so
                // the dialog never looks frozen.
                scanning = true
                // scan() calls this from several coroutines, so mutate ordinary atomics here and
                // let the UI poll them; touching Compose state concurrently would be unsafe.
                val scannedCount = AtomicInteger(0)
                val candidateCount = AtomicInteger(0)
                val poller = launch {
                    while (isActive) {
                        done = scannedCount.get()
                        total = candidateCount.get()
                        delay(200)
                    }
                }
                val items = try {
                    DownloadPacker.scan { scanned, candidates ->
                        scannedCount.set(scanned)
                        candidateCount.set(candidates)
                    }
                } finally {
                    poller.cancel()
                    scanning = false
                }
                done = 0
                currentName = ""
                if (items.isEmpty()) {
                    total = 0
                    launchSnackbar(appCtx.getString(R.string.settings_download_pack_uncompressed_no_items))
                    return@runSuspendCatching
                }
                total = items.size
                with(dialogState) {
                    awaitConfirmationOrCancel(title = R.string.settings_download_pack_uncompressed) {
                        Text(
                            text = appCtx.getString(R.string.settings_download_pack_uncompressed_confirm, items.size),
                            modifier = Modifier.padding(vertical = 8.dp),
                        )
                    }
                }

                cancelled.set(false)
                running = true
                val packed = try {
                    DownloadPacker.packAll(items, cancelled) { index, name ->
                        done = index
                        currentName = name
                    }
                } finally {
                    running = false
                }
                total = items.size
                launchSnackbar(
                    if (cancelled.get()) {
                        appCtx.getString(R.string.settings_download_pack_uncompressed_cancelled, packed, items.size)
                    } else {
                        appCtx.getString(R.string.settings_download_pack_uncompressed_done, packed, items.size - packed, 0)
                    },
                )
            }.onFailure { logcat(it) }
        }
    }
}
