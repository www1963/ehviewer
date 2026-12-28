package com.hippo.ehviewer.updater

import com.ehviewer.core.files.write
import com.hippo.ehviewer.BuildConfig
import com.hippo.ehviewer.EhApplication.Companion.ktorClient
import com.hippo.ehviewer.Settings
import com.hippo.ehviewer.client.executeAndParseAs
import com.hippo.ehviewer.spider.timeoutBySpeed
import com.hippo.ehviewer.util.copyTo
import io.ktor.client.request.HttpRequestBuilder
import io.ktor.client.request.accept
import io.ktor.client.request.prepareGet
import io.ktor.client.statement.bodyAsChannel
import io.ktor.http.ContentType
import io.ktor.utils.io.jvm.javaio.toInputStream
import java.util.zip.ZipInputStream
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days
import kotlin.time.Instant
import kotlinx.io.asSource
import moe.tarsin.coroutines.runSuspendCatching
import okio.Path
import tachiyomi.data.release.Artifacts
import tachiyomi.data.release.CommitComparison
import tachiyomi.data.release.Release
import tachiyomi.data.release.Repository
import tachiyomi.data.release.WorkflowRuns
import tachiyomi.data.release.downloadLink

const val API_URL = "https://codeberg.org/api/v1/repos/${BuildConfig.REPO_NAME}"
const val LATEST_RELEASE_URL = "$API_URL/releases/latest"

private const val CI_RELEASE_TAG = "ci-build"
private const val GITHUB_API = "https://api.github.com/repos/${BuildConfig.REPO_NAME}"

/** The repo is hosted on GitHub when the remote it was built from is github.com. */
private val isGitHub = BuildConfig.REPO_HOST == "github.com"

/** Matches `Commit: <sha>` (current CI body) and the older `Automated CI build from commit <sha>` wording. */
private val ciCommitRegex = Regex("""(?m)(?:Commit:|from commit)\s+([0-9a-f]{7,40})""")

object AppUpdater {
    suspend fun checkForUpdate(forceCheck: Boolean = false): EhRelease? {
        val now = Clock.System.now()
        val last = Instant.fromEpochSeconds(Settings.lastUpdateTime)
        val interval = Settings.updateIntervalDays.value
        if (forceCheck || interval != 0 && now > last + interval.days) {
            Settings.lastUpdateTime = now.epochSeconds
            if (Settings.useCIUpdateChannel.value) {
                val update = if (isGitHub) checkGitHubCiBuild() else checkForgejoCiBuild()
                if (update != null) return update
            } else {
                val curVersion = BuildConfig.RAW_VERSION_NAME
                val release = if (isGitHub) latestGitHubRelease() else statement(LATEST_RELEASE_URL).executeAndParseAs<Release>()
                val latestVersion = release.version
                val description = release.info
                val downloadUrl = release.getDownloadLink()
                if (latestVersion != curVersion) {
                    return EhRelease(latestVersion, description, downloadUrl)
                }
            }
        }
        return null
    }

    /**
     * Newest non-[CI_RELEASE_TAG] release. `/releases/latest` can hand back the CI build when nothing newer
     * exists, and its snapshot version would never match a release build, so filter the list explicitly.
     */
    private suspend fun latestGitHubRelease(): Release {
        val releases = statement("$GITHUB_API/releases").executeAndParseAs<List<Release>>()
        return releases.firstOrNull { it.version != CI_RELEASE_TAG }
            ?: error("No release found for ${BuildConfig.REPO_NAME}")
    }

    /**
     * The CI workflow republishes every build to a release tagged [CI_RELEASE_TAG], whose body carries
     * the commit it was built from. Newer commits mean a newer build; the APKs are plain release assets,
     * so no token is needed to download them.
     */
    private suspend fun checkGitHubCiBuild(): EhRelease? {
        val release = runSuspendCatching {
            statement("$GITHUB_API/releases/tags/$CI_RELEASE_TAG").executeAndParseAs<Release>()
        }.getOrNull() ?: return null
        val curSha = BuildConfig.COMMIT_SHA
        val shortSha = ciCommitRegex.find(release.info)?.groupValues?.get(1)?.take(7) ?: return null
        if (shortSha == curSha) return null
        val changelog = runSuspendCatching {
            val result = statement("$GITHUB_API/compare/$curSha...$shortSha").executeAndParseAs<CommitComparison>()
            result.commits.joinToString("\n") { commit ->
                "${commit.commit.message.takeWhile { it != '\n' }} (@${commit.commit.author.name})"
            }
        }.getOrElse { release.info }
        return EhRelease(shortSha, changelog, release.getDownloadLink())
    }

    private suspend fun checkForgejoCiBuild(): EhRelease? {
        val curSha = BuildConfig.COMMIT_SHA
        val branch = statement(API_URL).executeAndParseAs<Repository>().defaultBranch
        val run = statement("$API_URL/actions/runs?event=push&status=success&ref=refs/heads/$branch").executeAndParseAs<WorkflowRuns>().workflowRuns[0]
        val shortSha = run.headSha.take(7)
        if (shortSha != curSha) {
            val artifacts = statement("$API_URL/actions/runs/${run.id}/artifacts").executeAndParseAs<Artifacts>()
            val archiveUrl = artifacts.downloadLink
            val changelog = runSuspendCatching {
                val commitComparisonUrl = "$API_URL/compare/$curSha...$shortSha"
                val result = statement(commitComparisonUrl).executeAndParseAs<CommitComparison>()
                // TODO: Prettier format, Markdown?
                result.commits.joinToString("\n") { commit ->
                    "${commit.commit.message.takeWhile { it != '\n' }} (@${commit.commit.author.name})"
                }
            }.getOrDefault(run.title)
            return EhRelease(shortSha, changelog, archiveUrl)
        }
        return null
    }

    suspend fun downloadUpdate(url: String, path: Path) {
        val isZip = url.endsWith("zip")
        timeoutBySpeed(
            url,
            {
                statement(url) {
                    // https://docs.github.com/en/rest/releases/assets?apiVersion=2022-11-28#get-a-release-asset
                    if (!isZip) accept(ContentType.Application.OctetStream)
                    it()
                }
            },
            { _, _, _ -> },
            { response ->
                if (isZip) {
                    response.bodyAsChannel().toInputStream().use { stream ->
                        ZipInputStream(stream).use { zip ->
                            zip.nextEntry
                            path.write { transferFrom(zip.asSource()) }
                        }
                    }
                } else {
                    response.bodyAsChannel().copyTo(path)
                }
            },
        )
    }
}

suspend inline fun statement(
    url: String,
    builder: HttpRequestBuilder.() -> Unit = {},
) = ktorClient.prepareGet(url) {
    apply(builder)
}

data class EhRelease(
    val version: String,
    val changelog: String,
    val downloadLink: String,
)
