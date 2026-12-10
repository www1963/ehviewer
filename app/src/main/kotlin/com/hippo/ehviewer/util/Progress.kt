package com.hippo.ehviewer.util

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.material3.AlertDialogDefaults
import androidx.compose.material3.BasicAlertDialog
import androidx.compose.material3.CircularWavyProgressIndicator
import androidx.compose.material3.LinearWavyProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.window.DialogProperties
import com.ehviewer.core.i18n.R
import com.hippo.ehviewer.ui.tools.DialogState
import kotlin.coroutines.intrinsics.COROUTINE_SUSPENDED
import kotlin.coroutines.intrinsics.startCoroutineUninterceptedOrReturn
import kotlin.coroutines.intrinsics.suspendCoroutineUninterceptedOrReturn

@Composable
fun ProgressDialog() {
    BasicAlertDialog(
        onDismissRequest = { },
        properties = DialogProperties(dismissOnBackPress = false, dismissOnClickOutside = false),
    ) {
        Surface(
            modifier = Modifier.width(280.dp),
            shape = AlertDialogDefaults.shape,
            color = AlertDialogDefaults.containerColor,
            tonalElevation = AlertDialogDefaults.TonalElevation,
        ) {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.padding(18.dp),
            ) {
                CircularWavyProgressIndicator()
                Spacer(modifier = Modifier.size(18.dp))
                Text(text = stringResource(id = R.string.please_wait))
            }
        }
    }
}

context(state: DialogState)
suspend fun <R> bgWork(work: suspend () -> R) = state.mutex.mutate {
    try {
        suspendCoroutineUninterceptedOrReturn { cont ->
            work.startCoroutineUninterceptedOrReturn(cont).also { r ->
                if (r == COROUTINE_SUSPENDED) state.value = { ProgressDialog() }
            }
        }
    } finally {
        state.dismiss()
    }
}

/**
 * Determinate, cancellable progress dialog for batch operations.
 *
 * [progress] is read on every recomposition so the caller can back it with a `MutableState` written
 * from a background coroutine. Cancellation is cooperative: [onCancel] is expected to flip a flag
 * that the worker checks at a safe boundary, rather than cancelling the coroutine mid-write.
 */
@Composable
fun DeterminateProgressDialog(
    current: Int,
    total: Int,
    message: String,
    onCancel: (() -> Unit)? = null,
) {
    val fraction = if (total > 0) current.toFloat() / total else 0f
    BasicAlertDialog(
        onDismissRequest = { },
        properties = DialogProperties(dismissOnBackPress = false, dismissOnClickOutside = false),
    ) {
        Surface(
            modifier = Modifier.width(320.dp),
            shape = AlertDialogDefaults.shape,
            color = AlertDialogDefaults.containerColor,
            tonalElevation = AlertDialogDefaults.TonalElevation,
        ) {
            Column(modifier = Modifier.padding(20.dp)) {
                LinearWavyProgressIndicator(
                    progress = { fraction.coerceIn(0f, 1f) },
                    modifier = Modifier.fillMaxWidth(),
                )
                Spacer(modifier = Modifier.size(14.dp))
                Text(
                    text = stringResource(id = R.string.packing_progress, current, total),
                    style = MaterialTheme.typography.bodyMedium,
                )
                if (message.isNotEmpty()) {
                    Spacer(modifier = Modifier.size(6.dp))
                    Text(
                        text = message,
                        style = MaterialTheme.typography.bodySmall,
                        maxLines = 2,
                        overflow = TextOverflow.Ellipsis,
                    )
                }
                if (onCancel != null) {
                    Spacer(modifier = Modifier.size(12.dp))
                    Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.End) {
                        TextButton(onClick = onCancel) {
                            Text(text = stringResource(id = R.string.packing_cancel))
                        }
                    }
                }
            }
        }
    }
}
