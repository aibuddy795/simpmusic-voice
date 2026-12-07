package com.maxrave.simpmusic.expect

import android.content.Context
import com.maxrave.media3.di.syncMcpBridgeService
import com.maxrave.media3.service.McpBridgeStatus
import kotlinx.coroutines.flow.StateFlow
import org.koin.mp.KoinPlatform.getKoin

actual fun syncMcpBridge(enabled: Boolean) {
    val context: Context = getKoin().get()
    syncMcpBridgeService(context, enabled)
}

actual fun mcpBridgeStatusFlow(): StateFlow<String> = McpBridgeStatus.state
