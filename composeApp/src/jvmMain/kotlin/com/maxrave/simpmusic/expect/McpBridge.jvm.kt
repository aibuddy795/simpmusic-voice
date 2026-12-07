package com.maxrave.simpmusic.expect

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow

private val desktopMcpStatus = MutableStateFlow("Unsupported")

actual fun syncMcpBridge(enabled: Boolean) {
    // Android only
}

actual fun mcpBridgeStatusFlow(): StateFlow<String> = desktopMcpStatus
