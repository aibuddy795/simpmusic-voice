package com.maxrave.simpmusic.expect

import kotlinx.coroutines.flow.StateFlow

expect fun syncMcpBridge(enabled: Boolean)

expect fun mcpBridgeStatusFlow(): StateFlow<String>
