package com.maxrave.media3.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import androidx.core.app.ServiceCompat
import com.maxrave.common.MCP_BRIDGE_ENABLED_KEY
import com.maxrave.common.MCP_BRIDGE_TOKEN_KEY
import com.maxrave.common.MCP_BRIDGE_URL_KEY
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.PlayerEvent
import com.maxrave.logger.Logger
import com.maxrave.media3.R
import com.maxrave.media3.di.playFromSearch
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import org.koin.core.component.KoinComponent
import org.koin.core.component.inject
import java.util.concurrent.TimeUnit

object McpBridgeStatus {
    private val _state = MutableStateFlow("Disconnected")
    val state: StateFlow<String> = _state

    internal fun update(status: String) {
        _state.value = status
    }
}

/**
 * Maintains a persistent WebSocket connection to the user's Cloudflare Worker MCP relay so
 * voice commands sent to Gemini ("ask SimpMusic to play ...") start playback directly on this device.
 */
class McpBridgeService :
    Service(),
    KoinComponent {
    private val dataStoreManager: DataStoreManager by inject()
    private val mediaPlayerHandler: MediaPlayerHandler by inject()

    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var connectionJob: Job? = null
    private var activeWebSocket: WebSocket? = null

    private val okHttpClient by lazy {
        OkHttpClient
            .Builder()
            .pingInterval(25, TimeUnit.SECONDS)
            .build()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(
        intent: Intent?,
        flags: Int,
        startId: Int,
    ): Int {
        ensureNotificationChannel()
        startForegroundWithStatus("Connecting...")
        restartConnectionLoop()
        return START_STICKY
    }

    override fun onDestroy() {
        connectionJob?.cancel()
        activeWebSocket?.close(1000, "Service stopped")
        activeWebSocket = null
        McpBridgeStatus.update("Disconnected")
        serviceScope.cancel()
        super.onDestroy()
    }

    private fun restartConnectionLoop() {
        connectionJob?.cancel()
        activeWebSocket?.cancel()
        activeWebSocket = null

        connectionJob =
            serviceScope.launch {
                var backoffMs = 3_000L
                while (isActive) {
                    val enabled = dataStoreManager.getString(MCP_BRIDGE_ENABLED_KEY).firstOrNull() == DataStoreManager.TRUE
                    val rawUrl = dataStoreManager.getString(MCP_BRIDGE_URL_KEY).firstOrNull().orEmpty()
                    val token = dataStoreManager.getString(MCP_BRIDGE_TOKEN_KEY).firstOrNull().orEmpty().trim()
                    val wsUrl = buildWebSocketUrl(rawUrl)

                    if (!enabled || wsUrl == null || token.isBlank()) {
                        McpBridgeStatus.update("Disconnected")
                        stopSelf()
                        return@launch
                    }

                    updateStatus("Connecting...")
                    val closedSignal = CompletableDeferred<Boolean>()
                    val request =
                        Request
                            .Builder()
                            .url(wsUrl)
                            .addHeader("Authorization", "Bearer $token")
                            .build()

                    val socket =
                        okHttpClient.newWebSocket(
                            request,
                            object : WebSocketListener() {
                                override fun onOpen(
                                    webSocket: WebSocket,
                                    response: Response,
                                ) {
                                    backoffMs = 3_000L
                                    updateStatus("Connected")
                                    Logger.i(TAG, "Connected to MCP relay: $wsUrl")
                                }

                                override fun onMessage(
                                    webSocket: WebSocket,
                                    text: String,
                                ) {
                                    if (text == "pong") return
                                    handleCommand(webSocket, text)
                                }

                                override fun onClosing(
                                    webSocket: WebSocket,
                                    code: Int,
                                    reason: String,
                                ) {
                                    webSocket.close(1000, null)
                                    updateStatus("Disconnected ($code)")
                                    closedSignal.complete(false)
                                }

                                override fun onFailure(
                                    webSocket: WebSocket,
                                    t: Throwable,
                                    response: Response?,
                                ) {
                                    val code = response?.code
                                    val detail = if (code != null) "HTTP $code" else (t.message ?: "Network error")
                                    Logger.w(TAG, "MCP WebSocket failed: $detail")
                                    updateStatus("Reconnecting ($detail)")
                                    // Stop retrying immediately if token is rejected.
                                    closedSignal.complete(code == 401)
                                }
                            },
                        )
                    activeWebSocket = socket

                    val authRejected = closedSignal.await()
                    activeWebSocket = null
                    if (authRejected) {
                        updateStatus("Invalid pairing key (401)")
                        dataStoreManager.putString(MCP_BRIDGE_ENABLED_KEY, DataStoreManager.FALSE)
                        stopSelf()
                        return@launch
                    }

                    delay(backoffMs)
                    backoffMs = (backoffMs * 2).coerceAtMost(25_000L)
                }
            }
    }

    private fun handleCommand(
        webSocket: WebSocket,
        rawText: String,
    ) {
        serviceScope.launch(Dispatchers.Main) {
            var cmdId = ""
            try {
                val obj = JSONObject(rawText)
                cmdId = obj.optString("id", "")
                val action = obj.optString("action", "")
                val query = obj.optString("query", "").trim()
                Logger.i(TAG, "MCP command: action=$action query=$query")

                val (ok, msg) =
                    when (action) {
                        "play" -> {
                            if (query.isEmpty()) {
                                false to "Missing song query."
                            } else {
                                playFromSearch(applicationContext, query, null)
                                true to "Playing \"$query\" on SimpMusic."
                            }
                        }

                        "pause" -> {
                            if (mediaPlayerHandler.controlState.value.isPlaying) {
                                mediaPlayerHandler.onPlayerEvent(PlayerEvent.PlayPause)
                            }
                            true to "Paused SimpMusic."
                        }

                        "resume" -> {
                            if (mediaPlayerHandler.player.mediaItemCount > 0) {
                                if (!mediaPlayerHandler.controlState.value.isPlaying) {
                                    mediaPlayerHandler.onPlayerEvent(PlayerEvent.PlayPause)
                                }
                                true to "Resumed SimpMusic."
                            } else {
                                val restored = mediaPlayerHandler.restoreQueueAndPlay()
                                restored to if (restored) "Resumed saved queue." else "Nothing in queue to resume."
                            }
                        }

                        "next" -> {
                            mediaPlayerHandler.onPlayerEvent(PlayerEvent.Next)
                            true to "Skipped to next track."
                        }

                        "previous" -> {
                            mediaPlayerHandler.onPlayerEvent(PlayerEvent.Previous)
                            true to "Went to previous track."
                        }

                        else -> {
                            false to "Unknown command: $action"
                        }
                    }

                if (cmdId.isNotEmpty()) {
                    val ack =
                        JSONObject()
                            .put("id", cmdId)
                            .put("ok", ok)
                            .put("message", msg)
                            .toString()
                    webSocket.send(ack)
                }
            } catch (e: Exception) {
                Logger.e(TAG, "Failed to handle MCP command: ${e.message}")
                if (cmdId.isNotEmpty()) {
                    val ack =
                        JSONObject()
                            .put("id", cmdId)
                            .put("ok", false)
                            .put("message", "Error on device: ${e.message}")
                            .toString()
                    webSocket.send(ack)
                }
            }
        }
    }

    private fun updateStatus(status: String) {
        McpBridgeStatus.update(status)
        val mgr = getSystemService(NotificationManager::class.java)
        mgr?.notify(NOTIFICATION_ID, buildNotification(status))
    }

    private fun startForegroundWithStatus(status: String) {
        McpBridgeStatus.update(status)
        val fgType =
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC
            } else {
                0
            }
        ServiceCompat.startForeground(this, NOTIFICATION_ID, buildNotification(status), fgType)
    }

    private fun ensureNotificationChannel() {
        val mgr = getSystemService(NotificationManager::class.java) ?: return
        if (mgr.getNotificationChannel(CHANNEL_ID) == null) {
            val channel =
                NotificationChannel(
                    CHANNEL_ID,
                    "Gemini MCP Bridge",
                    NotificationManager.IMPORTANCE_LOW,
                ).apply {
                    description = "Keeps SimpMusic connected to your Gemini MCP server."
                    setShowBadge(false)
                }
            mgr.createNotificationChannel(channel)
        }
    }

    private fun buildNotification(status: String): Notification {
        val launchIntent = packageManager.getLaunchIntentForPackage(packageName)
        val contentIntent =
            launchIntent?.let {
                PendingIntent.getActivity(this, 0, it, PendingIntent.FLAG_IMMUTABLE)
            }
        return NotificationCompat
            .Builder(this, CHANNEL_ID)
            .setSmallIcon(R.drawable.mono)
            .setContentTitle("SimpMusic Gemini MCP")
            .setContentText(status)
            .setOngoing(true)
            .setSilent(true)
            .setContentIntent(contentIntent)
            .build()
    }

    companion object {
        private const val TAG = "McpBridgeService"
        private const val CHANNEL_ID = "simpmusic_mcp_bridge"
        private const val NOTIFICATION_ID = 201

        fun buildWebSocketUrl(rawUrl: String): String? {
            var cleaned = rawUrl.trim().trimEnd('/')
            if (cleaned.isEmpty()) return null
            if (cleaned.endsWith("/mcp", ignoreCase = true)) {
                cleaned = cleaned.dropLast(4).trimEnd('/')
            } else if (cleaned.endsWith("/ws", ignoreCase = true)) {
                cleaned = cleaned.dropLast(3).trimEnd('/')
            }
            val withScheme =
                when {
                    cleaned.startsWith("https://", ignoreCase = true) -> "wss://${cleaned.substring(8)}"
                    cleaned.startsWith("http://", ignoreCase = true) -> "ws://${cleaned.substring(7)}"
                    cleaned.startsWith("wss://", ignoreCase = true) ||
                        cleaned.startsWith("ws://", ignoreCase = true) -> cleaned
                    else -> "wss://$cleaned"
                }
            return "$withScheme/ws"
        }
    }
}
