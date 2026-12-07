package com.nexus.controller.networking

import android.os.Build
import com.nexus.controller.controller.GamepadState
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.serialization.json.*
import okhttp3.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

enum class ConnectionStatus { DISCONNECTED, CONNECTING, PAIRING, CONNECTED, RECONNECTING, ERROR }

data class ConnectionTelemetry(
    val status: ConnectionStatus = ConnectionStatus.DISCONNECTED,
    val latencyMs: Double = 0.0,
    val actualRateHz: Int = 120,
    val message: String = "Not connected",
    val driverActiveOnHost: Boolean = false
)

class NexusWebSocketClient(
    private val scope: CoroutineScope,
    private val onConnectedHaptic: () -> Unit,
    private val onDisconnectedHaptic: () -> Unit
) {
    private val client = OkHttpClient.Builder()
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .pingInterval(5, TimeUnit.SECONDS)
        .build()

    private val json = Json { ignoreUnknownKeys = true }
    private val seq = AtomicLong(1)

    @Volatile private var ws: WebSocket? = null
    @Volatile private var sessionToken: String? = null
    private var lastTarget: PairingTarget? = null
    private var autoReconnectEnabled: Boolean = true
    private var reconnectJob: Job? = null
    private var heartbeatJob: Job? = null
    private var senderJob: Job? = null

    private val stateChannel = Channel<GamepadState>(Channel.CONFLATED)

    private val _telemetry = MutableStateFlow(ConnectionTelemetry())
    val telemetry: StateFlow<ConnectionTelemetry> = _telemetry

    fun connect(target: PairingTarget, batteryPercent: Int, isCharging: Boolean, autoReconnect: Boolean = true) {
        if (!PairingTarget.isPrivateLanIp(target.ip)) {
            _telemetry.value = ConnectionTelemetry(ConnectionStatus.ERROR, message = "Refused non-LAN IP: ${target.ip}")
            return
        }
        lastTarget = target
        autoReconnectEnabled = autoReconnect
        reconnectJob?.cancel()
        disconnectInternal(sendPacket = false)

        _telemetry.value = ConnectionTelemetry(ConnectionStatus.CONNECTING, message = "Connecting to ${target.ip}:${target.port}...")
        val req = Request.Builder().url("ws://${target.ip}:${target.port}/nexus/").build()
        ws = client.newWebSocket(req, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                _telemetry.value = ConnectionTelemetry(ConnectionStatus.PAIRING, message = "Authenticating PIN...")
                val pairReq = buildJsonObject {
                    put("v", 1); put("type", "pair_req"); put("seq", seq.getAndIncrement())
                    put("ts", System.currentTimeMillis())
                    putJsonObject("payload") {
                        put("pin", target.pin)
                        put("deviceName", "${Build.MANUFACTURER} ${Build.MODEL}")
                        put("androidVersion", "Android ${Build.VERSION.RELEASE}")
                        put("batteryPercent", batteryPercent)
                        put("isCharging", isCharging)
                    }
                }
                webSocket.send(pairReq.toString())
            }

            override fun onMessage(webSocket: WebSocket, text: String) = handleServerMessage(text)

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                sessionToken = null
                senderJob?.cancel()
                heartbeatJob?.cancel()
                onDisconnectedHaptic()
                _telemetry.value = ConnectionTelemetry(ConnectionStatus.ERROR, message = t.message ?: "Connection lost")
                scheduleReconnect(batteryPercent, isCharging)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                sessionToken = null
                senderJob?.cancel()
                heartbeatJob?.cancel()
                onDisconnectedHaptic()
                _telemetry.value = ConnectionTelemetry(ConnectionStatus.DISCONNECTED, message = "Disconnected")
            }
        })
    }

    private fun handleServerMessage(text: String) {
        val obj = runCatching { json.parseToJsonElement(text).jsonObject }.getOrNull() ?: return
        when (obj["type"]?.jsonPrimitive?.contentOrNull) {
            "pair_ack" -> {
                sessionToken = obj["sessionToken"]?.jsonPrimitive?.contentOrNull
                val driverActive = obj["payload"]?.jsonObject?.get("driverActive")?.jsonPrimitive?.booleanOrNull ?: false
                _telemetry.value = ConnectionTelemetry(
                    ConnectionStatus.CONNECTED,
                    message = if (driverActive) "Connected (Xbox 360 Virtual Driver)" else "Connected (Host Diagnostic Mode)",
                    driverActiveOnHost = driverActive
                )
                onConnectedHaptic()
                startSenderLoop()
                startHeartbeat()
            }
            "heartbeat_ack" -> {
                val sentTs = obj["ts"]?.jsonPrimitive?.longOrNull ?: return
                val rtt = (System.currentTimeMillis() - sentTs).coerceAtLeast(0)
                _telemetry.value = _telemetry.value.copy(latencyMs = rtt / 2.0)
            }
            "error" -> {
                val msg = obj["payload"]?.jsonObject?.get("message")?.jsonPrimitive?.contentOrNull ?: "Pairing rejected"
                _telemetry.value = ConnectionTelemetry(ConnectionStatus.ERROR, message = msg)
            }
        }
    }

    /**
     * Never blocks UI thread and NEVER drops button changes or stick/trigger releases.
     * Analog-only drags are coalesced at ~125Hz (8ms) so the latest position ALWAYS arrives.
     */
    fun sendGamepadState(state: GamepadState) {
        if (sessionToken == null || ws == null) return
        stateChannel.trySend(state)
    }

    private fun startSenderLoop() {
        senderJob?.cancel()
        senderJob = scope.launch(Dispatchers.IO) {
            var lastSent: GamepadState? = null
            var lastSendMs = 0L
            for (state in stateChannel) {
                val token = sessionToken ?: continue
                val socket = ws ?: continue
                val isCritical = lastSent == null ||
                    state.buttons != lastSent.buttons ||
                    (state.lx == 0f && lastSent.lx != 0f) ||
                    (state.ly == 0f && lastSent.ly != 0f) ||
                    (state.rx == 0f && lastSent.rx != 0f) ||
                    (state.ry == 0f && lastSent.ry != 0f) ||
                    (state.lt == 0f && lastSent.lt != 0f) ||
                    (state.rt == 0f && lastSent.rt != 0f)

                if (!isCritical) {
                    val elapsed = System.currentTimeMillis() - lastSendMs
                    if (elapsed < 8L) delay(8L - elapsed)
                }

                // Drain to the absolute newest state if another arrived during the short pace
                var latest = state
                while (true) {
                    val newer = stateChannel.tryReceive().getOrNull() ?: break
                    latest = newer
                }

                sendStateNow(socket, token, latest)
                lastSent = latest
                lastSendMs = System.currentTimeMillis()
            }
        }
    }

    private fun sendStateNow(socket: WebSocket, token: String, state: GamepadState) {
        val now = System.currentTimeMillis()
        val s = seq.getAndIncrement()
        val payload = "{\"v\":1,\"type\":\"input_state\",\"seq\":$s,\"ts\":$now,\"sessionToken\":\"$token\",\"payload\":{\"buttons\":${state.buttons},\"lx\":${state.lx.coerceIn(-1f, 1f)},\"ly\":${state.ly.coerceIn(-1f, 1f)},\"rx\":${state.rx.coerceIn(-1f, 1f)},\"ry\":${state.ry.coerceIn(-1f, 1f)},\"lt\":${state.lt.coerceIn(0f, 1f)},\"rt\":${state.rt.coerceIn(0f, 1f)}}}"
        socket.send(payload)
    }

    fun sendNeutralAndDisconnect() {
        val socket = ws
        val token = sessionToken
        if (socket != null && token != null) {
            sendStateNow(socket, token, GamepadState.NEUTRAL)
        }
        disconnectInternal(sendPacket = true)
    }

    private fun startHeartbeat() {
        heartbeatJob?.cancel()
        heartbeatJob = scope.launch(Dispatchers.IO) {
            while (isActive && sessionToken != null) {
                val token = sessionToken ?: break
                val hb = "{\"v\":1,\"type\":\"heartbeat\",\"seq\":${seq.getAndIncrement()},\"ts\":${System.currentTimeMillis()},\"sessionToken\":\"$token\",\"payload\":{}}"
                ws?.send(hb)
                delay(250)
            }
        }
    }

    private fun scheduleReconnect(battery: Int, charging: Boolean) {
        val t = lastTarget ?: return
        if (!autoReconnectEnabled) return
        reconnectJob?.cancel()
        reconnectJob = scope.launch {
            _telemetry.value = _telemetry.value.copy(status = ConnectionStatus.RECONNECTING, message = "Reconnecting to ${t.ip}...")
            delay(1500)
            connect(t, battery, charging, autoReconnect = true)
        }
    }

    private fun disconnectInternal(sendPacket: Boolean) {
        senderJob?.cancel()
        heartbeatJob?.cancel()
        if (sendPacket && sessionToken != null) {
            val token = sessionToken!!
            val bye = "{\"v\":1,\"type\":\"disconnect\",\"seq\":${seq.getAndIncrement()},\"ts\":${System.currentTimeMillis()},\"sessionToken\":\"$token\",\"payload\":{}}"
            ws?.send(bye)
        }
        ws?.close(1000, "Client closed")
        ws = null
        sessionToken = null
    }
}
