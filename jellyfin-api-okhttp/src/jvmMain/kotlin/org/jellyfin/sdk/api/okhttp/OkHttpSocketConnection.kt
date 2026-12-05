package org.jellyfin.sdk.api.okhttp

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import okhttp3.OkHttp
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.jellyfin.sdk.api.client.util.AuthorizationHeaderBuilder
import org.jellyfin.sdk.api.sockets.SocketConnection
import org.jellyfin.sdk.api.sockets.SocketConnectionState

private val logger = KotlinLogging.logger {}

public class OkHttpSocketConnection(
	private val client: OkHttpClient,
	// Not used, kept so existing callers of this public constructor still compile
	@Suppress("UNUSED_PARAMETER", "UnusedPrivateProperty")
	scope: CoroutineScope,
) : SocketConnection {
	private companion object {
		private const val CLOSE_REASON_NORMAL = 1000

		/**
		 * Amount of received messages kept for subscribers that have not processed them yet.
		 */
		private const val MESSAGE_BUFFER_CAPACITY = 1024
	}

	// Guards webSocket, activeListener and every state change made by a listener. OkHttp calls listeners after releasing
	// its own locks, so holding this lock while calling into OkHttp cannot deadlock.
	private val lock = Any()
	private var webSocket: WebSocket? = null
	private var activeListener: ConnectionListener? = null
	private val _state = MutableStateFlow<SocketConnectionState>(SocketConnectionState.Disconnected())
	public override val state: StateFlow<SocketConnectionState> = _state.asStateFlow()
	private val _messages = MutableSharedFlow<String>(extraBufferCapacity = MESSAGE_BUFFER_CAPACITY)

	/**
	 * Text messages received on the connection, in the order they arrived. A limited amount of messages is kept for
	 * subscribers that have not processed them yet. When more messages arrive the connection fails, so messages are
	 * never skipped without the [state] showing an error.
	 */
	public override val messages: Flow<String> = _messages.asSharedFlow()

	/**
	 * Listener for a single WebSocket. Once [connect] opens a newer WebSocket, events from this one are ignored so they
	 * can't change the state or messages of the newer connection.
	 */
	private inner class ConnectionListener : WebSocketListener() {
		// Set when the WebSocket closed, failed or was cancelled because the message buffer was full. Guarded by lock.
		private var finished = false

		override fun onOpen(webSocket: WebSocket, response: Response) {
			logger.debug { "WebSocket has opened" }
		}

		override fun onMessage(webSocket: WebSocket, text: String) {
			logger.debug { "Receiving (raw) message $text" }

			synchronized(lock) {
				// OkHttp keeps delivering messages it already read after a failure or cancel. Drop them, so subscribers
				// never receive messages with a missing one in between and the state stays disconnected.
				if (activeListener !== this || finished) return

				// OkHttp calls this function for one message at a time, so emitting here keeps the received order
				if (!_messages.tryEmit(text)) {
					// A subscriber stopped processing messages. Fail the connection instead of buffering without limit.
					logger.warn { "Message buffer is full, closing the WebSocket" }
					finished = true
					webSocket.cancel()
					return
				}

				// A subscriber resumed by the emit above may have called connect on this thread
				if (activeListener === this) _state.value = SocketConnectionState.Message(text)
			}
		}

		override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
			logger.debug { "WebSocket is closing, code=$code, reason=$reason" }
		}

		@Suppress("PARAMETER_NAME_CHANGED_ON_OVERRIDE")
		override fun onClosed(closedWebSocket: WebSocket, code: Int, reason: String) {
			logger.debug { "WebSocket has closed, code=$code, reason=$reason" }

			synchronized(lock) {
				if (activeListener !== this) return

				finished = true
				_state.value = SocketConnectionState.Disconnected()

				if (webSocket == closedWebSocket) webSocket = null
			}
		}

		@Suppress("PARAMETER_NAME_CHANGED_ON_OVERRIDE")
		override fun onFailure(failedWebSocket: WebSocket, t: Throwable, response: Response?) {
			logger.warn(t) { "WebSocket has failed" }

			synchronized(lock) {
				if (activeListener !== this) return

				finished = true
				_state.value = SocketConnectionState.Disconnected(t)

				if (webSocket == failedWebSocket) webSocket = null
			}
		}
	}

	override suspend fun connect(
		url: String,
		clientName: String,
		clientVersion: String,
		deviceId: String,
		deviceName: String,
		accessToken: String,
		languages: List<String>,
	): Boolean {
		val request = Request.Builder().apply {
			url(url)
			val authorization = AuthorizationHeaderBuilder.buildHeader(
				clientName = clientName,
				clientVersion = clientVersion,
				deviceId = deviceId,
				deviceName = deviceName,
				accessToken = accessToken,
			)
			header("Authorization", authorization)
			header("User-Agent", "${clientName}/${clientVersion} via jellyfin-sdk-kotlin (OkHttp/${OkHttp.VERSION})")
			if (languages.isNotEmpty()) header("Accept-Language", languages.joinToString(","))
		}.build()

		// From here on, events from the previous WebSocket are ignored
		val listener = ConnectionListener()
		val previousWebSocket = synchronized(lock) {
			activeListener = listener
			_state.value = SocketConnectionState.Connecting
			webSocket.also { webSocket = null }
		}

		if (previousWebSocket != null) {
			logger.info { "Disconnecting" }
			previousWebSocket.close(CLOSE_REASON_NORMAL, null)
		}

		logger.info { "Connecting to $url" }
		val newWebSocket = client.newWebSocket(request, listener)
		synchronized(lock) {
			// Another connect call may have replaced this connection while it was being created
			if (activeListener === listener) webSocket = newWebSocket
			else newWebSocket.cancel()
		}

		// Wait until the first non-connect message and check if it is not disconnected
		// to ensure we have a valid connection
		return state.first { it != SocketConnectionState.Connecting } !is SocketConnectionState.Disconnected
	}

	override suspend fun send(message: String): Boolean {
		logger.debug { "Sending (raw) message $message" }

		val ws = synchronized(lock) { webSocket }

		// No existing socket
		if (ws == null) {
			logger.warn { "Unable to send message: webSocket is null" }
			return false
		}

		val sent = ws.send(message)
		if (!sent) logger.warn { "Unable to send message: OkHttp returned false" }

		return sent
	}

	override suspend fun disconnect() {
		val ws = synchronized(lock) { webSocket.also { webSocket = null } } ?: return

		logger.info { "Disconnecting" }
		ws.close(CLOSE_REASON_NORMAL, null)
	}
}
