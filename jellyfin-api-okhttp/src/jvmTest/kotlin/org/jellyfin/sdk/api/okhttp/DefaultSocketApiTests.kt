package org.jellyfin.sdk.api.okhttp

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import mockwebserver3.MockResponse
import mockwebserver3.MockWebServer
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.jellyfin.sdk.api.client.ApiClient
import org.jellyfin.sdk.api.client.HttpClientOptions
import org.jellyfin.sdk.api.sockets.SocketConnection
import org.jellyfin.sdk.api.sockets.SocketConnectionFactory
import org.jellyfin.sdk.api.sockets.SocketConnectionState
import org.jellyfin.sdk.api.sockets.SocketReconnectPolicy
import org.jellyfin.sdk.api.sockets.subscribe
import org.jellyfin.sdk.model.ClientInfo
import org.jellyfin.sdk.model.DeviceInfo
import org.jellyfin.sdk.model.api.SyncPlayCommandMessage
import java.io.IOException
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private fun forceKeepAlive(seconds: Int) =
	"""{"MessageType":"ForceKeepAlive","MessageId":"${UUID.randomUUID()}","Data":$seconds}"""

// The position identifies each message so the received order can be checked
private fun syncPlayCommand(position: Long) = """
	{"MessageType":"SyncPlayCommand","MessageId":"${UUID.randomUUID()}","Data":{
		"GroupId":"${UUID.randomUUID()}","PlaylistItemId":"${UUID.randomUUID()}",
		"When":"2026-01-01T00:00:00.0000000Z","PositionTicks":$position,"Command":"Seek",
		"EmittedAt":"2026-01-01T00:00:00.0000000Z"
	}}
""".trimIndent()

/**
 * Connection whose state is set by the test. Connecting takes a moment before the server's first message arrives,
 * like a real handshake, so code that reads the state while connecting sees the state from before the connection.
 */
private class FakeSocketConnection : SocketConnection {
	val connectCount = AtomicInteger()
	override val state = MutableStateFlow<SocketConnectionState>(SocketConnectionState.Disconnected())
	override val messages = MutableSharedFlow<String>(extraBufferCapacity = 16)

	override suspend fun connect(
		url: String,
		clientName: String,
		clientVersion: String,
		deviceId: String,
		deviceName: String,
		accessToken: String,
		languages: List<String>,
	): Boolean {
		connectCount.incrementAndGet()
		delay(200.milliseconds)
		val message = forceKeepAlive(60)
		messages.emit(message)
		state.value = SocketConnectionState.Message(message)
		return true
	}

	override suspend fun send(message: String): Boolean = true

	override suspend fun disconnect() = Unit
}

class DefaultSocketApiTests : FunSpec({
	// Generous, because the first test in a new JVM is slow
	val timeout = 15.seconds

	lateinit var server: MockWebServer
	lateinit var scope: CoroutineScope
	lateinit var serverSockets: MutableList<WebSocket>
	lateinit var receivedByServer: Channel<String>

	beforeTest {
		server = MockWebServer()
		server.start()
		scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
		serverSockets = CopyOnWriteArrayList()
		receivedByServer = Channel(Channel.UNLIMITED)
	}

	afterTest {
		scope.cancel()
		for (socket in serverSockets) socket.close(1000, null)
		server.close()
	}

	// Each call accepts one WebSocket connection, which sends all messages back to back as soon as it opens
	fun serverSends(messages: List<String>) = server.enqueue(
		MockResponse.Builder()
			.webSocketUpgrade(object : WebSocketListener() {
				override fun onOpen(webSocket: WebSocket, response: Response) {
					serverSockets += webSocket
					for (message in messages) webSocket.send(message)
				}

				override fun onMessage(webSocket: WebSocket, text: String) {
					receivedByServer.trySend(text)
				}

				// Complete the close handshake so the server can shut down after each test
				override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
					webSocket.close(code, null)
				}
			})
			.build()
	)

	fun createApi(
		socketReconnectPolicy: SocketReconnectPolicy = SocketReconnectPolicy.DelayReconnect(1.seconds),
		socketConnectionFactory: SocketConnectionFactory = OkHttpFactory(),
	): ApiClient = OkHttpFactory().create(
		baseUrl = server.url("/").toString(),
		accessToken = "test",
		clientInfo = ClientInfo(name = "test", version = "1.0.0"),
		deviceInfo = DeviceInfo(id = "test", name = "test"),
		httpClientOptions = HttpClientOptions(socketReconnectPolicy = socketReconnectPolicy),
		socketConnectionFactory = socketConnectionFactory,
	)

	test("subscribers receive a burst of server messages in order") {
		val positions = (0L until 50L).toList()
		serverSends(listOf(forceKeepAlive(60)) + positions.map { syncPlayCommand(it) })
		val api = createApi()

		val received = scope.async(start = CoroutineStart.UNDISPATCHED) {
			api.webSocket.subscribe<SyncPlayCommandMessage>()
				.take(positions.size)
				.map { it.data?.positionTicks }
				.toList()
		}

		withTimeout(timeout) { received.await() } shouldBe positions
	}

	test("a ForceKeepAlive followed by a burst starts client keep-alives") {
		serverSends(listOf(forceKeepAlive(2)) + (0L until 50L).map { syncPlayCommand(it) })
		val api = createApi()

		scope.launch { api.webSocket.subscribeAll().collect { } }

		// Times out (and fails) unless the client sends a KeepAlive message
		withTimeout(timeout) {
			while (!receivedByServer.receive().contains("\"KeepAlive\"")) continue
		}
	}

	test("a disconnect while nobody is subscribed does not cause an extra connection later") {
		val connection = FakeSocketConnection()
		val api = createApi(
			socketReconnectPolicy = SocketReconnectPolicy.DelayReconnect(500.milliseconds),
			socketConnectionFactory = { _, _ -> connection },
		)

		// The first subscriber opens the connection, then leaves
		val first = scope.launch { api.webSocket.subscribeAll().collect { } }
		withTimeout(timeout) { connection.state.first { it is SocketConnectionState.Message } }
		first.cancelAndJoin()

		// The connection fails while nobody is subscribed, so no reconnect is scheduled
		connection.state.value = SocketConnectionState.Disconnected(IOException("Connection lost"))

		// Wait for the shared connection to stop (5 seconds after the last subscriber), then subscribe again
		delay(6.seconds)
		scope.launch { api.webSocket.subscribeAll().collect { } }

		// Longer than the reconnect delay, so an unwanted reconnect would have happened by now
		delay(2.seconds)
		connection.connectCount.get() shouldBe 2
	}
})
