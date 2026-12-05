package org.jellyfin.sdk.api.okhttp

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import mockwebserver3.MockResponse
import mockwebserver3.MockWebServer
import okhttp3.OkHttpClient
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.jellyfin.sdk.api.sockets.SocketConnectionState
import kotlin.time.Duration.Companion.seconds

class OkHttpSocketConnectionTests : FunSpec({
	val timeout = 5.seconds

	lateinit var server: MockWebServer
	lateinit var scope: CoroutineScope
	lateinit var connection: OkHttpSocketConnection

	beforeTest {
		server = MockWebServer()
		server.start()
		scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
		connection = OkHttpSocketConnection(OkHttpClient(), scope)
	}

	afterTest {
		connection.disconnect()
		server.close()
		scope.cancel()
	}

	// The server sends all messages back to back as soon as the WebSocket opens
	fun serverSends(messages: List<String>) = server.enqueue(
		MockResponse.Builder()
			.webSocketUpgrade(object : WebSocketListener() {
				override fun onOpen(webSocket: WebSocket, response: Response) {
					for (message in messages) webSocket.send(message)
				}

				// Complete the close handshake so the server can shut down after each test
				override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
					webSocket.close(code, null)
				}
			})
			.build()
	)

	suspend fun connect() = connection.connect(
		url = server.url("/socket").toString(),
		clientName = "test",
		clientVersion = "1.0.0",
		deviceId = "test",
		deviceName = "test",
		accessToken = "test",
		languages = emptyList(),
	)

	test("delivers a burst of messages in order") {
		val sent = (0 until 50).map { it.toString() }
		serverSends(sent)

		// Collect in the connection's scope so a failed assertion cannot leave the test waiting on the collector
		val received = scope.async(start = CoroutineStart.UNDISPATCHED) { connection.messages.take(sent.size).toList() }
		connect()

		withTimeout(timeout) { received.await() } shouldBe sent
	}

	test("does not merge equal consecutive messages") {
		val sent = listOf("a", "a", "b")
		serverSends(sent)

		val received = scope.async(start = CoroutineStart.UNDISPATCHED) { connection.messages.take(sent.size).toList() }
		connect()

		withTimeout(timeout) { received.await() } shouldBe sent
	}

	test("fails the connection when a subscriber stalls past the message buffer") {
		serverSends((0 until 1100).map { it.toString() })

		// Receive a single message and never return, so every following message stays buffered
		val stalled = CompletableDeferred<Unit>()
		scope.launch(start = CoroutineStart.UNDISPATCHED) { connection.messages.collect { stalled.await() } }
		scope.launch { connect() }

		// Times out (and fails) unless the connection closes with an error
		withTimeout(timeout) {
			connection.state.first { it is SocketConnectionState.Disconnected && it.error != null }
		}
	}
})
