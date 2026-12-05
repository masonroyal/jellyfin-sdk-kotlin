package org.jellyfin.sdk.api.sockets

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first

class SocketConnectionTests : FunSpec({
	test("the default messages implementation only emits messages received while collecting") {
		val connection = object : SocketConnection {
			override val state = MutableStateFlow<SocketConnectionState>(SocketConnectionState.Message("before"))

			override suspend fun connect(
				url: String,
				clientName: String,
				clientVersion: String,
				deviceId: String,
				deviceName: String,
				accessToken: String,
				languages: List<String>,
			): Boolean = true

			override suspend fun send(message: String): Boolean = true

			override suspend fun disconnect() = Unit
		}

		val received = async(start = CoroutineStart.UNDISPATCHED) { connection.messages.first() }
		connection.state.value = SocketConnectionState.Message("after")

		received.await() shouldBe "after"
	}
})
