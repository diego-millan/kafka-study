package com.study.consumer.listener

import com.study.consumer.model.OrderEvent
import org.apache.kafka.common.header.internals.RecordHeaders
import org.junit.jupiter.api.Test
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
import org.springframework.kafka.support.serializer.SerializationUtils
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/** Garante que o JSON publicado pelo producer-api vira OrderEvent com a config do application.yml. */
class OrderEventContractTest {

    private val deserializer = JacksonJsonDeserializer<OrderEvent>().apply {
        configure(
            mapOf(
                "spring.json.use.type.headers" to false,
                "spring.json.trusted.packages" to "com.study.consumer.model",
                "spring.json.value.default.type" to "com.study.consumer.model.OrderEvent",
            ),
            false,
        )
    }

    @Test
    fun `converte o JSON do producer em OrderEvent`() {
        val id = UUID.randomUUID()
        val json = """{"orderId":"$id","customerId":"cli-1","amount":99.90,"createdAt":"2026-12-16T11:59:00.123456789Z"}"""

        val event = deserializer.deserialize("orders", json.toByteArray())

        assertNotNull(event)
        assertEquals(id, event.orderId)
        assertEquals("cli-1", event.customerId)
        assertEquals(0, BigDecimal("99.90").compareTo(event.amount))
        assertEquals(Instant.parse("2026-12-16T11:59:00.123456789Z"), event.createdAt)
    }

    @Test
    fun `ignora campos extras que o producer venha a adicionar`() {
        val json = """{"orderId":"${UUID.randomUUID()}","customerId":"c","amount":1,"createdAt":"2026-12-16T11:59:00Z","novo":"x"}"""

        assertNotNull(deserializer.deserialize("orders", json.toByteArray()))
    }

    @Test
    fun `ignora o cabecalho de tipo com a classe do producer`() {
        val id = UUID.randomUUID()
        val json = """{"orderId":"$id","customerId":"cli-1","amount":1,"createdAt":"2026-12-16T11:59:00Z"}"""
        // É exatamente o que o JacksonJsonSerializer do producer-api coloca na mensagem.
        val headers = RecordHeaders().add("__TypeId__", "com.study.producer.model.OrderEvent".toByteArray())

        val event = deserializer.deserialize("orders", headers, json.toByteArray())

        assertEquals(id, event?.orderId)
    }

    @Test
    fun `mensagem invalida vira erro no cabecalho em vez de derrubar o consumer`() {
        val wrapper = ErrorHandlingDeserializer(deserializer)
        val headers = RecordHeaders()

        val result = wrapper.deserialize("orders", headers, """{"quebrado":""".toByteArray())

        assertEquals(null, result)
        assertNotNull(headers.lastHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER))
    }
}
