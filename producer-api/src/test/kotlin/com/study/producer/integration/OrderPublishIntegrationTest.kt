package com.study.producer.integration

import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.http.MediaType
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.kafka.test.utils.KafkaTestUtils
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Fluxo completo do producer, sem mocks: o POST passa pelo controller, pelo service e pelo KafkaTemplate
 * até um Kafka embarcado (broker dentro do teste, sem Docker). Depois lemos o tópico `orders` para
 * conferir o que realmente foi gravado: chave, partição e JSON.
 */
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(
    partitions = 3,
    topics = ["orders"],
    bootstrapServersProperty = "spring.kafka.bootstrap-servers",
)
class OrderPublishIntegrationTest {

    @Autowired lateinit var mockMvc: MockMvc
    @Autowired lateinit var broker: EmbeddedKafkaBroker
    @Autowired lateinit var meters: MeterRegistry

    private fun postOrder(body: String) = mockMvc.perform(
        post("/orders").contentType(MediaType.APPLICATION_JSON).content(body),
    )

    /** Lê o tópico `orders` desde o início e espera até aparecerem ao menos `expected` mensagens com a chave dada. */
    private fun readOrders(key: String, expected: Int): List<ConsumerRecord<String, String>> {
        val props = KafkaTestUtils.consumerProps(broker, "it-reader-${UUID.randomUUID()}", false)
        props["auto.offset.reset"] = "earliest"
        return KafkaConsumer(props, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("orders"))
            val found = mutableListOf<ConsumerRecord<String, String>>()
            await().atMost(Duration.ofSeconds(20)).until {
                consumer.poll(Duration.ofMillis(300)).filter { it.key() == key }.forEach { found += it }
                found.size >= expected
            }
            found
        }
    }

    @Test
    fun `POST valido grava no topico com customerId como chave e o JSON do evento`() {
        val customer = "it-${UUID.randomUUID()}"

        val body = postOrder("""{"customerId":"$customer","amount":99.90}""")
            .andExpect(status().isAccepted)
            .andExpect(jsonPath("$.orderId").isNotEmpty)
            .andReturn().response.contentAsString
        val orderId = Regex("\"orderId\":\"([^\"]+)\"").find(body)!!.groupValues[1]

        val record = readOrders(customer, 1).single()
        assertEquals(customer, record.key())
        assertTrue(record.value().contains(orderId), "o tópico deve ter o mesmo orderId devolvido pela API: ${record.value()}")
        assertTrue(record.value().contains("\"customerId\":\"$customer\""))
        assertTrue(record.value().contains("99.9"))
    }

    @Test
    fun `pedidos do mesmo cliente caem sempre na mesma particao`() {
        val customer = "it-${UUID.randomUUID()}"

        repeat(4) { postOrder("""{"customerId":"$customer","amount":10}""").andExpect(status().isAccepted) }

        val partitions = readOrders(customer, 4).map { it.partition() }.toSet()
        assertEquals(1, partitions.size, "a mesma chave deve ir sempre para a mesma partição: $partitions")
    }

    @Test
    fun `pedido invalido responde 400 e nao publica nada`() {
        val before = meters.counter("orders.published").count()
        val customer = "it-${UUID.randomUUID()}"

        postOrder("""{"customerId":"$customer"}""").andExpect(status().isBadRequest)
        postOrder("""{"customerId":"","amount":0}""").andExpect(status().isBadRequest)

        // um pedido válido depois prova que o envio funciona e dá tempo de uma publicação indevida aparecer
        postOrder("""{"customerId":"$customer","amount":5}""").andExpect(status().isAccepted)
        val records = readOrders(customer, 1)
        assertEquals(1, records.size)
        await().atMost(Duration.ofSeconds(10)).until { meters.counter("orders.published").count() == before + 1 }
    }

    @Test
    fun `envio confirmado incrementa orders published`() {
        val before = meters.counter("orders.published").count()

        postOrder("""{"customerId":"it-metric","amount":1}""").andExpect(status().isAccepted)

        await().atMost(Duration.ofSeconds(10)).until { meters.counter("orders.published").count() == before + 1 }
    }
}
