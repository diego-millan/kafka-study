package com.study.consumer.integration

import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.testcontainers.service.connection.ServiceConnection
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.kafka.test.utils.KafkaTestUtils
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Fluxo completo do consumer, sem mocks: Kafka embarcado (broker dentro do próprio teste, sem Docker)
 * + Postgres descartável (Testcontainers, precisa do Docker daemon). Sobe o Spring inteiro, então o
 * @KafkaListener, o tratamento de erro, a DLT, o banco e as métricas trabalham juntos de verdade.
 */
@SpringBootTest(
    properties = [
        "spring.kafka.consumer.group-id=orders-consumer-it",
        // retry rápido para o teste não esperar segundos
        "app.kafka.retry.initial-interval-ms=10",
    ],
)
@EmbeddedKafka(
    partitions = 3,
    topics = ["orders"],
    bootstrapServersProperty = "spring.kafka.bootstrap-servers",
)
@Testcontainers
class OrderFlowIntegrationTest {

    companion object {
        @Container
        @ServiceConnection
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16")
    }

    @Autowired lateinit var broker: EmbeddedKafkaBroker
    @Autowired lateinit var jdbc: JdbcTemplate
    @Autowired lateinit var meters: MeterRegistry

    private fun send(key: String, value: String) {
        val props = KafkaTestUtils.producerProps(broker)
        KafkaProducer(props, StringSerializer(), StringSerializer()).use {
            it.send(ProducerRecord("orders", key, value)).get()
        }
    }

    private fun json(id: UUID) =
        """{"orderId":"$id","customerId":"it-1","amount":10.50,"createdAt":"2026-12-18T10:00:00Z"}"""

    private fun rowsOf(id: UUID) =
        jdbc.queryForObject("select count(*) from orders where order_id = ?", Int::class.java, id)!!

    private fun counter(name: String) = meters.counter(name).count()

    @Test
    fun `mensagem valida vira uma linha no banco e conta como gravada`() {
        val id = UUID.randomUUID()
        val before = counter("orders.saved")

        send("it-1", json(id))

        await().atMost(Duration.ofSeconds(20)).until { rowsOf(id) == 1 }
        assertEquals(before + 1, counter("orders.saved"))
    }

    @Test
    fun `mensagem repetida nao duplica a linha e conta como duplicada`() {
        val id = UUID.randomUUID()
        val before = counter("orders.duplicates")

        send("it-1", json(id))
        send("it-1", json(id))

        await().atMost(Duration.ofSeconds(20)).until { counter("orders.duplicates") == before + 1 }
        assertEquals(1, rowsOf(id))
    }

    @Test
    fun `JSON quebrado vai para a DLT com o texto original e nao trava o consumer`() {
        val before = counter("orders.dlt.published")
        val garbage = "{quebrado-${UUID.randomUUID()}"
        val next = UUID.randomUUID()

        send("it-bad", garbage)
        send("it-bad", json(next)) // a mensagem seguinte precisa passar mesmo com a anterior quebrada

        await().atMost(Duration.ofSeconds(20)).until { rowsOf(next) == 1 }
        assertEquals(before + 1, counter("orders.dlt.published"))

        val props = KafkaTestUtils.consumerProps(broker, "dlt-reader-${UUID.randomUUID()}", false)
        props["auto.offset.reset"] = "earliest"
        val values = KafkaConsumer(props, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("orders.DLT"))
            val found = mutableListOf<String>()
            await().atMost(Duration.ofSeconds(20)).until {
                consumer.poll(Duration.ofMillis(500)).forEach { found += it.value() }
                garbage in found
            }
            found
        }
        assertTrue(garbage in values, "a DLT deve guardar o texto original: $values")
    }
}
