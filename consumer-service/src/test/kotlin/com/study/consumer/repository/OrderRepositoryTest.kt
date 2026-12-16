package com.study.consumer.repository

import com.study.consumer.entity.OrderEntity
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase
import org.springframework.boot.testcontainers.service.connection.ServiceConnection
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.JdbcTemplate
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Sobe um Postgres descartável (Testcontainers) e roda a migração do Flyway de verdade.
 * Com ddl-auto=validate, o teste também falha se a entidade não bater com a tabela.
 * Precisa do Docker daemon rodando, mas não depende do docker compose do projeto.
 */
@DataJpaTest
@Testcontainers
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class OrderRepositoryTest {

    companion object {
        @Container
        @ServiceConnection
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16")
    }

    @Autowired
    lateinit var repository: OrderRepository

    @Autowired
    lateinit var jdbcTemplate: JdbcTemplate

    private fun order(id: UUID = UUID.randomUUID(), customer: String = "cli-1", offset: Long = 0) = OrderEntity(
        orderId = id, customerId = customer, amount = BigDecimal("99.90"),
        createdAt = Instant.parse("2026-12-16T10:00:00Z"), kafkaPartition = 2, kafkaOffset = offset,
        processedAt = Instant.parse("2026-12-16T10:00:01Z"),
    )

    @Test
    fun `salva e le de volta todos os campos`() {
        val saved = order()
        repository.saveAndFlush(saved)

        val found = repository.findById(saved.orderId).orElseThrow()
        assertEquals("cli-1", found.customerId)
        assertEquals(0, BigDecimal("99.90").compareTo(found.amount))
        assertEquals(Instant.parse("2026-12-16T10:00:00Z"), found.createdAt)
        assertEquals(2, found.kafkaPartition)
        assertEquals(Instant.parse("2026-12-16T10:00:01Z"), found.processedAt)
    }

    @Test
    fun `existsById indica se o pedido ja foi gravado`() {
        val saved = order()
        repository.saveAndFlush(saved)

        assertTrue(repository.existsById(saved.orderId))
        assertFalse(repository.existsById(UUID.randomUUID()))
    }

    @Test
    fun `findByCustomerId devolve so os pedidos do cliente`() {
        repository.saveAndFlush(order(customer = "cli-1", offset = 0))
        repository.saveAndFlush(order(customer = "cli-1", offset = 1))
        repository.saveAndFlush(order(customer = "cli-2", offset = 0))

        assertEquals(2, repository.findByCustomerId("cli-1").size)
        assertEquals(1, repository.findByCustomerId("cli-2").size)
        assertTrue(repository.findByCustomerId("nao-existe").isEmpty())
    }

    @Test
    fun `a chave primaria impede gravar o mesmo orderId duas vezes`() {
        val id = UUID.randomUUID()
        repository.saveAndFlush(order(id))

        // Insert direto, na mesma transação do teste: o save() num id existente faria UPDATE,
        // então o SQL puro mostra que é a PK do banco que protege contra duplicados.
        assertFailsWith<DataIntegrityViolationException> {
            jdbcTemplate.update("INSERT INTO orders VALUES (?, 'x', 1, now(), 0, 0, now())", id)
        }
    }

    @Test
    fun `insertIfAbsent grava pedido novo e devolve 1`() {
        val entity = order()

        assertEquals(1, repository.insertIfAbsent(entity))

        val found = repository.findById(entity.orderId).orElseThrow()
        assertEquals("cli-1", found.customerId)
        assertEquals(0, BigDecimal("99.90").compareTo(found.amount))
        assertEquals(entity.createdAt, found.createdAt)
        assertEquals(entity.processedAt, found.processedAt)
    }

    @Test
    fun `insertIfAbsent com orderId repetido devolve 0 e mantem a linha original`() {
        val id = UUID.randomUUID()
        val original = order(id, customer = "cli-1", offset = 10)
        val duplicate = order(id, customer = "outro", offset = 99)

        assertEquals(1, repository.insertIfAbsent(original))
        assertEquals(0, repository.insertIfAbsent(duplicate))

        assertEquals(1, repository.count())
        val found = jdbcTemplate.queryForMap("SELECT customer_id, kafka_offset FROM orders WHERE order_id = ?", id)
        assertEquals("cli-1", found["customer_id"])
        assertEquals(10L, found["kafka_offset"])
    }
}
