package com.study.consumer.config

import com.study.consumer.metrics.OrderMetrics
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.kafka.listener.ConsumerRecordRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.MessageListenerContainer
import org.springframework.kafka.support.serializer.DeserializationException
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * handleOne devolve true quando o erro "acabou" (mensagem descartada/recuperada)
 * e false quando ainda vai tentar de novo.
 */
class KafkaErrorHandlingConfigTest {

    // intervalo de 1 ms para o teste não esperar segundos
    private fun newHandler(maxRetries: Int = 3): DefaultErrorHandler =
        KafkaErrorHandlingConfig(maxRetries, 1, 2.0, OrderMetrics(registry)).kafkaErrorHandler(recoverer)

    private val registry = SimpleMeterRegistry()
    private val recoverer: ConsumerRecordRecoverer = mock()
    private val consumer: Consumer<*, *> = mock()
    private val container: MessageListenerContainer = mock()
    private fun record(offset: Long = 0) = ConsumerRecord("orders", 0, offset, "k", "v")

    private fun fail(handler: DefaultErrorHandler, ex: Exception, rec: ConsumerRecord<*, *> = record()) =
        handler.handleOne(ex, rec, consumer, container)

    @Test
    fun `erro temporario e repetido 3 vezes e so na quarta falha a mensagem e descartada`() {
        val handler = newHandler(maxRetries = 3)
        val ex = DataAccessResourceFailureException("banco fora")

        assertFalse(fail(handler, ex), "1a falha: tenta de novo")
        assertFalse(fail(handler, ex), "2a falha: tenta de novo")
        assertFalse(fail(handler, ex), "3a falha: tenta de novo")
        assertTrue(fail(handler, ex), "4a falha: esgotou os retries")
    }

    @Test
    fun `o numero de retries vem da configuracao`() {
        val handler = newHandler(maxRetries = 1)
        val ex = DataAccessResourceFailureException("banco fora")

        assertFalse(fail(handler, ex))
        assertTrue(fail(handler, ex))
    }

    @Test
    fun `violacao de integridade nao e repetida`() {
        assertTrue(fail(newHandler(), DataIntegrityViolationException("campo nulo")))
    }

    @Test
    fun `falha de desserializacao nao e repetida`() {
        assertTrue(fail(newHandler(), DeserializationException("json quebrado", ByteArray(0), false, null)))
    }

    @Test
    fun `a contagem de tentativas e por mensagem`() {
        val handler = newHandler(maxRetries = 1)
        val ex = DataAccessResourceFailureException("banco fora")

        assertFalse(fail(handler, ex, record(offset = 1)))
        // outra mensagem começa do zero, a anterior não gasta as tentativas dela
        assertFalse(fail(handler, ex, record(offset = 2)))
    }

    @Test
    fun `so envia para a DLT depois de esgotar os retries`() {
        val handler = newHandler(maxRetries = 2)
        val ex = DataAccessResourceFailureException("banco fora")
        val rec = record(offset = 7)

        fail(handler, ex, rec)
        fail(handler, ex, rec)
        verify(recoverer, never()).accept(any(), any())

        fail(handler, ex, rec)
        verify(recoverer).accept(eq(rec), any())
    }

    @Test
    fun `erro sem retry vai direto para a DLT`() {
        val rec = record(offset = 3)

        fail(newHandler(), DataIntegrityViolationException("campo nulo"), rec)

        verify(recoverer).accept(eq(rec), any())
    }

    private fun dltCount() = registry.counter(OrderMetrics.DLT_PUBLISHED).count()

    @Test
    fun `conta a DLT so quando a mensagem e de fato enviada`() {
        val handler = newHandler(maxRetries = 1)
        val ex = DataAccessResourceFailureException("banco fora")

        fail(handler, ex)
        assertEquals(0.0, dltCount(), "ainda em retry: nao foi para a DLT")

        fail(handler, ex)
        assertEquals(1.0, dltCount())
    }

    @Test
    fun `erro sem retry conta uma vez na DLT`() {
        fail(newHandler(), DataIntegrityViolationException("campo nulo"))

        assertEquals(1.0, dltCount())
    }
}
