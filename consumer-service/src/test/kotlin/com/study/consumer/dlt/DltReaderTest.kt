package com.study.consumer.dlt

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.Node
import org.apache.kafka.common.PartitionInfo
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.never
import org.mockito.kotlin.spy
import org.mockito.kotlin.verify
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** MockConsumer é um consumer de mentira da própria biblioteca do Kafka: dispensa o broker. */
class DltReaderTest {

    private val topic = "orders.DLT"
    private val p0 = TopicPartition(topic, 0)
    private val p1 = TopicPartition(topic, 1)

    /** Monta uma DLT com os offsets inicial e final de cada partição e as mensagens a entregar. */
    private fun consumerWith(vararg records: ConsumerRecord<String, ByteArray>, end0: Long = 0, end1: Long = 0):
        MockConsumer<String, ByteArray> {
        val consumer = spy(MockConsumer<String, ByteArray>("earliest"))
        val node = Node(0, "localhost", 9092)
        consumer.updatePartitions(
            topic,
            listOf(PartitionInfo(topic, 0, node, arrayOf(node), arrayOf(node)), PartitionInfo(topic, 1, node, arrayOf(node), arrayOf(node))),
        )
        consumer.updateBeginningOffsets(mapOf(p0 to 0L, p1 to 0L))
        consumer.updateEndOffsets(mapOf(p0 to end0, p1 to end1))
        // as mensagens só podem ser adicionadas depois que o reader faz o assign: por isso a tarefa agendada no poll
        consumer.schedulePollTask { records.forEach { consumer.addRecord(it) } }
        return consumer
    }

    private fun rec(partition: Int, offset: Long, value: String = "v$offset") =
        ConsumerRecord(topic, partition, offset, "key", value.toByteArray())

    private fun reader(consumer: MockConsumer<String, ByteArray>) =
        DltReader({ consumer }, topic, Duration.ofMillis(10))

    @Test
    fun `entrega todas as mensagens pendentes ao handler`() {
        val consumer = consumerWith(rec(0, 0), rec(0, 1), rec(1, 0, "p1-v0"), end0 = 2, end1 = 1)
        val seen = mutableListOf<String>()

        val handled = reader(consumer).read { seen += String(it.value()) }

        assertEquals(3, handled)
        assertEquals(listOf("v0", "v1", "p1-v0"), seen)
    }

    @Test
    fun `DLT vazia nao chama o handler nem faz commit`() {
        val consumer = consumerWith()
        var calls = 0

        val handled = reader(consumer).read { calls++ }

        assertEquals(0, handled)
        assertEquals(0, calls)
        verify(consumer, never()).commitSync(org.mockito.kotlin.any<Map<TopicPartition, OffsetAndMetadata>>())
    }

    @Test
    fun `confirma o proximo offset de cada particao depois de processar`() {
        val consumer = consumerWith(rec(0, 0), rec(0, 1), rec(1, 0), end0 = 2, end1 = 1)

        reader(consumer).read { }

        val captor = argumentCaptor<Map<TopicPartition, OffsetAndMetadata>>()
        verify(consumer).commitSync(captor.capture())
        assertEquals(2L, captor.firstValue.getValue(p0).offset())
        assertEquals(1L, captor.firstValue.getValue(p1).offset())
    }

    @Test
    fun `se o handler falhar confirma so o que ja foi tratado e relanca o erro`() {
        val consumer = consumerWith(rec(0, 0), rec(0, 1), rec(0, 2), end0 = 3)

        assertFailsWith<IllegalStateException> {
            reader(consumer).read { if (it.offset() == 1L) throw IllegalStateException("falhou") }
        }

        val captor = argumentCaptor<Map<TopicPartition, OffsetAndMetadata>>()
        verify(consumer).commitSync(captor.capture())
        // offset 0 foi tratado (commit = 1); o 1 falhou e o 2 nem foi tentado: continuam pendentes
        assertEquals(1L, captor.firstValue.getValue(p0).offset())
    }

    @Test
    fun `entrega o valor em bytes crus mesmo que nao seja JSON`() {
        val consumer = consumerWith(rec(0, 0, value = "isto nao e json"), end0 = 1)
        var value = ""

        reader(consumer).read { value = String(it.value()) }

        assertEquals("isto nao e json", value)
    }

    @Test
    fun `nao fica preso se o broker parar de entregar mensagens`() {
        // o fim diz 5, mas só existe 1 mensagem: o reader desiste depois de alguns polls vazios
        val consumer = consumerWith(rec(0, 0), end0 = 5)

        val handled = reader(consumer).read { }

        assertEquals(1, handled)
    }
}
