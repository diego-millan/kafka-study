package com.study.consumer.dlt

import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import java.time.Duration

/**
 * Lê o que está pendente na `orders.DLT` e entrega cada mensagem ao `handler`.
 *
 * - Usa um consumer próprio (grupo `orders-dlt-reprocessor`), separado do listener de `orders`.
 * - Lê os valores como bytes crus: o JSON quebrado não pode ser desserializado.
 * - Só confirma (commit) o offset de quem o `handler` processou sem erro. Se o handler falhar,
 *   o que já foi tratado fica confirmado e o resto continua pendente para a próxima chamada.
 * - Para no fim da DLT: não fica esperando mensagem nova.
 */
class DltReader(
    private val consumerSupplier: () -> Consumer<String, ByteArray>,
    private val dltTopic: String,
    private val pollTimeout: Duration = Duration.ofMillis(500),
) {
    /** Devolve quantas mensagens foram entregues ao handler. */
    fun read(handler: (ConsumerRecord<String, ByteArray>) -> Unit): Int {
        consumerSupplier().use { consumer ->
            val partitions = consumer.partitionsFor(dltTopic).map { TopicPartition(it.topic(), it.partition()) }
            consumer.assign(partitions)
            // o "fim" é fixado agora: mensagens que chegarem durante a leitura ficam para a próxima vez
            val endOffsets = consumer.endOffsets(partitions)
            val toCommit = mutableMapOf<TopicPartition, OffsetAndMetadata>()
            var handled = 0
            try {
                var emptyPolls = 0
                while (partitions.any { consumer.position(it) < endOffsets.getValue(it) } && emptyPolls < MAX_EMPTY_POLLS) {
                    val records = consumer.poll(pollTimeout)
                    emptyPolls = if (records.isEmpty) emptyPolls + 1 else 0
                    for (record in records) {
                        handler(record)
                        handled++
                        toCommit[TopicPartition(record.topic(), record.partition())] = OffsetAndMetadata(record.offset() + 1)
                    }
                }
            } finally {
                if (toCommit.isNotEmpty()) consumer.commitSync(toCommit)
            }
            return handled
        }
    }

    private companion object {
        /** Segurança contra loop infinito se o broker parar de responder. */
        const val MAX_EMPTY_POLLS = 5
    }
}
