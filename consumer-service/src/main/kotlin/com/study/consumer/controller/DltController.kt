package com.study.consumer.controller

import com.study.consumer.dlt.DltReprocessor
import com.study.consumer.dlt.ReprocessResult
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/** Operação manual: reenviar para `orders` o que está na `orders.DLT` (depois de corrigir a causa da falha). */
@RestController
@RequestMapping("/dlt")
class DltController(private val reprocessor: DltReprocessor) {
    private val log = LoggerFactory.getLogger(javaClass)

    /** 200 com o resumo do que foi feito. Rodar de novo é seguro: o que já foi tratado não é relido. */
    @PostMapping("/reprocess")
    fun reprocess(): ReprocessResult = reprocessor.reprocess()

    /** Kafka fora do ar ou envio recusado: 502, e as mensagens não confirmadas continuam na DLT. */
    @ExceptionHandler(Exception::class)
    fun onFailure(ex: Exception): ResponseEntity<Map<String, Any>> {
        log.error("evento=dlt_reprocesso_falhou erro={}", ex.message, ex)
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(
            mapOf(
                "status" to HttpStatus.BAD_GATEWAY.value(),
                "errorMessage" to "Falha ao reprocessar a DLT: ${ex.cause?.message ?: ex.message}. As mensagens não confirmadas continuam na DLT.",
            ),
        )
    }
}
