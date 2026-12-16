package com.study.producer.exception

import java.time.Instant

/** Corpo padrão de erro devolvido pela API. */
data class ErrorResponse(
    val status: Int,
    val errorMessage: String,
    val path: String,
    val timestamp: Instant = Instant.now(),
)
