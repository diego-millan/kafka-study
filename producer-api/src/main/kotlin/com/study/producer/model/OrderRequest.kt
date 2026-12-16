package com.study.producer.model

import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotNull
import jakarta.validation.constraints.Size
import java.math.BigDecimal

/** O que chega no POST /orders (JSON do cliente). */
data class OrderRequest(
    @field:NotBlank(message = "customerId é obrigatório")
    @field:Size(max = 50, message = "customerId deve ter no máximo 50 caracteres")
    val customerId: String,

    @field:NotNull(message = "amount é obrigatório")
    @field:DecimalMin(value = "0.01", message = "amount deve ser maior que zero")
    val amount: BigDecimal,
)
