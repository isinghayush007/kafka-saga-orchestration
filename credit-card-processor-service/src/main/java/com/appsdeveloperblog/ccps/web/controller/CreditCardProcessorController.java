package com.appsdeveloperblog.ccps.web.controller;

import com.appsdeveloperblog.core.dto.CreditCardProcessRequest;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("ccp")
public class CreditCardProcessorController {
    private static final Logger LOGGER = LoggerFactory.getLogger(CreditCardProcessorController.class);

    @PostMapping("/process")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Mono<Void> processCreditCard(@RequestBody @Valid CreditCardProcessRequest request) {
        return Mono.fromRunnable(() -> LOGGER.info("Processing request: {}", request));
    }
}
