package com.appsdeveloperblog.products.web.controller;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.products.dto.ProductCreationRequest;
import com.appsdeveloperblog.products.dto.ProductCreationResponse;
import com.appsdeveloperblog.products.service.ProductService;
import jakarta.validation.Valid;
import org.springframework.beans.BeanUtils;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@RestController
@RequestMapping("/products")
public class ProductsController {
    private final ProductService productService;

    public ProductsController(ProductService productService) {
        this.productService = productService;
    }

    @GetMapping
    @ResponseStatus(HttpStatus.OK)
    public Flux<Product> findAll() {
        return Flux.defer(() -> Flux.fromIterable(productService.findAll()))
                .subscribeOn(Schedulers.boundedElastic());
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<ProductCreationResponse> save(@RequestBody @Valid ProductCreationRequest request) {
        return Mono.fromCallable(() -> {
            var product = new Product();
            BeanUtils.copyProperties(request, product);
            Product result = productService.save(product);

            var productCreationResponse = new ProductCreationResponse();
            BeanUtils.copyProperties(result, productCreationResponse);
            return productCreationResponse;
        }).subscribeOn(Schedulers.boundedElastic());
    }
}
