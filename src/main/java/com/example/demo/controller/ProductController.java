package com.example.reactivedemo.controller;

import com.example.reactivedemo.model.Product;
import com.example.reactivedemo.service.ProductService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/products")
public class ProductController {

    private final ProductService svc;
    public ProductController(ProductService svc) { this.svc = svc; }

    @GetMapping
    public Flux<Product> all() {
        return svc.all();
    }

    @GetMapping("/{id}")
    public Mono<Product> byId(@PathVariable int id) {
        return svc.byId(id);
    }

    @GetMapping("/with-tax")
    public Flux<Product> withTax(@RequestParam(defaultValue = "0.10") double tax) {
        return svc.withTax(tax);
    }

    @GetMapping("/expand-names")
    public Flux<String> expandNames() {
        return svc.expandNames();
    }

    @GetMapping("/total")
    public Mono<Double> total() {
        return svc.totalPrice();
    }

    @GetMapping("/merge")
    public Flux<String> merge() {
        return svc.mergedStreams();
    }

    @GetMapping("/zip")
    public Flux<String> zip() {
        return svc.zippedStreams();
    }

    @GetMapping("/concat")
    public Flux<String> concat() {
        return svc.concatenatedStreams();
    }

    // SSE streaming endpoint
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Product> stream() {
        return svc.streamWithDelay();
    }
}
