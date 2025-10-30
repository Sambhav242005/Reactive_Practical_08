package com.example.reactivedemo.service;

import com.example.reactivedemo.model.Product;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

@Service
public class ProductService {

    private final List<Product> store = List.of(
        new Product(1, "Apple", 0.5),
        new Product(2, "Banana", 0.4),
        new Product(3, "Laptop", 999.99),
        new Product(4, "Monitor", 199.99)
    );

    public Flux<Product> all() {
        return Flux.fromIterable(store);
    }

    public Mono<Product> byId(int id) {
        return Flux.fromIterable(store)
                   .filter(p -> p.getId() == id)           // filter operator
                   .next();
    }

    public Flux<Product> withTax(double taxRate) {
        return all()
            .map(p -> {                                // map operator (transform)
                p.setPrice(p.getPrice() * (1 + taxRate));
                return p;
            });
    }

    public Flux<String> expandNames() {
        // flatMap example: each product -> two strings asynchronously
        return all()
            .flatMap(p -> Flux.just(p.getName(), p.getName().toUpperCase()));
    }

    public Mono<Double> totalPrice() {
        // reduce example: sum of prices
        return all().map(Product::getPrice)
                    .reduce(Double::sum);
    }

    public Flux<String> mergedStreams() {
        Flux<String> letters = Flux.just("A","B","C").delayElements(Duration.ofMillis(200));
        Flux<String> numbers = Flux.just("1","2","3").delayElements(Duration.ofMillis(300));
        return Flux.merge(letters, numbers); // merge operator
    }

    public Flux<String> zippedStreams() {
        Flux<String> letters = Flux.just("X","Y","Z");
        Flux<Integer> nums = Flux.just(7,8,9);
        return Flux.zip(letters, nums, (l,n) -> l + n); // zip operator
    }

    public Flux<String> concatenatedStreams() {
        Flux<String> a = Flux.just("first","second");
        Flux<String> b = Flux.just("third");
        return Flux.concat(a,b); // concat operator
    }

    // streaming example to demonstrate delayElements
    public Flux<Product> streamWithDelay() {
        return all().delayElements(Duration.ofMillis(500));
    }
}
