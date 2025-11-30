package com.satish.apigateway.filter;

import lombok.extern.slf4j.Slf4j;
import org.reactivestreams.Publisher;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

@Slf4j
@Component
public class LoggingFilter implements GlobalFilter, Ordered {

    @Override
    public int getOrder() {
        return -2;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {

        ServerHttpRequest request = exchange.getRequest();

        log.info("========== INCOMING REQUEST ==========");
        log.info("➡ Method: {}", request.getMethod());
        log.info("➡ URL: {}", request.getURI());
        log.info("➡ Headers: {}", request.getHeaders());

        // JOIN request body (read fully)
        return DataBufferUtils.join(request.getBody())
                .defaultIfEmpty(exchange.getResponse().bufferFactory().wrap(new byte[0]))
                .flatMap(buffer -> {

                    byte[] bytes = new byte[buffer.readableByteCount()];
                    buffer.read(bytes);

                    String bodyString = new String(bytes, StandardCharsets.UTF_8);
                    log.info("➡ Request Body: {}", bodyString);

                    // Must retain buffer, otherwise body disappears
                    DataBufferUtils.retain(buffer);

                    // Rebuild request with new body
                    ServerHttpRequest decoratedRequest = new ServerHttpRequestDecorator(request) {
                        @Override
                        public Flux<DataBuffer> getBody() {
                            return Flux.defer(() ->
                                    Flux.just(exchange.getResponse().bufferFactory().wrap(bytes)));
                        }
                    };

                    ServerHttpResponse decoratedResponse = decorateResponse(exchange);

                    return chain.filter(
                            exchange.mutate()
                                    .request(decoratedRequest)
                                    .response(decoratedResponse)
                                    .build()
                    ).doFinally(signal -> DataBufferUtils.release(buffer));
                });
    }

    private ServerHttpResponseDecorator decorateResponse(ServerWebExchange exchange) {
        ServerHttpResponse originalResponse = exchange.getResponse();

        return new ServerHttpResponseDecorator(originalResponse) {

            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {

                if (body instanceof Flux) {
                    Flux<? extends DataBuffer> fluxBody = Flux.from(body);

                    return super.writeWith(
                            fluxBody.map(dataBuffer -> {
                                byte[] content = new byte[dataBuffer.readableByteCount()];
                                dataBuffer.read(content);

                                String responseBody = new String(content, StandardCharsets.UTF_8);

                                log.info("========== OUTGOING RESPONSE ==========");
                                log.info("⬅ Status: {}", getStatusCode());
                                log.info("⬅ Headers: {}", getHeaders());
                                log.info("⬅ Response Body: {}", responseBody);

                                return bufferFactory().wrap(content);
                            })
                    );
                }

                return super.writeWith(body);
            }
        };
    }
}
