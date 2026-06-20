package com.arbitrage.monitor.stream;

import com.arbitrage.monitor.engine.PriceStreamAggregator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboundStreamHandler implements WebSocketHandler {

    private final PriceStreamAggregator engine;
    private final ObjectMapper mapper = new ObjectMapper(); // Simple JSON mapper

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        log.info("New UI Client Connected: {}", session.getId());

        // Connects the engine's Flux directly to the UI's WebSocket output stream
        return session.send(
                engine.getArbitrageStream()
                        .map(opportunity -> {
                            try {
                                return mapper.writeValueAsString(opportunity);
                            } catch (JsonProcessingException e) {
                                return "{}";
                            }
                        })
                        .map(jsonString -> session.textMessage(jsonString))
                        .doOnNext(msg -> log.debug("Pushed alert to UI"))
        ).and(session.receive().map(msg -> {
            // Unused - we only produce data, not consume from UI
            return msg.getPayloadAsText();
        })).doFinally(sig -> log.info("UI Client Disconnected: {}", session.getId()));
    }
}