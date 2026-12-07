package com.tongji.knowpost.api;

import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@Profile("no-ai")
@RequestMapping("/api/v1/knowposts")
public class DisabledKnowPostRagController {

    @GetMapping(value = "/{id}/qa/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> qaStream() {
        return Flux.just(ServerSentEvent.builder("当前环境未启用 AI 问答。").event("unavailable").build());
    }
}
