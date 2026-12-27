package com.itplamen.digitalwallet.transfer.mapper;

import io.r2dbc.postgresql.codec.Json;
import lombok.RequiredArgsConstructor;
import org.mapstruct.Named;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
@RequiredArgsConstructor
public class JsonPayloadConverter {

    private final ObjectMapper objectMapper;

    @Named("toJson")
    public Json toJson(Object source) {
        try {
            return Json.of(objectMapper.writeValueAsString(source));
        } catch (JacksonException error) {
            throw new IllegalStateException("Failed to serialize " + source.getClass().getSimpleName() + " to outbox payload", error);
        }
    }
}
