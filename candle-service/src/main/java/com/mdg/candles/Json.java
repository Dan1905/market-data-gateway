package com.mdg.candles;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.io.IOException;

/** The one JSON mapper. Numbers stay BigDecimal both ways, as in the gateway. */
final class Json {

    static final ObjectMapper MAPPER = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            // Never a double on the way in: 0.1 + 0.2 must stay 0.3 in a candle's volume.
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            // Never scientific notation on the way out: 0.00000001, not 1E-8.
            .enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private Json() {
    }

    static Trade readTrade(byte[] value) throws IOException {
        if (value == null) {
            throw new IOException("empty record");
        }
        return MAPPER.readValue(value, Trade.class);
    }

    static String write(Candle candle) {
        try {
            return MAPPER.writeValueAsString(candle);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize " + candle.key().id(), e);
        }
    }
}
