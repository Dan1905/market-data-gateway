package com.mdg.candles;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Every example message in the gateway's published contract must be readable here, with its
 * eventId matching the recipe the contract documents. If the gateway's contract changes in a
 * way this consumer cannot read, this fails in the same build.
 */
class ContractExamplesTest {

    private static final Path CONTRACT = Path.of("..", "src", "main", "resources", "static", "asyncapi.yaml");

    @Test
    void everyExampleInTheGatewayContractIsAValidTrade() throws Exception {
        // Absent only when this module is built on its own (the Docker image build).
        assumeTrue(Files.exists(CONTRACT), "gateway contract not next to this module");

        ObjectMapper yaml = YAMLMapper.builder().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build();
        JsonNode examples = yaml.readTree(CONTRACT.toFile())
                .at("/components/messages/CanonicalTradeEvent/examples");

        List<Trade> trades = new ArrayList<>();
        for (JsonNode example : examples) {
            byte[] json = Json.MAPPER.writeValueAsBytes(example.get("payload"));
            trades.add(Json.readTrade(json));
        }

        assertThat(trades).hasSizeGreaterThanOrEqualTo(3);
        for (Trade t : trades) {
            assertThat(t.id()).isEqualTo(UUID.fromString(Trades.eventId(t.exchange(), t.venueSymbol(), t.tradeId())));
        }
    }
}
