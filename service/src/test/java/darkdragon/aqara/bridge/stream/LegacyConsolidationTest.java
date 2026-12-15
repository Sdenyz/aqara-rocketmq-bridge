package darkdragon.aqara.bridge.stream;

import darkdragon.aqara.bridge.model.AqaraEvent;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Characterization of the legacy contract, including a subscriber absent for both reports. */
class LegacyConsolidationTest {
    @ParameterizedTest
    @CsvSource({"leak,3.1.85,1,0", "lock,13.17.85,3,3", "hub,14.3.111,1,0"})
    void twoReportsBetweenPollsLeaveOnlyTheSecondForBothReaders(
            String subject, String resource, String before, String after) {
        var state = new EventBroadcaster();
        long connectedCursor = state.snapshot().cursor();
        state.publish(new AqaraEvent("resource_report", subject, resource, before, 100, 0, null, null, "a", null));
        state.publish(new AqaraEvent("resource_report", subject, resource, after, 100, 0, null, null, "b", null));

        var batch = state.batchSince(connectedCursor).orElseThrow();
        assertThat(batch.cursor()).isEqualTo(2);
        assertThat(batch.events()).extracting(AqaraEvent::msgId).containsExactly("b");
        assertThat(state.snapshot().events()).isEqualTo(batch.events());
    }
}
