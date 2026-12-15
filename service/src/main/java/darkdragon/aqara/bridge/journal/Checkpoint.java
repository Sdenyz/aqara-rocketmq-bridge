package darkdragon.aqara.bridge.journal;

import java.util.UUID;

/** The random witness distinguishes divergent histories even if a restored DB reuses a cursor. */
public record Checkpoint(String stream, String generation, long cursor, String witness) {
    public String encode() {
        return String.join(":", stream, generation, Long.toString(cursor), witness);
    }

    public static Checkpoint parse(String id) {
        if (id.length() > 130) {
            throw new IllegalArgumentException();
        }
        String[] fields = id.split(":", -1);
        if (fields.length != 4) {
            throw new IllegalArgumentException();
        }
        Checkpoint result = new Checkpoint(UUID.fromString(fields[0]).toString(),
                UUID.fromString(fields[1]).toString(), Long.parseLong(fields[2]), UUID.fromString(fields[3]).toString());
        if (result.cursor < 0 || !result.encode().equals(id)) {
            throw new IllegalArgumentException();
        }
        return result;
    }
}
