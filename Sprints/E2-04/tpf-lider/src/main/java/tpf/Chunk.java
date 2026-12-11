package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

public final class Chunk {

    public static final class LogEntry {
        public final long lsn;
        public final long timestamp;
        public final String autor;
        public final String canal;
        public final String textoB64;

        public LogEntry(long lsn, long timestamp, String autor, String canal, String textoB64) {
            this.lsn = lsn;
            this.timestamp = timestamp;
            this.autor = autor.replace(';', ',').replace('\n', ' ');
            this.canal = canal.replace(';', ',').replace('\n', ' ');
            this.textoB64 = textoB64;
        }

        public String toLogLine() {
            return lsn + ";" + timestamp + ";" + autor + ";" + canal + ";" + textoB64;
        }

        public static LogEntry fromLogLine(String line) {
            String[] p = line.split(";", 5);
            if (p.length < 5) return null;
            return new LogEntry(Long.parseLong(p[0]), Long.parseLong(p[1]), p[2], p[3], p[4]);
        }

        public String textoClaro() {
            try {
                return new String(Base64.getDecoder().decode(textoB64), StandardCharsets.UTF_8);
            } catch (Exception e) {
                return "";
            }
        }
    }

    public static byte[] pack(List<LogEntry> entries, int padBytes) {
        StringBuilder sb = new StringBuilder();
        for (LogEntry e : entries) sb.append(e.toLogLine()).append('\n');
        byte[] raw = sb.toString().getBytes(StandardCharsets.UTF_8);
        int totalRaw = 4 + raw.length;
        int paddedLen = ((totalRaw + padBytes - 1) / padBytes) * padBytes;
        ByteBuffer bb = ByteBuffer.allocate(paddedLen);
        bb.putInt(raw.length);
        bb.put(raw);
        return bb.array();
    }

    public static List<LogEntry> unpack(byte[] padded) {
        List<LogEntry> out = new ArrayList<>();
        if (padded == null || padded.length < 4) return out;
        int len = ByteBuffer.wrap(padded, 0, 4).getInt();
        if (len < 0 || 4 + len > padded.length) return out;
        String text = new String(padded, 4, len, StandardCharsets.UTF_8);
        for (String line : text.split("\n")) {
            if (line.isBlank()) continue;
            LogEntry le = LogEntry.fromLogLine(line);
            if (le != null) out.add(le);
        }
        return out;
    }
}