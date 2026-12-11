package tpf;

import java.util.*;

public final class PlacementExp5 {
    public static void main(String[] args) {
        Placement p = new Placement(Wire.ALFA, Wire.MARGEM_BYTES);
        List<Placement.Candidate> cands = List.of(
                new Placement.Candidate("A", 8_388_608L),
                new Placement.Candidate("B", 4_194_304L),
                new Placement.Candidate("C", 2_097_152L),
                new Placement.Candidate("D", 2_097_152L)
        );
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (var c : cands) counts.put(c.id, 0);
        for (int i = 0; i < 1000; i++) {
            String cid = Wire.sha256Hex(Wire.utf8("chunk-" + i));
            for (String id : p.choose(cid, 4096, 3, cands, Set.of())) counts.merge(id, 1, Integer::sum);
        }
        System.out.println("Distribuicao 1000 chunks (alfa=" + Wire.ALFA + "): " + counts);
    }
}