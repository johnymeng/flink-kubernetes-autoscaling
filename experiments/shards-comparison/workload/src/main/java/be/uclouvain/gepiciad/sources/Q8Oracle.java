package be.uclouvain.gepiciad.sources;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.model.Person;
import org.apache.beam.sdk.nexmark.sources.generator.GeneratorConfig;
import org.apache.beam.sdk.nexmark.sources.generator.model.AuctionGenerator;
import org.apache.beam.sdk.nexmark.sources.generator.model.PersonGenerator;

/** Independent bounded relational join; deliberately contains no Flink state/window code. */
public final class Q8Oracle {
    public static String row(Person p, Auction a, int seconds) {
        long window = Math.floorDiv(p.dateTime, seconds * 1000L) * seconds * 1000L;
        return window + "\t" + p.id + "\t" + a.id + "\t"
                + Base64.getEncoder().encodeToString(p.name.getBytes(StandardCharsets.UTF_8))
                + "\t" + a.reserve;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) throw new IllegalArgumentException(
                "plan personParallelism auctionParallelism windowSeconds output.tsv");
        int pp = Integer.parseInt(args[1]), ap = Integer.parseInt(args[2]);
        int seconds = Integer.parseInt(args[3]);
        if (pp <= 0 || ap <= 0 || seconds <= 0) throw new IllegalArgumentException("positive parameters required");
        Q8InputPlan persons = new Q8InputPlan(args[0], 1, true);
        Q8InputPlan auctions = new Q8InputPlan(args[0], 1, false);
        GeneratorConfig generator = new GeneratorConfig(NexmarkConfiguration.DEFAULT, 1, 1000L, 0, 1);
        Map<String, List<Person>> keyed = new HashMap<>();
        for (long index = 0; index < Math.multiplyExact(persons.endOffset, pp); index++) {
            long id = generator.firstEventId + generator.nextAdjustedEventNumber(index);
            long timestamp = generator.timestampAndInterEventDelayUsForEvent(generator.nextEventNumber(index)).getKey();
            Person p = PersonGenerator.nextPerson(id, new Random(id), timestamp, generator);
            String key = Math.floorDiv(timestamp, seconds * 1000L) + "/" + p.id;
            keyed.computeIfAbsent(key, ignored -> new ArrayList<>()).add(p);
        }
        try (PrintWriter out = new PrintWriter(new OutputStreamWriter(new FileOutputStream(args[4]), StandardCharsets.UTF_8))) {
            for (long index = 0; index < Math.multiplyExact(auctions.endOffset, ap); index++) {
                long id = generator.firstEventId + generator.nextAdjustedEventNumber(index);
                long timestamp = generator.timestampAndInterEventDelayUsForEvent(generator.nextEventNumber(index)).getKey();
                Auction a = AuctionGenerator.nextAuction(index, id, new Random(id), timestamp, generator);
                String key = Math.floorDiv(timestamp, seconds * 1000L) + "/" + a.seller;
                for (Person p : keyed.getOrDefault(key, Collections.emptyList())) out.println(row(p, a, seconds));
            }
            if (out.checkError()) throw new IOException("Failed writing oracle");
        }
    }
}
