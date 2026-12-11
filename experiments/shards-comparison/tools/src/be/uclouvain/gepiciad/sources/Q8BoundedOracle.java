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

/** Bounded relational oracle retaining only persons from one event-time window.
 * Requires monotonic generated timestamps; checks this and fails rather than
 * silently using that optimization if a generator/config change violates it.
 */
public final class Q8BoundedOracle {
    private static final GeneratorConfig GENERATOR = new GeneratorConfig(
            NexmarkConfiguration.DEFAULT, 1, 1000L, 0, 1);

    private static long timestamp(long index) {
        return GENERATOR.timestampAndInterEventDelayUsForEvent(
                GENERATOR.nextEventNumber(index)).getKey();
    }

    private static long id(long index) {
        return GENERATOR.firstEventId + GENERATOR.nextAdjustedEventNumber(index);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) throw new IllegalArgumentException(
                "plan personParallelism auctionParallelism windowSeconds output.tsv");
        int pp = Integer.parseInt(args[1]), ap = Integer.parseInt(args[2]);
        int seconds = Integer.parseInt(args[3]);
        if (pp <= 0 || ap <= 0 || seconds <= 0) throw new IllegalArgumentException("positive parameters required");
        long totalPersons = Math.multiplyExact(new Q8InputPlan(args[0], 1, true).endOffset, pp);
        long totalAuctions = Math.multiplyExact(new Q8InputPlan(args[0], 1, false).endOffset, ap);
        long windowMillis = seconds * 1000L;
        long nextPerson = 0, previousPersonTimestamp = Long.MIN_VALUE;
        long previousAuctionTimestamp = Long.MIN_VALUE, loadedWindow = Long.MIN_VALUE;
        Map<Long, List<Person>> persons = new HashMap<>();
        try (PrintWriter output = new PrintWriter(new BufferedWriter(new OutputStreamWriter(
                new FileOutputStream(args[4]), StandardCharsets.UTF_8)))) {
            for (long index = 0; index < totalAuctions; index++) {
                long timestamp = timestamp(index);
                if (timestamp < previousAuctionTimestamp) throw new IllegalStateException("Nonmonotonic auction timestamps");
                previousAuctionTimestamp = timestamp;
                long window = Math.floorDiv(timestamp, windowMillis);
                if (window != loadedWindow) {
                    persons.clear();
                    loadedWindow = window;
                    while (nextPerson < totalPersons) {
                        long personTimestamp = timestamp(nextPerson);
                        if (personTimestamp < previousPersonTimestamp) throw new IllegalStateException("Nonmonotonic person timestamps");
                        long personWindow = Math.floorDiv(personTimestamp, windowMillis);
                        if (personWindow > window) break;
                        previousPersonTimestamp = personTimestamp;
                        if (personWindow == window) {
                            long personId = id(nextPerson);
                            Person person = PersonGenerator.nextPerson(personId, new Random(personId), personTimestamp, GENERATOR);
                            persons.computeIfAbsent(person.id, ignored -> new ArrayList<>()).add(person);
                        }
                        nextPerson++;
                    }
                }
                long auctionId = id(index);
                Auction auction = AuctionGenerator.nextAuction(index, auctionId, new Random(auctionId), timestamp, GENERATOR);
                for (Person person : persons.getOrDefault(auction.seller, Collections.emptyList())) {
                    output.println(Q8Oracle.row(person, auction, seconds));
                }
            }
            if (output.checkError()) throw new IOException("Oracle output write failed");
        }
    }
}
