package lab;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Ready-made: run time, throughput, latency and row size of finished runs, computed from their CSV files.
 * For runs with bills it also counts the bills of every provenance level.
 * Arguments: one or more output folders, for example out/p1-run1 out/p1-run2.
 */
public class CsvStats {
    private static final int CREATED_MS = 2;
    private static final int WRITTEN_MS = 3;
    private static final int LATENCY_MS = 4;
    private static final int LEVEL = 7;

    public static void main(String[] args) throws IOException {
        if (args.length == 0) {
            System.err.println("Give one or more output folders, for example: out/p1-run1 out/p1-run2");
            System.exit(1);
        }
        for (String folder : args) {
            System.out.println(folder + ": " + describe(Path.of(folder)));
        }
    }

    /** One line of results for one output folder. */
    static String describe(Path folder) throws IOException {
        if (!Files.isDirectory(folder)) {
            return "no such folder";
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> found = Files.newDirectoryStream(folder, "readings-*.csv")) {
            found.forEach(files::add);
        }
        if (files.isEmpty()) {
            return "no finished CSV file (an endless run does not leave one)";
        }
        if (files.stream().map(CsvStats::runId).distinct().count() > 1) {
            return "the folder holds several runs, use a new folder for every run";
        }

        long first = Long.MAX_VALUE, last = 0, rows = 0, bytes = 0, latencySum = 0, latencyMax = 0;
        Map<String, long[]> levels = new TreeMap<>();
        for (Path file : files) {
            try (BufferedReader reader = Files.newBufferedReader(file)) {
                for (String line = reader.readLine(); line != null; line = reader.readLine()) {
                    String[] column = line.split(",", -1);
                    first = Math.min(first, Long.parseLong(column[CREATED_MS]));
                    last = Math.max(last, Long.parseLong(column[WRITTEN_MS]));
                    long latency = Long.parseLong(column[LATENCY_MS]);
                    latencySum += latency;
                    latencyMax = Math.max(latencyMax, latency);
                    if (column.length > LEVEL) {
                        long[] billsAndBytes = levels.computeIfAbsent(column[LEVEL], level -> new long[2]);
                        billsAndBytes[0]++;
                        billsAndBytes[1] += line.length() + 1;
                    }
                    bytes += line.length() + 1;
                    rows++;
                }
            }
        }
        if (rows == 0) {
            return "the CSV file is empty";
        }
        double seconds = (last - first) / 1000.0;
        StringBuilder text = new StringBuilder(String.format(Locale.ROOT,
                "rows=%d time=%.2f s throughput=%.0f rec/s latency mean=%.0f max=%d ms row=%.1f bytes",
                rows, seconds, rows / seconds, (double) latencySum / rows, latencyMax, (double) bytes / rows));
        for (Map.Entry<String, long[]> level : levels.entrySet()) {
            long bills = level.getValue()[0];
            text.append(String.format(Locale.ROOT, "%n  %s: %d bills (%.1f %%), %.1f bytes per bill",
                    level.getKey(), bills, 100.0 * bills / rows, (double) level.getValue()[1] / bills));
        }
        return text.toString();
    }

    /** Flink splits a large result into files readings-<run id>-<number>.csv; the run id is common to them. */
    private static String runId(Path file) {
        String name = file.getFileName().toString();
        return name.substring(0, name.lastIndexOf('-'));
    }
}
