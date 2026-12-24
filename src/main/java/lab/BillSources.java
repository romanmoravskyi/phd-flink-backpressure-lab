package lab;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Ready-made: unfolds the provenance of detailed bills into one line per reading and writes the file
 * sources.csv, which opens in a spreadsheet or in any language. Argument: the output folder of a run.
 */
public class BillSources {
    private static final int METER_ID = 0;
    private static final int BILL_SEQ = 1;
    private static final int LEVEL = 7;
    private static final int PROVENANCE = 8;

    public static void main(String[] args) throws IOException {
        if (args.length != 1 || !Files.isDirectory(Path.of(args[0]))) {
            System.err.println("Give the output folder of a run with bills, for example: out/step5");
            System.exit(1);
        }
        Path folder = Path.of(args[0]);
        Path result = folder.resolve("sources.csv");
        long readings = 0;
        try (DirectoryStream<Path> files = Files.newDirectoryStream(folder, "readings-*.csv");
                PrintStream output = new PrintStream(Files.newOutputStream(result), false, StandardCharsets.UTF_8)) {
            output.println("meterId,billSeq,seq,enrichSubtask,kwh,cost");
            for (Path file : files) {
                readings += unfold(file, output);
            }
        }
        System.out.println(readings + " readings of detailed bills are in " + result);
    }

    private static long unfold(Path file, PrintStream output) throws IOException {
        long readings = 0;
        try (BufferedReader reader = Files.newBufferedReader(file)) {
            for (String line = reader.readLine(); line != null; line = reader.readLine()) {
                String[] column = line.split(",", -1);
                if (column.length <= PROVENANCE || !column[LEVEL].equals("DETAILED")) {
                    continue;
                }
                for (String source : column[PROVENANCE].split(";")) {
                    output.println(column[METER_ID] + "," + column[BILL_SEQ] + "," + source.replace(':', ','));
                    readings++;
                }
            }
        }
        return readings;
    }
}
