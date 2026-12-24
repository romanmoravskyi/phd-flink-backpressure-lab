package lab.infra;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import lab.simulator.MeterSimulator;

/**
 * Run parameters, given on the command line as name=value. A parameter that is not given keeps its
 * default. An unknown name or a wrong value stops the program with a message.
 */
public class Parameters {
    private static final String OUT_DEFAULT = "out/<date-time>";

    /** Name, default value and description of every parameter. */
    private static final String[][] KNOWN_PARAMETERS = {
        {"ratePerSec", "1000", "source rate, records per second; 0 = no limit"},
        {"records", "0", "number of records; 0 = endless stream that runs for <seconds>"},
        {"seconds", "30", "run time of an endless stream, seconds"},
        {"meters", "100", "number of different meters"},
        {"hotMeterShare", "0", "share of the records (0..1) that come from one meter"},
        {"partition", "even", "distribution before enrich: even | key (by meter id)"},
        {"validateDelayUs", "0", "delay per record in validate, microseconds"},
        {"enrichDelayUs", "5000", "delay per record in enrich, microseconds"},
        {"formatDelayUs", "0", "delay per record in format, microseconds"},
        {"validateParallelism", "1", "parallelism of validate"},
        {"enrichParallelism", "1", "parallelism of enrich"},
        {"formatParallelism", "1", "parallelism of format"},
        {"mode", "cpu", "how to delay: cpu (busy-wait, precise) | sleep (Thread.sleep)"},
        {"chain", "false", "true = let Flink chain operators into one task"},
        {"billReadings", "0", "readings in one bill; 0 = no bills, single readings are written"},
        {"billParallelism", "1", "parallelism of bill"},
        {"writeUsPerByte", "0", "time to write one byte of a bill, microseconds (model of slow storage)"},
        {"prov", "none", "provenance level of bills: none | summary | detailed | adaptive"},
        {"burstRate", "0", "source rate during the burst, records per second; 0 = no burst"},
        {"burstFrom", "0", "start of the burst, seconds"},
        {"burstTo", "0", "end of the burst, seconds"},
        {"case", "0", "the number your lecturer gave you, for the simulator; 0 = nothing is spoiled"},
        {"debloat", "true", "true = small network buffers, sized automatically; false = full size"},
        {"out", OUT_DEFAULT, "output folder"},
    };

    public final int ratePerSec;
    public final long records;
    public final int seconds;
    public final int meters;
    public final double hotMeterShare;
    public final boolean partitionByKey;
    public final long validateDelayUs;
    public final long enrichDelayUs;
    public final long formatDelayUs;
    public final int validateParallelism;
    public final int enrichParallelism;
    public final int formatParallelism;
    public final boolean busyWait;
    public final boolean chain;
    public final int billReadings;
    public final int billParallelism;
    public final int writeUsPerByte;
    public final String prov;
    public final int burstRate;
    public final int burstFrom;
    public final int burstTo;
    public final int caseNumber;
    public final boolean debloat;
    public final String out;

    private final Map<String, String> values;

    /** Reads the parameters. Throws IllegalArgumentException with a readable message on any mistake. */
    public static Parameters parse(String[] args) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String[] parameter : KNOWN_PARAMETERS) {
            values.put(parameter[0], parameter[1]);
        }
        for (String arg : args) {
            String[] nameAndValue = arg.split("=", 2);
            if (nameAndValue.length != 2 || nameAndValue[1].isEmpty()) {
                throw mistake("Expected name=value, got \"" + arg + "\"");
            }
            if (!values.containsKey(nameAndValue[0])) {
                throw mistake("Unknown parameter \"" + nameAndValue[0] + "\"");
            }
            values.put(nameAndValue[0], nameAndValue[1]);
        }
        return new Parameters(values);
    }

    private Parameters(Map<String, String> values) {
        this.values = values;
        ratePerSec = (int) wholeNumber("ratePerSec", 0);
        meters = (int) wholeNumber("meters", 1);
        hotMeterShare = share("hotMeterShare");
        partitionByKey = oneOf("partition", "even", "key").equals("key");
        validateDelayUs = wholeNumber("validateDelayUs", 0);
        enrichDelayUs = wholeNumber("enrichDelayUs", 0);
        formatDelayUs = wholeNumber("formatDelayUs", 0);
        validateParallelism = (int) wholeNumber("validateParallelism", 1);
        enrichParallelism = (int) wholeNumber("enrichParallelism", 1);
        formatParallelism = (int) wholeNumber("formatParallelism", 1);
        busyWait = oneOf("mode", "cpu", "sleep").equals("cpu");
        chain = oneOf("chain", "true", "false").equals("true");
        billReadings = (int) wholeNumber("billReadings", 0);
        billParallelism = (int) wholeNumber("billParallelism", 1);
        writeUsPerByte = (int) wholeNumber("writeUsPerByte", 0);
        prov = oneOf("prov", "none", "summary", "detailed", "adaptive");
        burstRate = (int) wholeNumber("burstRate", 0);
        burstFrom = (int) wholeNumber("burstFrom", 0);
        burstTo = (int) wholeNumber("burstTo", 0);
        caseNumber = (int) wholeNumber("case", 0);
        seconds = (int) wholeNumber("seconds", 1);
        checkBills();
        // A run with bills always ends by itself, so its file and control sum are complete.
        long givenRecords = wholeNumber("records", 0);
        records = hasBills() && givenRecords == 0 ? recordsIn(seconds) : givenRecords;
        debloat = oneOf("debloat", "true", "false").equals("true");
        out = values.get("out").equals(OUT_DEFAULT) ? "out/" + currentDateTime() : values.get("out");
    }

    public boolean hasBills() {
        return billReadings > 0;
    }

    /** Number of readings the meters send in the first given seconds of a run with bills. */
    private long recordsIn(int runSeconds) {
        long burstSeconds = burstRate == 0 ? 0 : burstTo - burstFrom;
        return ratePerSec * (runSeconds - burstSeconds) + burstRate * burstSeconds;
    }

    private void checkBills() {
        if (!hasBills() && (!prov.equals("none") || burstRate > 0 || caseNumber > 0)) {
            throw mistake("prov, burstRate and case work only with billReadings greater than 0");
        }
        if (hasBills() && ratePerSec == 0) {
            throw mistake("a run with bills needs ratePerSec greater than 0");
        }
        if (burstRate > 0 && !(burstFrom < burstTo && burstTo <= seconds)) {
            throw mistake("the burst needs burstFrom < burstTo <= seconds");
        }
    }

    /** True when the source produces a fixed number of records and the job then ends by itself. */
    public boolean isBounded() {
        return records > 0;
    }

    public MeterSimulator simulator() {
        return new MeterSimulator(caseNumber, enrichParallelism, meters, records);
    }

    /** The parameters of this run on one line, as they were understood by the program. */
    public String describe() {
        StringBuilder text = new StringBuilder("Run parameters:");
        values.forEach((name, value) -> text.append(' ').append(name).append('=').append(name.equals("out") ? out : value));
        return text.toString();
    }

    /** All parameters with their defaults, one per line. */
    public static String usage() {
        StringBuilder text = new StringBuilder("Parameters (name=value, separated by spaces):\n");
        for (String[] parameter : KNOWN_PARAMETERS) {
            text.append(String.format("  %-20s default %-16s %s%n", parameter[0], parameter[1], parameter[2]));
        }
        return text.toString();
    }

    private long wholeNumber(String name, long smallestAllowed) {
        String text = values.get(name);
        long number;
        try {
            number = Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw mistake(name + " must be a whole number, got \"" + text + "\"");
        }
        if (number < smallestAllowed || number > Integer.MAX_VALUE) {
            throw mistake(name + " must be between " + smallestAllowed + " and " + Integer.MAX_VALUE + ", got " + text);
        }
        return number;
    }

    private double share(String name) {
        String text = values.get(name);
        double number;
        try {
            number = Double.parseDouble(text);
        } catch (NumberFormatException e) {
            throw mistake(name + " must be a number, got \"" + text + "\"");
        }
        if (!(number >= 0 && number <= 1)) {
            throw mistake(name + " must be between 0 and 1, got " + text);
        }
        return number;
    }

    private String oneOf(String name, String... allowedValues) {
        String text = values.get(name);
        if (!List.of(allowedValues).contains(text)) {
            throw mistake(name + " must be one of " + String.join(" | ", allowedValues) + ", got \"" + text + "\"");
        }
        return text;
    }

    private static IllegalArgumentException mistake(String message) {
        return new IllegalArgumentException(message + "\n\n" + usage());
    }

    private static String currentDateTime() {
        return LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
    }
}
