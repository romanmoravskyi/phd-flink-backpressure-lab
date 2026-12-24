package lab.infra;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import org.apache.flink.api.common.JobID;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Reads the metrics of every vertex of the job graph from the local Flink REST API and prints one
 * line per vertex: records out, rate, busy, backpressured and idle time since the previous poll.
 */
public class MetricsPoller {
    private static final String RECORDS_OUT = "numRecordsOut";
    // Total milliseconds from the start of the subtask. The ...PerSecond metrics of Flink are 60 s
    // averages and lag behind, so the shares are computed here from the difference between two polls.
    private static final String BUSY = "accumulateBusyTimeMs";
    private static final String BACKPRESSURED = "accumulateBackPressuredTimeMs";
    private static final String IDLE = "accumulateIdleTimeMs";
    private static final String METRIC_NAMES = String.join(",", RECORDS_OUT, BUSY, BACKPRESSURED, IDLE);
    private static final String FILE_STAGE = "file-sink";

    private final String jobUrl;
    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final ObjectMapper jsonParser = new ObjectMapper();
    private final long startedMs = System.currentTimeMillis();
    private final Map<String, Poll> previousPolls = new HashMap<>();
    private double largestBackpressure = Double.NaN;

    /** The counters of one vertex at one moment. */
    private static class Poll {
        double recordsOut;
        double busyMs;
        double backpressuredMs;
        double largestBackpressuredMs;
        double idleMs;
    }

    public MetricsPoller(String webUiUrl, JobID jobId) {
        this.jobUrl = webUiUrl + "/jobs/" + jobId;
    }

    /**
     * The address of the web UI of this run: the port from 8081 to 8090 whose REST API knows the job.
     * Returns 8081 if none answers within 10 s.
     */
    public static String findWebUiUrl(JobID jobId) throws InterruptedException {
        HttpClient client = HttpClient.newHttpClient();
        long deadlineMs = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadlineMs) {
            for (int port = LocalFlink.FIRST_WEB_UI_PORT; port <= LocalFlink.LAST_WEB_UI_PORT; port++) {
                String url = "http://localhost:" + port;
                HttpRequest request = HttpRequest.newBuilder(URI.create(url + "/jobs/" + jobId))
                        .timeout(Duration.ofSeconds(1)).build();
                try {
                    if (client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) {
                        return url;
                    }
                } catch (IOException noServerOnThisPort) {
                    // try the next port
                }
            }
            Thread.sleep(500);
        }
        return "http://localhost:" + LocalFlink.FIRST_WEB_UI_PORT;
    }

    /**
     * The largest share of time (0..1) that a subtask of any stage before the file spent under
     * backpressure between the last two polls. NaN when it is not known yet.
     */
    public double largestBackpressure() {
        return largestBackpressure;
    }

    /** The clock of every printed line. */
    public long secondsSinceStart() {
        return (System.currentTimeMillis() - startedMs) / 1000;
    }

    public void printHeader() {
        System.out.println("t_s;vertex;parallelism;recOutTotal;recOutPerSec;busyMsPerSec;backPressuredMsPerSec;idleMsPerSec");
    }

    /** Prints one line per vertex. Prints nothing if the REST API is not reachable (job just ended). */
    public void printSnapshot() {
        largestBackpressure = Double.NaN;
        try {
            for (JsonNode vertex : readJson(jobUrl).get("vertices")) {
                printVertex(vertex);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // The REST API stops together with the job, so the last poll of a run may fail.
        }
    }

    private void printVertex(JsonNode vertex) throws Exception {
        String vertexName = vertex.get("name").asText();
        int parallelism = vertex.get("parallelism").asInt();
        Map<String, JsonNode> metrics = readVertexMetrics(vertex.get("id").asText());

        Poll now = new Poll();
        now.recordsOut = metricValue(metrics, RECORDS_OUT, "sum");
        now.busyMs = metricValue(metrics, BUSY, "avg");
        now.backpressuredMs = metricValue(metrics, BACKPRESSURED, "avg");
        now.largestBackpressuredMs = metricValue(metrics, BACKPRESSURED, "max");
        now.idleMs = metricValue(metrics, IDLE, "avg");
        if (Double.isNaN(now.recordsOut) || Double.isNaN(now.busyMs)) {
            return; // the job is still starting, no metrics yet
        }
        Poll before = previousPolls.put(vertexName, now);
        if (before == null) {
            return; // nothing to compare with yet
        }
        // Flink refreshes its counters every 2 s, so the clock of this program does not match them. Busy,
        // backpressured and idle time add up to the whole time, and their sum is used as the clock.
        double passedMs = now.busyMs - before.busyMs + now.backpressuredMs - before.backpressuredMs
                + now.idleMs - before.idleMs;
        if (passedMs <= 0) {
            return; // the counters have not been refreshed since the previous poll
        }
        if (!vertexName.startsWith(FILE_STAGE)) {
            double share = perSecond(before.largestBackpressuredMs, now.largestBackpressuredMs, passedMs) / 1000;
            largestBackpressure = Double.isNaN(largestBackpressure) ? share : Math.max(largestBackpressure, share);
        }
        System.out.printf(Locale.ROOT, "%d;%s;%d;%.0f;%.0f;%.0f;%.0f;%.0f%n",
                secondsSinceStart(), vertexName, parallelism, now.recordsOut,
                (now.recordsOut - before.recordsOut) * 1000 / passedMs,
                perSecond(before.busyMs, now.busyMs, passedMs),
                perSecond(before.backpressuredMs, now.backpressuredMs, passedMs),
                perSecond(before.idleMs, now.idleMs, passedMs));
    }

    /** Milliseconds per second between two polls; one subtask may differ from the mean clock, hence the limit. */
    private static double perSecond(double beforeMs, double nowMs, double passedMs) {
        return Math.max(0, Math.min(1000, (nowMs - beforeMs) * 1000 / passedMs));
    }

    /** Returns the metrics of one vertex, aggregated over its subtasks, by metric name. */
    private Map<String, JsonNode> readVertexMetrics(String vertexId) throws Exception {
        JsonNode metricList = readJson(jobUrl + "/vertices/" + vertexId + "/subtasks/metrics?get=" + METRIC_NAMES);
        Map<String, JsonNode> metricsByName = new HashMap<>();
        for (JsonNode metric : metricList) {
            metricsByName.put(metric.get("id").asText(), metric);
        }
        return metricsByName;
    }

    /** aggregate is one of: min, max, avg, sum. */
    private static double metricValue(Map<String, JsonNode> metricsByName, String metricName, String aggregate) {
        JsonNode metric = metricsByName.get(metricName);
        if (metric == null || metric.get(aggregate) == null) {
            return Double.NaN;
        }
        return metric.get(aggregate).asDouble();
    }

    private JsonNode readJson(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5)).build();
        String body = httpClient.send(request, HttpResponse.BodyHandlers.ofString()).body();
        return jsonParser.readTree(body);
    }
}
