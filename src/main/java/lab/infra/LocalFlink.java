package lab.infra;

import java.io.File;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Flink in local mode: the whole cluster runs inside this Java process. */
public class LocalFlink {
    /**
     * The web UI takes the first free port of this range. Another run that is still open, or one that
     * has just ended and is still closing, keeps 8081 busy for a while; the next run then takes 8082.
     */
    public static final int FIRST_WEB_UI_PORT = 8081;
    public static final int LAST_WEB_UI_PORT = 8090;

    private static final int CHECKPOINT_INTERVAL_MS = 5000;

    /** Creates the local environment with the web UI on the first free port from 8081 to 8090. */
    public static StreamExecutionEnvironment createEnvironment(Parameters params) {
        Configuration config = new Configuration();
        config.setString("rest.bind-port", FIRST_WEB_UI_PORT + "-" + LAST_WEB_UI_PORT);
        // The web UI answers only on this computer and accepts no uploaded programs.
        config.setString("rest.bind-address", "localhost");
        config.setString("web.submit.enable", "false");
        config.setString("metrics.fetcher.update-interval", "2000");
        // An error in an operator ends the job at once instead of restarting it again and again.
        config.setString("restart-strategy.type", "none");
        config.setString("taskmanager.network.memory.buffer-debloat.enabled", String.valueOf(params.debloat));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
        // The file sink finalises its files only on a checkpoint or at the end of the input.
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        if (!params.chain) {
            env.disableOperatorChaining();
        }
        return env;
    }

    /**
     * On Windows with JDK 17 Flink fails to start ("Unable to establish loopback connection") when the
     * temp folder is unusable for Unix domain sockets, so a short folder in the user home is used.
     */
    public static void useShortTempFolderForSockets() {
        String property = "jdk.net.unixdomain.tmpdir";
        if (System.getProperty(property) != null) {
            return;
        }
        File folder = new File(System.getProperty("user.home"), ".flink-lab-tmp");
        folder.mkdirs();
        System.setProperty(property, folder.getAbsolutePath());
    }
}
