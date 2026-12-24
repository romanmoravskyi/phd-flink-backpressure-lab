package lab.infra;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/** Copies everything the program prints to the file run.log in the output folder of the run. */
public class RunLog {
    private static final String FILE_NAME = "run.log";

    public static void start(String outputFolder) throws IOException {
        Path folder = Path.of(outputFolder);
        Files.createDirectories(folder);
        PrintStream console = System.out;
        PrintStream file = new PrintStream(
                Files.newOutputStream(folder.resolve(FILE_NAME)), true, StandardCharsets.UTF_8);
        System.setOut(new PrintStream(new OutputStream() {
            @Override
            public void write(int b) {
                console.write(b);
                file.write(b);
            }

            @Override
            public void write(byte[] bytes, int offset, int length) {
                console.write(bytes, offset, length);
                file.write(bytes, offset, length);
            }

            @Override
            public void flush() {
                console.flush();
                file.flush();
            }
        }, true));
    }
}
