package lab.infra;

import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;

/** The ready-made sink: writes every line to files readings-*.csv directly in the output folder. */
public class CsvFileSink {

    public static FileSink<String> create(String outputFolder) {
        OutputFileConfig fileNames = OutputFileConfig.builder()
                .withPartPrefix("readings")
                .withPartSuffix(".csv")
                .build();
        return FileSink.forRowFormat(new Path(outputFolder), new SimpleStringEncoder<String>("UTF-8"))
                .withBucketAssigner(new BasePathBucketAssigner<>())
                .withOutputFileConfig(fileNames)
                .build();
    }
}
