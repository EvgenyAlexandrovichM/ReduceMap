package effectivemobile.io;

import effectivemobile.model.KeyValue;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class FileUtils {
    public static List<KeyValue> readKeyValues(Path path) throws IOException {
        List<KeyValue> result = new ArrayList<>();
        try (BufferedReader br = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = br.readLine()) != null) {
                KeyValue kv = LineParser.parse(line);
                if (kv != null) result.add(kv);
            }
        }
        return result;
    }
}
