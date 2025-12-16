package effectivemobile.io;

import effectivemobile.model.KeyValue;

public final class LineParser {
    public static KeyValue parse(String line) {
        int tab = line.indexOf('\t');
        if (tab < 0) return null;
        return new KeyValue(line.substring(0, tab), line.substring(tab + 1));
    }
}
