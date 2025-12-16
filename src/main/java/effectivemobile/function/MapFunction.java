package effectivemobile.function;

import effectivemobile.model.KeyValue;

import java.util.List;

@FunctionalInterface
public interface MapFunction {

    List<KeyValue> map(String fileName, String content);
}
