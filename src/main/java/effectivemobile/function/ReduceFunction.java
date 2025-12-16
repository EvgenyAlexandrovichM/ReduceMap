package effectivemobile.function;

import java.util.List;

@FunctionalInterface
public interface ReduceFunction {

    String reduce(String key, List<String> values);
}
