package es.ulpgc.bigdata.searchengine.tools;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Opciones "--clave valor" de la línea de comandos. */
final class Args {
    private final Map<String, String> values = new HashMap<>();

    static Args parse(String[] args) {
        Args a = new Args();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--")) throw new IllegalArgumentException("Opción inesperada: " + args[i]);
            String key = args[i].substring(2);
            String value = i + 1 < args.length && !args[i + 1].startsWith("--") ? args[++i] : "true";
            a.values.put(key, value);
        }
        return a;
    }

    String str(String key, String def) {
        return values.getOrDefault(key, def);
    }

    String required(String key) {
        String v = values.get(key);
        if (v == null) throw new IllegalArgumentException("Falta --" + key);
        return v;
    }

    int integer(String key, int def) {
        return values.containsKey(key) ? Integer.parseInt(values.get(key)) : def;
    }

    boolean flag(String key) {
        return "true".equals(values.get(key));
    }

    Path path(String key, String def) {
        return Path.of(str(key, def));
    }

    List<Integer> ints(String key, String def) {
        List<Integer> out = new ArrayList<>();
        for (String s : str(key, def).split(",")) if (!s.isBlank()) out.add(Integer.parseInt(s.trim()));
        return out;
    }

    /** Lista de ids: "1-100", "1,5,9" o una mezcla "1-10,20". */
    List<Integer> ids(String key, String def) {
        List<Integer> out = new ArrayList<>();
        for (String part : str(key, def).split(",")) {
            part = part.trim();
            if (part.isEmpty()) continue;
            if (part.contains("-")) {
                String[] r = part.split("-");
                for (int i = Integer.parseInt(r[0]); i <= Integer.parseInt(r[1]); i++) out.add(i);
            } else {
                out.add(Integer.parseInt(part));
            }
        }
        return out;
    }

    String runId(String prefix) {
        return str("run-id", prefix + "-" + System.currentTimeMillis());
    }
}
