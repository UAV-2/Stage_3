package es.ulpgc.bigdata.searchengine.tools;

import java.util.Arrays;

/**
 * Herramientas de los experimentos del Stage 3 (un solo jar, varios comandos):
 *
 *   java -jar tools/target/tools.jar pipeline   --worker URL --from 1 --count 100 --run-id R --out DIR
 *   java -jar tools/target/tools.jar load       --gateway URL --concurrency 1,4,16 --duration 30 --run-id R --out DIR
 *   java -jar tools/target/tools.jar expected   --corpus DIR --ids 1-100 --out expected.json
 *   java -jar tools/target/tools.jar verify     --gateway URL --worker URL --expected expected.json --corpus DIR --ids 1-100 --out DIR
 *   java -jar tools/target/tools.jar freshness  --gateway URL --worker URL --repeat 5 --run-id R --out DIR
 *   java -jar tools/target/tools.jar snapshot   --gateway URL --worker URL --out DIR/cluster.json
 *
 * Todos escriben CSV o JSON con el identificador de la ejecución (run id), para poder enlazar
 * cada cifra del informe con sus datos en bruto.
 */
public final class Tools {
    private Tools() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage();
            System.exit(2);
        }
        Args a = Args.parse(Arrays.copyOfRange(args, 1, args.length));
        int code = switch (args[0]) {
            case "pipeline" -> Pipeline.run(a);
            case "load" -> LoadGen.run(a);
            case "expected" -> Expected.run(a);
            case "verify" -> Verify.run(a);
            case "freshness" -> Freshness.run(a);
            case "snapshot" -> ClusterSnapshot.run(a);
            default -> {
                usage();
                yield 2;
            }
        };
        System.exit(code);
    }

    private static void usage() {
        System.err.println("""
                Uso: java -jar tools.jar <comando> [opciones]
                  pipeline   crea tareas de ingesta y mide ingesta e indexación hasta completarse
                  load       carga de búsquedas contra el gateway (clientes en bucle cerrado)
                  expected   resultados esperados de las consultas, calculados en local con el corpus
                  verify     compara respuestas, libros (sha256) e índice publicado con lo esperado
                  freshness  tiempo desde que se completa una actualización hasta que se ve al buscar
                  snapshot   guarda el estado del clúster (hosts, workers, roles, hilos, datos)
                Ver README.md y docs/experiments.md.""");
    }
}
