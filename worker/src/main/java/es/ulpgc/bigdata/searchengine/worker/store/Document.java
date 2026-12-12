package es.ulpgc.bigdata.searchengine.worker.store;

import java.io.Serializable;

/**
 * Un libro ya descargado y separado en header y body. Vive en el mapa "documents" de
 * Hazelcast (con copia de seguridad en otro nodo), así que cualquier indexador de cualquier
 * máquina lo puede leer sin copiar ficheros a mano.
 *
 * sha256 es el del fichero original descargado: sirve para comprobar la integridad de los
 * datos después de una caída.
 */
public final class Document implements Serializable {
    public int bookId;
    public String header;
    public String body;
    public String sha256;
    public long bytes;
    public String ingestedBy;
    public String ingestedHost;
    public long ingestedAt;
}
