package io.github.pabloterrobav.avrorollout.notify;

/** Canal de entrega. La implementación real (chat, email, Jira) depende de cada organización; el lab usa un buzón local. */
public interface Channel {
    String name();

    /** @return dónde quedó entregada (fichero, URL del mensaje...); lanza si no se pudo entregar */
    String deliver(String recipient, String title, String text) throws Exception;
}
