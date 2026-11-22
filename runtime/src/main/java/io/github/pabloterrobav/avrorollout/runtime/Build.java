package io.github.pabloterrobav.avrorollout.runtime;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/** Versión de los componentes, la del {@code pom.xml}; va en la cabecera de cada evento ({@code source.version}). */
public final class Build {

    public static final String VERSION = load();

    private Build() {
    }

    private static String load() {
        try (InputStream in = Build.class.getResourceAsStream("build.properties")) {
            Properties p = new Properties();
            if (in != null) {
                p.load(in);
            }
            String v = p.getProperty("version");
            return v == null || v.startsWith("$") ? "dev" : v;
        } catch (IOException e) {
            return "dev";
        }
    }
}
