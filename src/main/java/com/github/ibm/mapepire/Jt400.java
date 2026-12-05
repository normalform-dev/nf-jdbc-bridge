package com.github.ibm.mapepire;

/**
 * Tells whether the IBM Toolbox for Java (jt400) is on the classpath.
 * <p>
 * On IBM i jt400 is always present, because the server's build marks it {@code provided} and the system supplies
 * it. Off IBM i, a server that only talks to other engines through their own JDBC drivers can run without it, so
 * every code path that touches a {@code com.ibm.as400} class checks {@link #isAvailable()} first. The JVM resolves
 * a class reference when the instruction that uses it first runs, so a guarded reference never loads the class.
 */
public final class Jt400 {
    private static final boolean s_isAvailable = detect();

    private Jt400() {
    }

    private static boolean detect() {
        try {
            Class.forName("com.ibm.as400.access.AS400", false, Jt400.class.getClassLoader());
            return true;
        } catch (final ClassNotFoundException | LinkageError _e) {
            return false;
        }
    }

    /** @return {@code true} if the jt400 classes can be loaded */
    public static boolean isAvailable() {
        return s_isAvailable;
    }
}
