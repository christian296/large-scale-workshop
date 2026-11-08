package dht;

public class ChordFactory {
    public static Chord create(String name, int port) throws Exception {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();

        try {
            thread.setContextClassLoader(Chord.class.getClassLoader());
            return new Chord(name, port);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }
}
