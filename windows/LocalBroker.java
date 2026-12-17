import java.io.File;
public class LocalBroker {
    public static void main(String[] args) throws Exception {
        Thread shutdown = new Thread(() -> {
            while (!new File(args[1]).exists()) {
                try {Thread.sleep(500);} catch (InterruptedException ignored) {return;}
            }
            System.exit(0);
        });
        shutdown.setDaemon(true);
        shutdown.start();
        Class.forName("kafka.Kafka").getMethod("main",String[].class)
            .invoke(null,(Object)new String[]{args[0]});
    }
}
