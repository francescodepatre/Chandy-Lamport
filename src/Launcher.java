import java.util.*;

public class Launcher {
    public static void main(String[] args) throws Exception {
        int numNodes = args.length > 0 ? Integer.parseInt(args[0]) : 5;
        int numSnapshots = args.length > 1 ? Integer.parseInt(args[1]) : 3;
        int basePort = 7000;

        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= numNodes; i++) {
            if (i > 1) sb.append(",");
            sb.append(i).append(":localhost:").append(basePort + i);
        }
        Map<Integer, NodeInfo> members = Node.parseMembership(sb.toString());

        System.out.println("avvio algoritmo di Chandy-Lamport con " + numNodes + " nodi, " + numSnapshots + " snapshot richiesti.");

        List<Thread> threads = new ArrayList<>();
        for (int i = 1; i <= numNodes; i++) {
            final int id = i;
            Thread t = new Thread(() -> {
                try {
                    new Node(id, members, numSnapshots).start();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }, "nodo-" + i);
            threads.add(t);
            t.start();
            Thread.sleep(100);
        }

        for (Thread t : threads) t.join();
        System.out.println("Chandy-Lamport terminato\ntutti gli snapshot richiesti sono stati completati");
    }
}