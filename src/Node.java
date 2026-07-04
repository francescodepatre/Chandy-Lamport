import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class Node {

    private final int myId;
    private final Map<Integer, NodeInfo> members;
    private final int totalNodes;
    private final int numSnapshots;

    private static final int INITIATOR_ID = 1;
    private static final int INITIAL_BALANCE = 1000;
    private static final long STARTUP_GRACE_MS = 3000;

    private volatile boolean running = true;
    private volatile int balance = INITIAL_BALANCE;

    private volatile ServerSocket serverSocket;
    private final Set<Socket> activeSockets = ConcurrentHashMap.newKeySet();
    private final Map<Integer, PrintWriter> channelOut = new ConcurrentHashMap<>();
    private final ExecutorService handlerPool = Executors.newCachedThreadPool();
    private final Random random = new Random();
    private final CountDownLatch terminationLatch = new CountDownLatch(1);

    private enum ChannelStatus { NOT_RECORDING, RECORDING, DONE }

    private final Object snapshotLock = new Object();
    private Integer currentSnapshotId = null;
    private int recordedLocalState = 0;
    private final Map<Integer, ChannelStatus> channelStatus = new HashMap<>();
    private final Map<Integer, Integer> channelRecordedAmount = new HashMap<>();
    private int channelsStillRecording = 0;

    private record LocalSnapshotReport(int nodeId, int localState, Map<Integer, Integer> channelStates) {
    }

    private final Map<Integer, Map<Integer, LocalSnapshotReport>> collectedReports = new ConcurrentHashMap<>();
    private final Map<Integer, CountDownLatch> snapshotDoneLatches = new ConcurrentHashMap<>();

    public Node(int myId, Map<Integer, NodeInfo> members, int numSnapshots) {
        this.myId = myId;
        this.members = members;
        this.totalNodes = members.size();
        this.numSnapshots = numSnapshots;
    }

    public void start() throws IOException {
        openServerSocket();
        connectToAllPeers();

        Thread traffic = new Thread(this::trafficLoop, "nodo-" + myId + "-traffico");
        traffic.setDaemon(true);
        traffic.start();

        if (myId == INITIATOR_ID) {
            Thread initiatorThread = new Thread(this::initiatorLoop, "nodo-" + myId + "-initiator");
            initiatorThread.start();
        }

        log("Avviato con " + balance + " token iniziali. nodi totali: " + totalNodes + ".");

        try {
            terminationLatch.await();
        } catch (InterruptedException ignored) {
        }
        shutdown();
    }

    private void openServerSocket() throws IOException {
        serverSocket = new ServerSocket(members.get(myId).port());
        Thread accept = new Thread(this::acceptLoop, "nodo-" + myId + "-accept");
        accept.setDaemon(true);
        accept.start();
    }

    private void acceptLoop() {
        ServerSocket ss = serverSocket;
        while (running) {
            try {
                Socket s = ss.accept();
                activeSockets.add(s);
                handlerPool.submit(() -> handleConnection(s));
            } catch (IOException e) {
                return;
            }
        }
    }

    private void shutdown() {
        running = false;
        handlerPool.shutdownNow();
        try { serverSocket.close(); } catch (IOException ignored) {}
        for (PrintWriter out : channelOut.values()) out.close();
        for (Socket s : activeSockets) { try { s.close(); } catch (IOException ignored) {} }
        log("modo terminato. token: " + balance);
    }


    private void handleConnection(Socket s) {
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
            String first = in.readLine();
            if (first == null) return;

            if (first.startsWith("HELLO:")) {
                int peerId = Integer.parseInt(first.split(":")[1]);
                channelLoop(peerId, in);
            } else {
                handleControlMessage(first);
            }
        } catch (Exception ignored) {
        } finally {
            activeSockets.remove(s);
            try { s.close(); } catch (IOException ignored) {}
        }
    }

    private void handleControlMessage(String line) {
        String[] parts = line.split(":");
        String type = parts[0];
        switch (type) {
            case "report" -> onReportReceived(line);
            case "terminate" -> onTerminate();
            default -> log("messaggio di controllo sconosciuto: " + line);
        }
    }

    private void channelLoop(int peerId, BufferedReader in) throws IOException {
        String line;
        while (running && (line = in.readLine()) != null) {
            String[] parts = line.split(":");
            switch (parts[0]) {
                case "token" -> onTokenReceived(peerId, Integer.parseInt(parts[1]));
                case "marker" -> onMarkerReceived(peerId, Integer.parseInt(parts[1]));
                default -> log("messaggio sconosciuto sul canale dal nodo " + peerId + ": " + line);
            }
        }
    }

    private void connectToAllPeers() {
        for (int id : members.keySet()) {
            if (id == myId) continue;
            handlerPool.submit(() -> connectToPeer(id));
        }
    }

    private void connectToPeer(int id) {
        while (running) {
            try {
                Socket s = connectTo(id, 2000);
                activeSockets.add(s);
                PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                out.println("hello:" + myId);
                channelOut.put(id, out);
                log("canale verso il nodo " + id + " stabilito.");
                return;
            } catch (IOException e) {
                sleepQuiet(300);
            }
        }
    }

    private void trafficLoop() {
        sleepQuiet(500);
        List<Integer> peers = members.keySet().stream().filter(id -> id != myId).toList();
        int sent = 0;
        while (running) {
            sleepRandom(150, 400);
            if (!running) break;
            int peer = peers.get(random.nextInt(peers.size()));
            int amount = balance > 0 ? 1 + random.nextInt(Math.min(30, balance)) : 0;
            if (amount == 0) continue;
            sendToken(peer, amount);
            sent++;
            if (sent % 20 == 0) {
                log("token: " + balance + "(inviati " + sent + " trasferimenti finora).");
            }
        }
    }

    private void sendToken(int peerId, int amount) {
        PrintWriter out = channelOut.get(peerId);
        if (out == null) return;
        balance -= amount;
    }

    private void onTokenReceived(int fromId, int amount) {
        balance += amount;
        synchronized (snapshotLock) {
            if (channelStatus.get(fromId) == ChannelStatus.RECORDING) {
                channelRecordedAmount.merge(fromId, amount, Integer::sum);
            }
        }
    }

    private void initiateSnapshot(int snapshotId) {
        synchronized (snapshotLock) {
            currentSnapshotId = snapshotId;
            recordedLocalState = balance;
            channelsStillRecording = 0;
            for (int peer : members.keySet()) {
                if (peer == myId) continue;
                channelStatus.put(peer, ChannelStatus.RECORDING);
                channelRecordedAmount.put(peer, 0);
                channelsStillRecording++;
            }
        }
        log("avvio snapshot #" + snapshotId + ". stato locale registrato: " + recordedLocalState);
        broadcastMarker(snapshotId);
        checkSnapshotComplete(snapshotId);
    }

    private void onMarkerReceived(int fromId, int snapshotId) {
        boolean isFirstMarkerForThisSnapshot;
        synchronized (snapshotLock) {
            isFirstMarkerForThisSnapshot = (currentSnapshotId == null || currentSnapshotId != snapshotId);
            if (isFirstMarkerForThisSnapshot) {
                currentSnapshotId = snapshotId;
                recordedLocalState = balance;
                channelsStillRecording = 0;
                for (int peer : members.keySet()) {
                    if (peer == myId) continue;
                    if (peer == fromId) {
                        channelStatus.put(peer, ChannelStatus.DONE);
                        channelRecordedAmount.put(peer, 0);
                    } else {
                        channelStatus.put(peer, ChannelStatus.RECORDING);
                        channelRecordedAmount.put(peer, 0);
                        channelsStillRecording++;
                    }
                }
            } else if (channelStatus.get(fromId) == ChannelStatus.RECORDING) {
                channelStatus.put(fromId, ChannelStatus.DONE);
                channelsStillRecording--;
            }
        }

        if (isFirstMarkerForThisSnapshot) {
            log("primo marker dello snapshot #" + snapshotId + " ricevuto dal nodo " + fromId
                    + ". Stato locale registrato: " + recordedLocalState);
            broadcastMarker(snapshotId);
        } else {
            log("canale dal nodo " + fromId + " chiuso per lo snapshot #" + snapshotId + ".");
        }

        checkSnapshotComplete(snapshotId);
    }

    private void broadcastMarker(int snapshotId) {
        for (int peer : members.keySet()) {
            if (peer == myId) continue;
            PrintWriter out = channelOut.get(peer);
            if (out != null) out.println("marker:" + snapshotId);
        }
    }

    private void checkSnapshotComplete(int snapshotId) {
        int finalLocalState;
        Map<Integer, Integer> finalChannelStates;
        synchronized (snapshotLock) {
            if (currentSnapshotId == null || currentSnapshotId != snapshotId || channelsStillRecording > 0) {
                return;
            }
            finalLocalState = recordedLocalState;
            finalChannelStates = new HashMap<>(channelRecordedAmount);
            currentSnapshotId = null; // libero per il prossimo snapshot
        }
        log("snapshot locale #" + snapshotId + " completato: stato=" + finalLocalState
                + ", canali=" + finalChannelStates + ".");
        reportSnapshot(snapshotId, finalLocalState, finalChannelStates);
    }

    private void reportSnapshot(int snapshotId, int localState, Map<Integer, Integer> channelStates) {
        String payload = "report:" + snapshotId + ":" + myId + ":" + localState + ":" + serializeChannels(channelStates);
        if (myId == INITIATOR_ID) {
            onReportReceived(payload);
            return;
        }
        try (Socket s = connectTo(INITIATOR_ID, 2000)) {
            new PrintWriter(s.getOutputStream(), true).println(payload);
        } catch (IOException e) {
            log("impossibile inviare all'initiator il report dello snapshot #" + snapshotId + ": " + e.getMessage());
        }
    }

    private String serializeChannels(Map<Integer, Integer> channelStates) {
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (var entry : channelStates.entrySet()) {
            if (!first) sb.append(";");
            sb.append(entry.getKey()).append("=").append(entry.getValue());
            first = false;
        }
        return sb.toString();
    }

    private Map<Integer, Integer> deserializeChannels(String s) {
        Map<Integer, Integer> map = new HashMap<>();
        if (s.isEmpty()) return map;
        for (String part : s.split(";")) {
            String[] kv = part.split("=");
            map.put(Integer.parseInt(kv[0]), Integer.parseInt(kv[1]));
        }
        return map;
    }

    private void onReportReceived(String line) {
        String[] parts = line.split(":");
        int snapshotId = Integer.parseInt(parts[1]);
        int nodeId = Integer.parseInt(parts[2]);
        int localState = Integer.parseInt(parts[3]);
        Map<Integer, Integer> channelStates = deserializeChannels(parts.length > 4 ? parts[4] : "");

        Map<Integer, LocalSnapshotReport> reportsForSnapshot =
                collectedReports.computeIfAbsent(snapshotId, k -> new ConcurrentHashMap<>());
        reportsForSnapshot.put(nodeId, new LocalSnapshotReport(nodeId, localState, channelStates));
        log("ricevuto il report dello snapshot #" + snapshotId + " dal nodo " + nodeId + " (" + reportsForSnapshot.size() + "/" + totalNodes + ").");

        if (reportsForSnapshot.size() >= totalNodes) {
            assembleGlobalSnapshot(snapshotId, reportsForSnapshot);
            CountDownLatch latch = snapshotDoneLatches.get(snapshotId);
            if (latch != null) latch.countDown();
        }
    }

    private void assembleGlobalSnapshot(int snapshotId, Map<Integer, LocalSnapshotReport> reports) {
        StringBuilder sb = new StringBuilder();
        sb.append("\nSTATO GLOBALE - SNAPSHOT #").append(snapshotId).append("\n");
        int sumLocal = 0;
        int sumChannels = 0;
        for (int id : new TreeSet<>(reports.keySet())) {
            LocalSnapshotReport r = reports.get(id);
            sb.append("  nodo ").append(id).append(": stato locale = ").append(r.localState()).append(" gettoni");
            if (!r.channelStates().isEmpty()) {
                sb.append(", canali in ingresso registrati = ").append(r.channelStates());
            }
            sb.append("\n");
            sumLocal += r.localState();
            for (int amount : r.channelStates().values()) sumChannels += amount;
        }
        int grandTotal = sumLocal + sumChannels;
        int expectedTotal = totalNodes * INITIAL_BALANCE;
        sb.append("  totale nei processi = ").append(sumLocal).append(", totale in transito sui canali = ").append(sumChannels).append("\n");
        sb.append("  totale stato globale = ").append(grandTotal).append(" (invariante attesa del sistema: ").append(expectedTotal).append(")\n");
        sb.append(grandTotal == expectedTotal ? "  invariante rispettata: lo snapshot e' consistente.\n" : "  ATTENZIONE: invariante non rispettata, verificare l'algoritmo.\n");
        System.out.println(sb);
    }

    private void initiatorLoop() {
        sleepQuiet(STARTUP_GRACE_MS);
        for (int i = 1; i <= numSnapshots; i++) {
            if (!running) return;
            CountDownLatch latch = new CountDownLatch(1);
            snapshotDoneLatches.put(i, latch);
            initiateSnapshot(i);
            try {
                latch.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
            sleepRandom(1500, 3000);
        }
        log("tutti gli " + numSnapshots + " snapshot richiesti sono stati completati: invio \"terminate\" a tutti.");
        broadcastTerminateToAll();
        onTerminate();
    }

    private void broadcastTerminateToAll() {
        for (int id : members.keySet()) {
            if (id == myId) continue;
            try (Socket s = connectTo(id, 1500)) {
                new PrintWriter(s.getOutputStream(), true).println("terminate:" + myId);
            } catch (IOException ignored) {}
        }
    }

    private void onTerminate() {
        if (!running) return;
        log("segnale di terminazione ricevuto: il sistema ha completato gli snapshot richiesti.");
        terminationLatch.countDown();
    }

    private Socket connectTo(int id, int timeoutMs) throws IOException {
        NodeInfo info = members.get(id);
        Socket s = new Socket();
        s.connect(new InetSocketAddress(info.host(), info.port()), timeoutMs);
        return s;
    }

    private void sleepQuiet(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) {}
    }

    private void sleepRandom(int minMs, int maxMs) {
        sleepQuiet(minMs + random.nextInt(maxMs - minMs + 1));
    }

    private void log(String msg) {
        String role = (myId == INITIATOR_ID) ? " initiator " : "";
        System.out.println("nodo " + myId + role + " " + msg);
    }

    public static Map<Integer, NodeInfo> parseMembership(String s) {
        Map<Integer, NodeInfo> map = new LinkedHashMap<>();
        for (String part : s.split(",")) {
            String[] f = part.split(":");
            int id = Integer.parseInt(f[0]);
            map.put(id, new NodeInfo(id, f[1], Integer.parseInt(f[2])));
        }
        return map;
    }

    public static void main(String[] args) throws Exception {
        int id = Integer.parseInt(args[0]);
        Map<Integer, NodeInfo> members = parseMembership(args[1]);
        int numSnapshots = args.length > 2 ? Integer.parseInt(args[2]) : 3;

        new Node(id, members, numSnapshots).start();
    }
}