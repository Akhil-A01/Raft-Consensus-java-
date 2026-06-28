import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

enum NodeState { FOLLOWER, CANDIDATE, LEADER }

class LogEntry {
    int term;
    String command;
    LogEntry(int term, String command) { this.term = term; this.command = command; }
}

class RaftNode {
    public final int id;
    private final List<RaftNode> peers = new ArrayList<>();
    private NodeState state = NodeState.FOLLOWER;
    private int currentTerm = 0;
    private Integer votedFor = null;
    private final List<LogEntry> log = new CopyOnWriteArrayList<>();
    private int commitIndex = 0;
    private int lastApplied = 0;
    public final Map<String, String> kvStore = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private ScheduledFuture<?> electionTimer;
    private long lastHeartbeat;

    public RaftNode(int id) {
        this.id = id;
        log.add(new LogEntry(0, "INIT")); 
        resetElectionTimer();
    }

    public void addPeer(RaftNode node) { peers.add(node); }

    private void resetElectionTimer() {
        if (electionTimer != null) electionTimer.cancel(false);
        int timeout = 150 + new Random().nextInt(150);
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
        lastHeartbeat = System.currentTimeMillis();
    }

    private synchronized void startElection() {
        if (state == NodeState.LEADER) return;
        state = NodeState.CANDIDATE;
        currentTerm++;
        votedFor = id;
        System.out.println("[Election] Node " + id + " is Candidate for Term " + currentTerm);

        AtomicInteger votesReceived = new AtomicInteger(1);
        for (RaftNode peer : peers) {
            CompletableFuture.runAsync(() -> {
                if (peer.requestVote(currentTerm, id, log.size() - 1, log.get(log.size()-1).term)) {
                    if (votesReceived.incrementAndGet() > (peers.size() + 1) / 2) {
                        becomeLeader();
                    }
                }
            });
        }
        resetElectionTimer();
    }

    public synchronized boolean requestVote(int term, int candidateId, int lastLogIndex, int lastLogTerm) {
        if (term > currentTerm) stepDown(term);
        if (term < currentTerm) return false;
        if (votedFor == null || votedFor == candidateId) {
            int myLastLogTerm = log.get(log.size() - 1).term;
            if (lastLogTerm > myLastLogTerm || (lastLogTerm == myLastLogTerm && lastLogIndex >= log.size() - 1)) {
                votedFor = candidateId;
                resetElectionTimer();
                return true;
            }
        }
        return false;
    }

    private synchronized void becomeLeader() {
        if (state == NodeState.LEADER) return;
        state = NodeState.LEADER;
        System.out.println(">>> Node " + id + " IS NOW LEADER for Term " + currentTerm);
        scheduler.scheduleAtFixedRate(this::sendHeartbeats, 0, 50, TimeUnit.MILLISECONDS);
    }

    private synchronized void sendHeartbeats() {
        if (state != NodeState.LEADER) return;
        for (RaftNode peer : peers) {
            peer.appendEntries(currentTerm, id, log.size() - 1, log.get(log.size()-1).term, new ArrayList<>(), commitIndex);
        }
    }

    public synchronized void appendEntries(int term, int leaderId, int prevLogIndex, int prevLogTerm, List<LogEntry> entries, int leaderCommit) {
        if (term > currentTerm) stepDown(term);
        if (term < currentTerm) return;
        state = NodeState.FOLLOWER;
        resetElectionTimer();
        if (prevLogIndex < log.size() && log.get(prevLogIndex).term == prevLogTerm) {
            if (!entries.isEmpty()) log.addAll(entries);
            if (leaderCommit > commitIndex) {
                commitIndex = Math.min(leaderCommit, log.size() - 1);
                applyToStateMachine();
            }
        }
    }

    private void stepDown(int term) {
        currentTerm = term;
        state = NodeState.FOLLOWER;
        votedFor = null;
    }

    private void applyToStateMachine() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            String command = log.get(lastApplied).command;
            String[] parts = command.split(":");
            if (parts[0].equals("PUT")) {
                kvStore.put(parts[1], parts[2]);
                System.out.println("Node " + id + " Applied: " + parts[1] + " = " + parts[2]);
            }
        }
    }

    public synchronized boolean clientRequest(String command) {
        if (state != NodeState.LEADER) return false;
        log.add(new LogEntry(currentTerm, command));
        return true;
    }
}

// THE MAIN CLASS
public class RaftKV {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting Raft Cluster (3 Nodes)...");
        RaftNode n0 = new RaftNode(0);
        RaftNode n1 = new RaftNode(1);
        RaftNode n2 = new RaftNode(2);

        n0.addPeer(n1); n0.addPeer(n2);
        n1.addPeer(n0); n1.addPeer(n2);
        n2.addPeer(n0); n2.addPeer(n1);

        // Give them time to elect a leader
        Thread.sleep(1000);

        // Simulate a Client Request
        String cmd = "PUT:user123:Alice";
        boolean success = false;
        for (RaftNode n : List.of(n0, n1, n2)) {
            if (n.clientRequest(cmd)) {
                System.out.println("Client: Command sent to Leader (Node " + n.id + ")");
                success = true;
                break;
            }
        }

        if (!success) System.out.println("Client: Failed to find a leader.");

        // Wait to see replication across nodes
        Thread.sleep(2000);
        System.out.println("\n--- Final Verification ---");
        System.out.println("Node 0 Store: " + n0.kvStore);
        System.out.println("Node 1 Store: " + n1.kvStore);
        System.out.println("Node 2 Store: " + n2.kvStore);
        
        System.exit(0);
    }
}