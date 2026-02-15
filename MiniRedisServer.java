import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.ConsoleHandler;
import java.util.logging.FileHandler;
import java.util.logging.Formatter;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

public class MiniRedisServer {
    private static final Object DATA_LOCK = new Object();
    private static final Object AOF_LOCK = new Object();
    private static final Logger LOGGER = Logger.getLogger(MiniRedisServer.class.getName());

    // LRU storage: hashmap + doubly linked list
    private static final Map<String, EntryNode> store = new HashMap<>();
    private static EntryNode lruHead;
    private static EntryNode lruTail;

    private static BufferedWriter aofWriter;
    private static ServerConfig config = ServerConfig.defaults();
    private static File aofFile;
    private static File logFile;

    public static void main(String[] args) throws IOException {
        try {
            config = loadConfig(args);
        } catch (IllegalArgumentException e) {
            System.err.println("Config error: " + e.getMessage());
            printUsage();
            return;
        }
        configureLogger(config);
        LOGGER.info("Starting MiniRedis with config: " + config);

        initAof();
        loadFromAof();

        ServerSocket server = new ServerSocket(config.port);
        LOGGER.info("MiniRedis listening on port " + config.port);
        ExecutorService pool = Executors.newFixedThreadPool(config.threads);

        while (true) {
            Socket client = server.accept();
            LOGGER.info("Client connected: " + client.getRemoteSocketAddress());
            pool.submit(() -> handleClient(client));
        }
    }

    private static void printUsage() {
        System.err.println("Usage:");
        System.err.println("  java -cp . MiniRedisServer [--config redis.properties] [--port 6379] [--threads 32]");
        System.err.println("                           [--dir data] [--aof appendonly.aof] [--maxkeys 100000] [--log server.log]");
    }

    private static void handleClient(Socket client) {
        try (
            BufferedInputStream in = new BufferedInputStream(client.getInputStream());
            BufferedOutputStream out = new BufferedOutputStream(client.getOutputStream())
        ) {
            while (true) {
                String[] tokens = readCommand(in);
                if (tokens == null) {
                    return;
                }
                if (tokens.length == 0) {
                    continue;
                }
                if (containsNullToken(tokens)) {
                    writeError(out, "null bulk strings are not supported in command arguments");
                    out.flush();
                    continue;
                }

                String cmd = tokens[0].toUpperCase();

                switch (cmd) {
                case "PING":
                    writeSimpleString(out, "PONG");
                    break;
                case "QUIT":
                    writeSimpleString(out, "OK");
                    out.flush();
                    return;
                case "SET": {
                    String setError = handleSet(tokens, true);
                    if (setError == null) {
                        writeSimpleString(out, "OK");
                    } else {
                        writeError(out, setError);
                    }
                    break;
                }
                case "GET": {
                    if (tokens.length != 2) {
                        writeError(out, "wrong number of arguments");
                    } else {
                        String value = handleGet(tokens[1]);
                        if (value == null) {
                            writeNullBulkString(out);
                        } else {
                            writeBulkString(out, value);
                        }
                    }
                    break;
                }
                case "DEL": {
                    DelResult delResult = handleDel(tokens, true);
                    if (delResult.error != null) {
                        writeError(out, delResult.error);
                    } else {
                        writeInteger(out, delResult.deleted);
                    }
                    break;
                }
                case "INCR": {
                    CounterResult r = handleCounter(tokens, 1, true);
                    if (r.error != null) {
                        writeError(out, r.error);
                    } else {
                        writeInteger(out, r.value);
                    }
                    break;
                }
                case "DECR": {
                    CounterResult r = handleCounter(tokens, -1, true);
                    if (r.error != null) {
                        writeError(out, r.error);
                    } else {
                        writeInteger(out, r.value);
                    }
                    break;
                }
                case "MSET": {
                    String err = handleMset(tokens, true);
                    if (err == null) {
                        writeSimpleString(out, "OK");
                    } else {
                        writeError(out, err);
                    }
                    break;
                }
                case "MGET": {
                    MgetResult r = handleMget(tokens);
                    if (r.error != null) {
                        writeError(out, r.error);
                    } else {
                        writeArrayBulkStrings(out, r.values);
                    }
                    break;
                }
                default:
                    LOGGER.warning("Unknown command: " + String.join(" ", tokens));
                    writeError(out, "unknown command");
                }
                out.flush();
            }
        } catch (IOException e) {
            LOGGER.info("Client disconnected: " + client.getRemoteSocketAddress());
        } finally {
            try { client.close(); } catch (IOException ignored) {}
        }
    }

    private static boolean containsNullToken(String[] tokens) {
        for (String token : tokens) {
            if (token == null) {
                return true;
            }
        }
        return false;
    }

    private static String[] parseInline(String line) {
        return line.trim().split("\\s+");
    }

    private static String handleSet(String[] tokens, boolean appendAof) {
        if (tokens.length < 3) {
            LOGGER.warning("SET wrong number of arguments");
            return "wrong number of arguments";
        }

        String key = tokens[1];
        String value = tokens[2];
        Long expireAtMillis = null;

        if (tokens.length == 5 && tokens[3].equalsIgnoreCase("EX")) {
            long seconds;
            try {
                seconds = Long.parseLong(tokens[4]);
            } catch (NumberFormatException e) {
                LOGGER.warning("SET invalid expire time");
                return "invalid expire time";
            }
            if (seconds <= 0) {
                LOGGER.warning("SET expire time must be positive");
                return "invalid expire time";
            }
            expireAtMillis = System.currentTimeMillis() + seconds * 1000L;
        } else if (tokens.length == 5 && tokens[3].equalsIgnoreCase("PXAT")) {
            try {
                expireAtMillis = Long.parseLong(tokens[4]);
            } catch (NumberFormatException e) {
                LOGGER.warning("SET invalid PXAT expire time");
                return "invalid expire time";
            }
        } else if (tokens.length != 3) {
            LOGGER.warning("SET syntax error");
            return "syntax error";
        }

        long now = System.currentTimeMillis();
        synchronized (DATA_LOCK) {
            if (expireAtMillis != null && expireAtMillis <= now) {
                removeNodeByKey(key);
            } else {
                upsertNode(key, value, expireAtMillis);
            }
        }

        if (appendAof) {
            String command = buildAofSetCommand(key, value, expireAtMillis);
            try {
                appendAof(command);
            } catch (IOException e) {
                LOGGER.log(Level.SEVERE, "AOF write failed for SET", e);
                return "aof write failed";
            }
        }
        return null;
    }

    private static String handleGet(String key) {
        synchronized (DATA_LOCK) {
            EntryNode node = getLiveNodeAndTouch(key);
            return node == null ? null : node.value;
        }
    }

    private static DelResult handleDel(String[] tokens, boolean appendAof) {
        if (tokens.length < 2) {
            LOGGER.warning("DEL wrong number of arguments");
            return DelResult.error("wrong number of arguments");
        }

        int deleted = 0;
        synchronized (DATA_LOCK) {
            for (int i = 1; i < tokens.length; i++) {
                deleted += removeNodeByKey(tokens[i]) ? 1 : 0;
            }
        }

        if (appendAof) {
            try {
                appendAof(buildAofFromTokens(tokens));
            } catch (IOException e) {
                LOGGER.log(Level.SEVERE, "AOF write failed for DEL", e);
                return DelResult.error("aof write failed");
            }
        }
        return DelResult.ok(deleted);
    }

    private static CounterResult handleCounter(String[] tokens, long delta, boolean appendAof) {
        if (tokens.length != 2) {
            return CounterResult.error("wrong number of arguments");
        }

        String key = tokens[1];
        long newValue;
        synchronized (DATA_LOCK) {
            EntryNode node = getLiveNodeAndTouch(key);
            long current = 0;
            if (node != null) {
                try {
                    current = Long.parseLong(node.value);
                } catch (NumberFormatException e) {
                    return CounterResult.error("value is not an integer or out of range");
                }
            }

            try {
                newValue = Math.addExact(current, delta);
            } catch (ArithmeticException e) {
                return CounterResult.error("increment or decrement would overflow");
            }

            upsertNode(key, Long.toString(newValue), null);
        }

        if (appendAof) {
            String command = delta > 0 ? "INCR " + key : "DECR " + key;
            try {
                appendAof(command);
            } catch (IOException e) {
                LOGGER.log(Level.SEVERE, "AOF write failed for counter op", e);
                return CounterResult.error("aof write failed");
            }
        }
        return CounterResult.ok(newValue);
    }

    private static String handleMset(String[] tokens, boolean appendAof) {
        if (tokens.length < 3 || tokens.length % 2 == 0) {
            LOGGER.warning("MSET wrong number of arguments");
            return "wrong number of arguments";
        }

        synchronized (DATA_LOCK) {
            for (int i = 1; i < tokens.length; i += 2) {
                String key = tokens[i];
                String value = tokens[i + 1];
                upsertNode(key, value, null);
            }
        }

        if (appendAof) {
            try {
                appendAof(buildAofFromTokens(tokens));
            } catch (IOException e) {
                LOGGER.log(Level.SEVERE, "AOF write failed for MSET", e);
                return "aof write failed";
            }
        }
        return null;
    }

    private static MgetResult handleMget(String[] tokens) {
        if (tokens.length < 2) {
            return MgetResult.error("wrong number of arguments");
        }

        List<String> values = new ArrayList<>(tokens.length - 1);
        synchronized (DATA_LOCK) {
            for (int i = 1; i < tokens.length; i++) {
                EntryNode node = getLiveNodeAndTouch(tokens[i]);
                values.add(node == null ? null : node.value);
            }
        }
        return MgetResult.ok(values);
    }

    private static void upsertNode(String key, String value, Long expireAtMillis) {
        EntryNode existing = store.get(key);
        if (existing != null) {
            existing.value = value;
            existing.expireAtMillis = expireAtMillis;
            moveToHead(existing);
            return;
        }

        ensureCapacityForNewKey();

        EntryNode node = new EntryNode(key, value, expireAtMillis);
        addToHead(node);
        store.put(key, node);
    }

    private static void ensureCapacityForNewKey() {
        while (store.size() >= config.maxkeys && lruTail != null) {
            String evictedKey = lruTail.key;
            removeNode(lruTail);
            store.remove(evictedKey);
            LOGGER.info("LRU evicted key: " + evictedKey);
        }
    }

    private static EntryNode getLiveNodeAndTouch(String key) {
        EntryNode node = store.get(key);
        if (node == null) {
            return null;
        }
        if (isExpired(node)) {
            removeNode(node);
            store.remove(key);
            return null;
        }
        moveToHead(node);
        return node;
    }

    private static boolean removeNodeByKey(String key) {
        EntryNode node = store.get(key);
        if (node == null) {
            return false;
        }
        removeNode(node);
        store.remove(key);
        return true;
    }

    private static boolean isExpired(EntryNode node) {
        return node.expireAtMillis != null && System.currentTimeMillis() >= node.expireAtMillis;
    }

    private static void addToHead(EntryNode node) {
        node.prev = null;
        node.next = lruHead;
        if (lruHead != null) {
            lruHead.prev = node;
        }
        lruHead = node;
        if (lruTail == null) {
            lruTail = node;
        }
    }

    private static void moveToHead(EntryNode node) {
        if (node == lruHead) {
            return;
        }
        removeNode(node);
        addToHead(node);
    }

    private static void removeNode(EntryNode node) {
        if (node.prev != null) {
            node.prev.next = node.next;
        } else {
            lruHead = node.next;
        }

        if (node.next != null) {
            node.next.prev = node.prev;
        } else {
            lruTail = node.prev;
        }

        node.prev = null;
        node.next = null;
    }

    private static void initAof() throws IOException {
        File dataDir = new File(config.dir);
        if (!dataDir.exists() && !dataDir.mkdirs()) {
            throw new IOException("Cannot create data directory: " + dataDir.getAbsolutePath());
        }
        aofFile = resolvePath(dataDir, config.aof);
        if (!aofFile.exists()) {
            aofFile.createNewFile();
        }
        aofWriter = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(aofFile, true), StandardCharsets.UTF_8));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            synchronized (AOF_LOCK) {
                if (aofWriter != null) {
                    try {
                        aofWriter.flush();
                        aofWriter.close();
                    } catch (IOException ignored) {}
                }
            }
        }));
    }

    private static void loadFromAof() throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(new FileInputStream(aofFile), StandardCharsets.UTF_8))) {
            String line;
            int lineNo = 0;
            int replayed = 0;
            while ((line = reader.readLine()) != null) {
                lineNo++;
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }

                String[] tokens = parseInline(line);
                if (tokens.length == 0) {
                    continue;
                }

                String cmd = tokens[0].toUpperCase();
                String err = null;
                switch (cmd) {
                case "SET":
                    err = handleSet(tokens, false);
                    break;
                case "DEL":
                    err = handleDel(tokens, false).error;
                    break;
                case "INCR":
                    err = handleCounter(tokens, 1, false).error;
                    break;
                case "DECR":
                    err = handleCounter(tokens, -1, false).error;
                    break;
                case "MSET":
                    err = handleMset(tokens, false);
                    break;
                default:
                    err = "unknown command";
                }

                if (err != null) {
                    LOGGER.warning("Skip invalid AOF command at line " + lineNo + ": " + line);
                } else {
                    replayed++;
                }
            }
            LOGGER.info("AOF replay complete, commands applied: " + replayed);
        }
        LOGGER.info("AOF loaded from " + aofFile.getAbsolutePath());
    }

    private static void appendAof(String command) throws IOException {
        synchronized (AOF_LOCK) {
            aofWriter.write(command);
            aofWriter.write("\r\n");
            aofWriter.flush();
        }
    }

    private static String buildAofSetCommand(String key, String value, Long expireAtMillis) {
        if (expireAtMillis == null) {
            return "SET " + key + " " + value;
        }
        return "SET " + key + " " + value + " PXAT " + expireAtMillis;
    }

    private static String buildAofFromTokens(String[] tokens) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < tokens.length; i++) {
            if (i > 0) {
                sb.append(' ');
            }
            sb.append(tokens[i]);
        }
        return sb.toString();
    }

    private static ServerConfig loadConfig(String[] args) throws IOException {
        ServerConfig cfg = ServerConfig.defaults();
        String configPath = null;

        for (int i = 0; i < args.length; i++) {
            if ("--config".equals(args[i])) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --config");
                }
                configPath = args[++i];
            }
        }

        if (configPath != null) {
            Properties props = new Properties();
            try (InputStream in = new FileInputStream(configPath)) {
                props.load(in);
            }
            applyPropertyOverrides(cfg, props);
        }

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("Unknown argument: " + arg);
            }
            if ("--config".equals(arg)) {
                i++;
                continue;
            }
            if (i + 1 >= args.length) {
                throw new IllegalArgumentException("Missing value for " + arg);
            }
            String value = args[++i];
            switch (arg) {
            case "--port":
                cfg.port = parsePositiveInt(value, "--port");
                break;
            case "--threads":
                cfg.threads = parsePositiveInt(value, "--threads");
                break;
            case "--dir":
                cfg.dir = value;
                break;
            case "--aof":
                cfg.aof = value;
                break;
            case "--maxkeys":
                cfg.maxkeys = parsePositiveInt(value, "--maxkeys");
                break;
            case "--log":
                cfg.log = value;
                break;
            default:
                throw new IllegalArgumentException("Unknown argument: " + arg);
            }
        }
        return cfg;
    }

    private static void applyPropertyOverrides(ServerConfig cfg, Properties props) {
        if (props.containsKey("port")) cfg.port = parsePositiveInt(props.getProperty("port"), "port");
        if (props.containsKey("threads")) cfg.threads = parsePositiveInt(props.getProperty("threads"), "threads");
        if (props.containsKey("dir")) cfg.dir = props.getProperty("dir");
        if (props.containsKey("aof")) cfg.aof = props.getProperty("aof");
        if (props.containsKey("maxkeys")) cfg.maxkeys = parsePositiveInt(props.getProperty("maxkeys"), "maxkeys");
        if (props.containsKey("log")) cfg.log = props.getProperty("log");
    }

    private static int parsePositiveInt(String raw, String name) {
        try {
            int value = Integer.parseInt(raw);
            if (value <= 0) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for " + name + ": " + raw);
        }
    }

    private static void configureLogger(ServerConfig cfg) throws IOException {
        LOGGER.setUseParentHandlers(false);
        LOGGER.setLevel(Level.INFO);
        for (java.util.logging.Handler handler : LOGGER.getHandlers()) {
            LOGGER.removeHandler(handler);
        }

        Formatter formatter = new SimpleFormatter();
        ConsoleHandler consoleHandler = new ConsoleHandler();
        consoleHandler.setLevel(Level.INFO);
        consoleHandler.setFormatter(formatter);
        LOGGER.addHandler(consoleHandler);

        File dataDir = new File(cfg.dir);
        if (!dataDir.exists() && !dataDir.mkdirs()) {
            throw new IOException("Cannot create data directory: " + dataDir.getAbsolutePath());
        }
        logFile = resolvePath(dataDir, cfg.log);
        File parent = logFile.getParentFile();
        if (parent != null && !parent.exists() && !parent.mkdirs()) {
            throw new IOException("Cannot create log directory: " + parent.getAbsolutePath());
        }

        FileHandler fileHandler = new FileHandler(logFile.getAbsolutePath(), true);
        fileHandler.setLevel(Level.ALL);
        fileHandler.setFormatter(formatter);
        LOGGER.addHandler(fileHandler);
    }

    private static File resolvePath(File baseDir, String value) {
        File file = new File(value);
        if (file.isAbsolute()) {
            return file;
        }
        return new File(baseDir, value);
    }

    private static class ServerConfig {
        int port;
        int threads;
        String dir;
        String aof;
        int maxkeys;
        String log;

        static ServerConfig defaults() {
            ServerConfig cfg = new ServerConfig();
            cfg.port = 6379;
            cfg.threads = 32;
            cfg.dir = "data";
            cfg.aof = "appendonly.aof";
            cfg.maxkeys = 100000;
            cfg.log = "server.log";
            return cfg;
        }

        @Override
        public String toString() {
            return "port=" + port
                + ", threads=" + threads
                + ", dir=" + dir
                + ", aof=" + aof
                + ", maxkeys=" + maxkeys
                + ", log=" + log;
        }
    }

    private static class EntryNode {
        final String key;
        String value;
        Long expireAtMillis;
        EntryNode prev;
        EntryNode next;

        EntryNode(String key, String value, Long expireAtMillis) {
            this.key = key;
            this.value = value;
            this.expireAtMillis = expireAtMillis;
        }
    }

    private static class DelResult {
        final int deleted;
        final String error;

        private DelResult(int deleted, String error) {
            this.deleted = deleted;
            this.error = error;
        }

        static DelResult ok(int deleted) {
            return new DelResult(deleted, null);
        }

        static DelResult error(String error) {
            return new DelResult(0, error);
        }
    }

    private static class CounterResult {
        final long value;
        final String error;

        private CounterResult(long value, String error) {
            this.value = value;
            this.error = error;
        }

        static CounterResult ok(long value) {
            return new CounterResult(value, null);
        }

        static CounterResult error(String error) {
            return new CounterResult(0, error);
        }
    }

    private static class MgetResult {
        final List<String> values;
        final String error;

        private MgetResult(List<String> values, String error) {
            this.values = values;
            this.error = error;
        }

        static MgetResult ok(List<String> values) {
            return new MgetResult(values, null);
        }

        static MgetResult error(String error) {
            return new MgetResult(null, error);
        }
    }

    private static String[] readCommand(BufferedInputStream in) throws IOException {
        int first = in.read();
        if (first == -1) {
            return null;
        }
        if (first == '*') {
            return readRespArrayCommand(in);
        }
        String line = readInlineLine(in, first);
        if (line == null || line.trim().isEmpty()) {
            return new String[0];
        }
        return parseInline(line);
    }

    private static String[] readRespArrayCommand(BufferedInputStream in) throws IOException {
        String countLine = readLine(in);
        if (countLine == null) {
            return null;
        }
        int count;
        try {
            count = Integer.parseInt(countLine.trim());
        } catch (NumberFormatException e) {
            throw new IOException("Invalid RESP array length: " + countLine);
        }
        if (count <= 0) {
            return new String[0];
        }

        List<String> items = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int marker = in.read();
            if (marker != '$') {
                throw new IOException("Expected bulk string marker '$'");
            }
            String lenLine = readLine(in);
            if (lenLine == null) {
                throw new IOException("Unexpected EOF when reading bulk length");
            }
            int len;
            try {
                len = Integer.parseInt(lenLine.trim());
            } catch (NumberFormatException e) {
                throw new IOException("Invalid bulk string length: " + lenLine);
            }
            if (len < 0) {
                items.add(null);
                continue;
            }

            byte[] data = in.readNBytes(len);
            if (data.length != len) {
                throw new IOException("Unexpected EOF when reading bulk body");
            }
            expectCrlf(in);
            items.add(new String(data, StandardCharsets.UTF_8));
        }
        return items.toArray(new String[0]);
    }

    private static String readInlineLine(BufferedInputStream in, int first) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        buffer.write(first);
        while (true) {
            int b = in.read();
            if (b == -1) {
                break;
            }
            if (b == '\n') {
                break;
            }
            if (b != '\r') {
                buffer.write(b);
            }
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }

    private static String readLine(BufferedInputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        while (true) {
            int b = in.read();
            if (b == -1) {
                return null;
            }
            if (b == '\r') {
                int next = in.read();
                if (next == '\n') {
                    return buffer.toString(StandardCharsets.UTF_8);
                }
                throw new IOException("Invalid line ending in RESP frame");
            }
            buffer.write(b);
        }
    }

    private static void expectCrlf(BufferedInputStream in) throws IOException {
        int cr = in.read();
        int lf = in.read();
        if (cr != '\r' || lf != '\n') {
            throw new IOException("Expected CRLF");
        }
    }

    private static void writeSimpleString(BufferedOutputStream out, String message) throws IOException {
        out.write(("+" + message + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void writeError(BufferedOutputStream out, String message) throws IOException {
        out.write(("-ERR " + message + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void writeInteger(BufferedOutputStream out, long value) throws IOException {
        out.write((":" + value + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void writeBulkString(BufferedOutputStream out, String value) throws IOException {
        byte[] payload = value.getBytes(StandardCharsets.UTF_8);
        out.write(("$" + payload.length + "\r\n").getBytes(StandardCharsets.UTF_8));
        out.write(payload);
        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
    }

    private static void writeNullBulkString(BufferedOutputStream out) throws IOException {
        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
    }

    private static void writeArrayBulkStrings(BufferedOutputStream out, List<String> values) throws IOException {
        out.write(("*" + values.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (String value : values) {
            if (value == null) {
                writeNullBulkString(out);
            } else {
                writeBulkString(out, value);
            }
        }
    }
}
