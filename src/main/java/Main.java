import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Main {
  private static class ValueEntry {
    String value;
    Long expiryTimeMillis; // null means no expiry

    ValueEntry(String value, Long expiryTimeMillis) {
      this.value = value;
      this.expiryTimeMillis = expiryTimeMillis;
    }
  }

  private static class StreamEntry {
    final String id;
    final long ms;
    final long seq;
    final Map<String, String> fields = new LinkedHashMap<>();

    StreamEntry(String id, long ms, long seq) {
      this.id = id;
      this.ms = ms;
      this.seq = seq;
    }
  }

  private static class Waiter {
    final Object lock = new Object();
    String key;
    String value;
    boolean fulfilled = false;
  }

  private static final Map<String, ValueEntry> store = new ConcurrentHashMap<>();
  private static final Map<String, List<String>> listStore = new ConcurrentHashMap<>();
  private static final Map<String, List<StreamEntry>> streamStore = new ConcurrentHashMap<>();
  private static final Map<String, Deque<Waiter>> waitQueues = new ConcurrentHashMap<>();
  private static final Object listLock = new Object();

  public static void main(String[] args) {
    System.out.println("Logs from your program will appear here!");

    ServerSocket serverSocket = null;
    int port = 6379;
    try {
      serverSocket = new ServerSocket(port);
      serverSocket.setReuseAddress(true);

      while (true) {
        Socket clientSocket = serverSocket.accept();
        new Thread(() -> handleClient(clientSocket)).start();
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    } finally {
      try {
        if (serverSocket != null) {
          serverSocket.close();
        }
      } catch (IOException e) {
        System.out.println("IOException: " + e.getMessage());
      }
    }
  }

  private static void handleClient(Socket clientSocket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
      OutputStream outputStream = clientSocket.getOutputStream();

      String line;
      while ((line = reader.readLine()) != null) {
        if (line.startsWith("*")) {
          int numElements = Integer.parseInt(line.substring(1));
          List<String> args = new ArrayList<>();

          for (int i = 0; i < numElements; i++) {
            reader.readLine(); // skip the $length line
            args.add(reader.readLine());
          }

          if (args.isEmpty()) continue;

          String command = args.get(0).toUpperCase();
          if (command.equals("PING")) {
            writeResponse(outputStream, "+PONG\r\n");
          } else if (command.equals("ECHO") && args.size() > 1) {
            String message = args.get(1);
            String response = "$" + message.length() + "\r\n" + message + "\r\n";
            writeResponse(outputStream, response);
          } else if (command.equals("SET") && args.size() > 2) {
            String key = args.get(1);
            String value = args.get(2);
            Long expiryTimeMillis = null;

            if (args.size() > 4) {
              String option = args.get(3).toUpperCase();
              long duration = Long.parseLong(args.get(4));
              if (option.equals("PX")) {
                expiryTimeMillis = System.currentTimeMillis() + duration;
              } else if (option.equals("EX")) {
                expiryTimeMillis = System.currentTimeMillis() + (duration * 1000);
              }
            }

            store.put(key, new ValueEntry(value, expiryTimeMillis));
            writeResponse(outputStream, "+OK\r\n");
          } else if (command.equals("GET") && args.size() > 1) {
            String key = args.get(1);
            ValueEntry entry = store.get(key);

            if (entry == null || (entry.expiryTimeMillis != null && System.currentTimeMillis() > entry.expiryTimeMillis)) {
              if (entry != null) {
                store.remove(key);
              }
              writeResponse(outputStream, "$-1\r\n");
            } else {
              String response = "$" + entry.value.length() + "\r\n" + entry.value + "\r\n";
              writeResponse(outputStream, response);
            }
          } else if (command.equals("TYPE") && args.size() > 1) {
            String key = args.get(1);
            ValueEntry entry = store.get(key);

            if (entry != null && entry.expiryTimeMillis != null && System.currentTimeMillis() > entry.expiryTimeMillis) {
              store.remove(key);
              entry = null;
            }

            if (entry != null) {
              writeResponse(outputStream, "+string\r\n");
            } else if (streamStore.containsKey(key)) {
              writeResponse(outputStream, "+stream\r\n");
            } else if (listStore.containsKey(key)) {
              writeResponse(outputStream, "+list\r\n");
            } else {
              writeResponse(outputStream, "+none\r\n");
            }
          } else if (command.equals("XADD") && args.size() >= 5) {
            String key = args.get(1);
            String rawId = args.get(2);

            boolean autoFull = rawId.equals("*");
            long ms = -1L;
            boolean autoSeq = false;
            long seq = -1L;

            if (!autoFull) {
              String[] parts = rawId.split("-", 2);
              ms = Long.parseLong(parts[0]);
              autoSeq = parts.length == 2 && parts[1].equals("*");
              seq = autoSeq ? -1L : Long.parseLong(parts[1]);

              if (!autoSeq && ms == 0 && seq == 0) {
                writeResponse(outputStream, "-ERR The ID specified in XADD must be greater than 0-0\r\n");
                continue;
              }
            }

            List<StreamEntry> stream = streamStore.computeIfAbsent(key, k -> new ArrayList<>());
            String error = null;
            String finalId = null;

            synchronized (stream) {
              StreamEntry last = stream.isEmpty() ? null : stream.get(stream.size() - 1);

              if (autoFull) {
                ms = System.currentTimeMillis();
                Long maxSeqForMs = null;
                for (StreamEntry e : stream) {
                  if (e.ms == ms && (maxSeqForMs == null || e.seq > maxSeqForMs)) {
                    maxSeqForMs = e.seq;
                  }
                }
                seq = (maxSeqForMs != null) ? maxSeqForMs + 1 : 0L;
                finalId = ms + "-" + seq;
              } else if (autoSeq) {
                if (last != null && ms < last.ms) {
                  error = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                } else {
                  Long maxSeqForMs = null;
                  for (StreamEntry e : stream) {
                    if (e.ms == ms && (maxSeqForMs == null || e.seq > maxSeqForMs)) {
                      maxSeqForMs = e.seq;
                    }
                  }
                  seq = (maxSeqForMs != null) ? maxSeqForMs + 1 : ((ms == 0) ? 1L : 0L);
                  finalId = ms + "-" + seq;
                }
              } else {
                if (last != null && (ms < last.ms || (ms == last.ms && seq <= last.seq))) {
                  error = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                } else {
                  finalId = rawId;
                }
              }

              if (error == null) {
                StreamEntry entry = new StreamEntry(finalId, ms, seq);
                for (int i = 3; i + 1 < args.size(); i += 2) {
                  entry.fields.put(args.get(i), args.get(i + 1));
                }
                stream.add(entry);
              }
            }

            if (error != null) {
              writeResponse(outputStream, error);
              continue;
            }

            String response = "$" + finalId.length() + "\r\n" + finalId + "\r\n";
            writeResponse(outputStream, response);
          } else if (command.equals("RPUSH") && args.size() > 2) {
            String key = args.get(1);
            int size;

            synchronized (listLock) {
              List<String> list = listStore.computeIfAbsent(key, k -> new ArrayList<>());
              for (int i = 2; i < args.size(); i++) {
                list.add(args.get(i));
              }
              size = list.size();
              dispatchWaiters(key, list);
            }

            writeResponse(outputStream, ":" + size + "\r\n");
          } else if (command.equals("LPUSH") && args.size() > 2) {
            String key = args.get(1);
            int size;

            synchronized (listLock) {
              List<String> list = listStore.computeIfAbsent(key, k -> new ArrayList<>());
              for (int i = 2; i < args.size(); i++) {
                list.add(0, args.get(i));
              }
              size = list.size();
              dispatchWaiters(key, list);
            }

            writeResponse(outputStream, ":" + size + "\r\n");
          } else if (command.equals("LPOP") && args.size() > 1) {
            String key = args.get(1);
            boolean hasCount = args.size() > 2;
            int count = hasCount ? Integer.parseInt(args.get(2)) : 1;
            List<String> removed = new ArrayList<>();

            synchronized (listLock) {
              List<String> list = listStore.get(key);
              if (list != null && count > 0) {
                int toRemove = Math.min(count, list.size());
                for (int i = 0; i < toRemove; i++) {
                  removed.add(list.remove(0));
                }
              }
            }

            if (!hasCount) {
              if (removed.isEmpty()) {
                writeResponse(outputStream, "$-1\r\n");
              } else {
                String item = removed.get(0);
                writeResponse(outputStream, "$" + item.length() + "\r\n" + item + "\r\n");
              }
            } else {
              StringBuilder response = new StringBuilder();
              response.append("*").append(removed.size()).append("\r\n");
              for (String item : removed) {
                response.append("$").append(item.length()).append("\r\n").append(item).append("\r\n");
              }
              writeResponse(outputStream, response.toString());
            }
          } else if (command.equals("BLPOP") && args.size() > 2) {
            String key = args.get(1);
            double timeoutSeconds = Double.parseDouble(args.get(2));
            Waiter waiter = new Waiter();
            boolean immediate = false;

            synchronized (listLock) {
              List<String> list = listStore.get(key);
              if (list != null && !list.isEmpty()) {
                waiter.key = key;
                waiter.value = list.remove(0);
                waiter.fulfilled = true;
                immediate = true;
              } else {
                waitQueues.computeIfAbsent(key, k -> new ArrayDeque<>()).addLast(waiter);
              }
            }

            if (!immediate) {
              long deadlineMillis = timeoutSeconds > 0
                  ? System.currentTimeMillis() + Math.max(1L, (long) (timeoutSeconds * 1000.0))
                  : Long.MAX_VALUE;

              synchronized (waiter.lock) {
                while (!waiter.fulfilled) {
                  if (timeoutSeconds == 0) {
                    waiter.lock.wait();
                  } else {
                    long remaining = deadlineMillis - System.currentTimeMillis();
                    if (remaining <= 0) {
                      break;
                    }
                    waiter.lock.wait(remaining);
                  }
                }
              }

              if (!waiter.fulfilled) {
                synchronized (listLock) {
                  Deque<Waiter> queue = waitQueues.get(key);
                  if (queue != null) {
                    queue.remove(waiter);
                    if (queue.isEmpty()) {
                      waitQueues.remove(key);
                    }
                  }
                }
              }
            }

            if (!waiter.fulfilled) {
              writeResponse(outputStream, "*-1\r\n");
            } else {
              String response = "*2\r\n$" + waiter.key.length() + "\r\n" + waiter.key + "\r\n$"
                  + waiter.value.length() + "\r\n" + waiter.value + "\r\n";
              writeResponse(outputStream, response);
            }
          } else if (command.equals("LLEN") && args.size() > 1) {
            String key = args.get(1);
            int size = 0;

            synchronized (listLock) {
              List<String> list = listStore.get(key);
              if (list != null) {
                size = list.size();
              }
            }

            writeResponse(outputStream, ":" + size + "\r\n");
          } else if (command.equals("LRANGE") && args.size() > 3) {
            String key = args.get(1);
            int start = Integer.parseInt(args.get(2));
            int stop = Integer.parseInt(args.get(3));
            List<String> slice = new ArrayList<>();

            synchronized (listLock) {
              List<String> list = listStore.get(key);
              if (list != null) {
                int n = list.size();
                if (n > 0) {
                  int normStart = start < 0 ? Math.max(0, n + start) : start;
                  int normStop = stop < 0 ? Math.max(0, n + stop) : stop;

                  if (normStart < n && normStart <= normStop) {
                    int clampedStop = Math.min(normStop, n - 1);
                    slice.addAll(list.subList(normStart, clampedStop + 1));
                  }
                }
              }
            }

            StringBuilder response = new StringBuilder();
            response.append("*").append(slice.size()).append("\r\n");
            for (String item : slice) {
              response.append("$").append(item.length()).append("\r\n").append(item).append("\r\n");
            }
            writeResponse(outputStream, response.toString());
          }
        }
      }
    } catch (IOException | InterruptedException e) {
      System.out.println("Exception: " + e.getMessage());
    } finally {
      try {
        if (clientSocket != null) {
          clientSocket.close();
        }
      } catch (IOException e) {
        System.out.println("IOException: " + e.getMessage());
      }
    }
  }

  private static void dispatchWaiters(String key, List<String> list) {
    Deque<Waiter> queue = waitQueues.get(key);
    if (queue == null) return;

    while (!queue.isEmpty() && !list.isEmpty()) {
      Waiter waiter = queue.pollFirst();
      if (waiter == null) break;
      synchronized (waiter.lock) {
        if (waiter.fulfilled) continue;
        waiter.key = key;
        waiter.value = list.remove(0);
        waiter.fulfilled = true;
        waiter.lock.notify();
      }
    }

    if (queue.isEmpty()) {
      waitQueues.remove(key);
    }
  }

  private static void writeResponse(OutputStream outputStream, String response) throws IOException {
    synchronized (outputStream) {
      outputStream.write(response.getBytes());
      outputStream.flush();
    }
  }
}