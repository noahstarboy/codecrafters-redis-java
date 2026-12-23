import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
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

  private static final Map<String, ValueEntry> store = new ConcurrentHashMap<>();
  private static final Map<String, List<String>> listStore = new ConcurrentHashMap<>();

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
            outputStream.write("+PONG\r\n".getBytes());
          } else if (command.equals("ECHO") && args.size() > 1) {
            String message = args.get(1);
            String response = "$" + message.length() + "\r\n" + message + "\r\n";
            outputStream.write(response.getBytes());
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
            outputStream.write("+OK\r\n".getBytes());
          } else if (command.equals("GET") && args.size() > 1) {
            String key = args.get(1);
            ValueEntry entry = store.get(key);

            if (entry == null || (entry.expiryTimeMillis != null && System.currentTimeMillis() > entry.expiryTimeMillis)) {
              if (entry != null) {
                store.remove(key);
              }
              outputStream.write("$-1\r\n".getBytes());
            } else {
              String response = "$" + entry.value.length() + "\r\n" + entry.value + "\r\n";
              outputStream.write(response.getBytes());
            }
          } else if (command.equals("RPUSH") && args.size() > 2) {
            String key = args.get(1);

            List<String> list = listStore.computeIfAbsent(key, k -> new ArrayList<>());
            int size;
            synchronized (list) {
              for (int i = 2; i < args.size(); i++) {
                list.add(args.get(i));
              }
              size = list.size();
            }

            String response = ":" + size + "\r\n";
            outputStream.write(response.getBytes());
          } else if (command.equals("LPUSH") && args.size() > 2) {
            String key = args.get(1);

            List<String> list = listStore.computeIfAbsent(key, k -> new ArrayList<>());
            int size;
            synchronized (list) {
              for (int i = 2; i < args.size(); i++) {
                list.add(0, args.get(i));
              }
              size = list.size();
            }

            String response = ":" + size + "\r\n";
            outputStream.write(response.getBytes());
          } else if (command.equals("LPOP") && args.size() > 1) {
            String key = args.get(1);
            boolean hasCount = args.size() > 2;
            int count = hasCount ? Integer.parseInt(args.get(2)) : 1;

            List<String> list = listStore.get(key);
            List<String> removed = new ArrayList<>();

            if (list != null && count > 0) {
              synchronized (list) {
                int toRemove = Math.min(count, list.size());
                for (int i = 0; i < toRemove; i++) {
                  removed.add(list.remove(0));
                }
              }
            }

            if (!hasCount) {
              if (removed.isEmpty()) {
                outputStream.write("$-1\r\n".getBytes());
              } else {
                String item = removed.get(0);
                String response = "$" + item.length() + "\r\n" + item + "\r\n";
                outputStream.write(response.getBytes());
              }
            } else {
              StringBuilder response = new StringBuilder();
              response.append("*").append(removed.size()).append("\r\n");
              for (String item : removed) {
                response.append("$").append(item.length()).append("\r\n").append(item).append("\r\n");
              }
              outputStream.write(response.toString().getBytes());
            }
          } else if (command.equals("LLEN") && args.size() > 1) {
            String key = args.get(1);
            List<String> list = listStore.get(key);
            int size = 0;

            if (list != null) {
              synchronized (list) {
                size = list.size();
              }
            }

            String response = ":" + size + "\r\n";
            outputStream.write(response.getBytes());
          } else if (command.equals("LRANGE") && args.size() > 3) {
            String key = args.get(1);
            int start = Integer.parseInt(args.get(2));
            int stop = Integer.parseInt(args.get(3));

            List<String> list = listStore.get(key);
            List<String> slice = new ArrayList<>();

            if (list != null) {
              synchronized (list) {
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
            outputStream.write(response.toString().getBytes());
          }
          outputStream.flush();
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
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
}