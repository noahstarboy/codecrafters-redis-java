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
  private static final Map<String, String> store = new ConcurrentHashMap<>();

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
            store.put(key, value);
            outputStream.write("+OK\r\n".getBytes());
          } else if (command.equals("GET") && args.size() > 1) {
            String key = args.get(1);
            String value = store.get(key);
            if (value == null) {
              outputStream.write("$-1\r\n".getBytes());
            } else {
              String response = "$" + value.length() + "\r\n" + value + "\r\n";
              outputStream.write(response.getBytes());
            }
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