package ru.tcp;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class BlockingServer {
    private static final Logger logger = LoggerFactory.getLogger(BlockingServer.class);
    private static final int PORT = 1234; //8080;
    private static final byte[] EMPTY_ARRAY = new byte[0];
    private final ExecutorService executorService = Executors.newFixedThreadPool(2);

    public static void main(String[] args) {
        new BlockingServer().go();
    }

    private void go() {
        try (ServerSocket serverSocket = new ServerSocket(PORT)) {
            while (!Thread.currentThread().isInterrupted()) {
                logger.info("waiting for client connection");
                Socket clientSocket = serverSocket.accept();
                executorService.submit(() -> clientHandler(clientSocket));
            }
        } catch (IOException e) {
            logger.error("error", e);
        }
        executorService.shutdown();
    }

    private void clientHandler(Socket clientSocket) {
        logger.info("client connected: {}", clientSocket.getRemoteSocketAddress());

//        System.out.println("clientSocket.getLocalAddress() = " + clientSocket.getLocalAddress());
//        System.out.println("clientSocket.getLocalSocketAddress() = " + clientSocket.getLocalSocketAddress());
//        System.out.println("clientSocket.getRemoteSocketAddress() = " + clientSocket.getRemoteSocketAddress());
//        System.out.println("clientSocket.getInetAddress() = " + clientSocket.getInetAddress());


        try (OutputStream out = clientSocket.getOutputStream();
             InputStream in = clientSocket.getInputStream()) {
            while (!Thread.currentThread().isInterrupted()) {
                // получил данные
                byte[] dataFromClient = getDataFromClient(in);

                // завершение + логирование
                if (dataFromClient.length == 0) {
                    logger.info("client disconnected: {}", clientSocket.getRemoteSocketAddress());
                    clientSocket.close();
                    return;
                }
                logger.atInfo()
                        .setMessage("from client as string: {} ")
//                        .addArgument(() -> Arrays.toString(dataFromClient))
                        .addArgument(() -> new String(dataFromClient))
                        .log();

                // отправил обратно
                out.write(dataFromClient);
            }
        } catch (IOException e) {
            logger.error("error", e);
        }
    }

    private byte[] getDataFromClient(InputStream in) throws IOException {
        List<byte[]> parts = new ArrayList<>();
        byte[] buffer = new byte[2];
        int readBytesTotal = 0;
        int readBytes;
        boolean finished = false;
        while (!finished && (readBytes = in.read(buffer)) > 0) {
            // основная работа
            parts.add(new byte[readBytes]);
            System.arraycopy(buffer, 0, parts.getLast(), 0, readBytes);
            readBytesTotal += readBytes;

            // если считаем что оказались в конце стрима
            if (in.available() == 0) {
                finished = true;
                logger.debug("message finished");
            }
        }
        // ИЛИ
        /*while ((readBytes = in.read(buffer)) == -1) {
            // основная работа
            parts.add(new byte[readBytes]);
            System.arraycopy(buffer, 0, parts.getLast(), 0, readBytes);
            readBytesTotal += readBytes;
        }*/
        logger.debug("read bytes: {}",readBytesTotal);

        if (readBytesTotal == 0) {
            logger.debug("void message");
            return EMPTY_ARRAY;
        }

        // собираем результат
        byte[] result = new byte[readBytesTotal];
        int resultIdx = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, resultIdx, part.length);
            resultIdx += part.length;
        }

        // удваиваем эхо
         byte[] result2 = new byte[readBytesTotal*2];
         System.arraycopy(result, 0, result2, 0, result.length);
         System.arraycopy(result, 0, result2, result.length, result.length);
        logger.debug("fill message");

        return result2;
    }
}
