package com.mycompany.btn07.bt04;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Random;

/**
 * @author Nguyen Ngoc Gia Huy - MSSV: 2380600852 (Nhom 04)
 */
public class IoTSensor implements Runnable {
    private final String sensorId;
    private final String centerIp;
    private volatile int intervalMs;
    private volatile double maxTemp = 40.0;
    private volatile double maxHum = 85.0;
    private volatile boolean running = true;

    public IoTSensor(String sensorId, String centerIp, int intervalMs) {
        this.sensorId = sensorId;
        this.centerIp = centerIp;
        this.intervalMs = intervalMs;
    }

    @Override
    public void run() {
        Random rnd = new Random();
        try (Socket tcpSocket = new Socket(centerIp, PacketProtocol.TCP_PORT);
             DataOutputStream tcpOut = new DataOutputStream(new BufferedOutputStream(tcpSocket.getOutputStream()));
             DataInputStream tcpIn = new DataInputStream(new BufferedInputStream(tcpSocket.getInputStream()));
             DatagramSocket udpSocket = new DatagramSocket()) {

            InetAddress centerAddr = InetAddress.getByName(centerIp);

            // 1. Đăng ký kênh điều khiển TCP 6040
            PacketProtocol.writeTcpPacket(tcpOut, PacketProtocol.TCP_REGISTER, sensorId, new byte[0]);
            System.out.println("[" + sensorId + "] Da ket noi TCP dieu khien toi " + centerIp + ":" + PacketProtocol.TCP_PORT);

            // 2. Luồng lắng nghe lệnh từ Center qua TCP 6040
            Thread cmdListener = new Thread(() -> {
                try {
                    while (running && !tcpSocket.isClosed()) {
                        PacketProtocol.TcpMessage cmd = PacketProtocol.readTcpPacket(tcpIn);
                        String ackMsg;
                        if (cmd.cmdType == PacketProtocol.TCP_SET_INTERVAL) {
                            int newMs = ByteBuffer.wrap(cmd.payload).getInt();
                            this.intervalMs = newMs;
                            ackMsg = "OK - Da doi chu ky gui thanh " + newMs + " ms";
                        } else if (cmd.cmdType == PacketProtocol.TCP_SET_THRESHOLD) {
                            ByteBuffer bb = ByteBuffer.wrap(cmd.payload);
                            this.maxTemp = bb.getDouble();
                            this.maxHum = bb.getDouble();
                            ackMsg = String.format("OK - Da dat nguong Temp=%.1f, Hum=%.1f", maxTemp, maxHum);
                        } else if (cmd.cmdType == PacketProtocol.TCP_SHUTDOWN) {
                            ackMsg = "OK - Cam bien " + sensorId + " dang tat...";
                            PacketProtocol.writeTcpPacket(tcpOut, PacketProtocol.TCP_CMD_ACK, sensorId, ackMsg.getBytes(StandardCharsets.UTF_8));
                            System.out.println("[" + sensorId + "] Nhan lenh SHUTDOWN tu Center -> Dung hoat dong.");
                            this.running = false;
                            break;
                        } else {
                            ackMsg = "ERR - Lenh khong ho tro";
                        }
                        System.out.println("[" + sensorId + "] Thuc thi lenh TCP -> " + ackMsg);
                        PacketProtocol.writeTcpPacket(tcpOut, PacketProtocol.TCP_CMD_ACK, sensorId, ackMsg.getBytes(StandardCharsets.UTF_8));
                    }
                } catch (IOException e) {
                    if (running) System.out.println("[" + sensorId + "] Mat ket noi TCP dieu khien.");
                }
            });
            cmdListener.setDaemon(true);
            cmdListener.start();

            // 3. Vòng lặp gửi dữ liệu định kỳ qua UDP 6041
            int seq = 0;
            while (running) {
                seq++;
                double temp = 26.0 + rnd.nextDouble() * 10.0;
                double hum = 55.0 + rnd.nextDouble() * 25.0;
                long sentNano = System.nanoTime();

                byte[] payload = PacketProtocol.packUdpTelemetry(sensorId, seq, sentNano, temp, hum);
                DatagramPacket pkt = new DatagramPacket(payload, payload.length, centerAddr, PacketProtocol.UDP_PORT);
                udpSocket.send(pkt);

                if (seq % 10 == 1) {
                    System.out.printf("[%s] Da gui UDP seq=%d (Temp=%.2f C, Hum=%.2f %%) toi %s:%d%n",
                            sensorId, seq, temp, hum, centerIp, PacketProtocol.UDP_PORT);
                }
                Thread.sleep(intervalMs);
            }
        } catch (Exception e) {
            System.err.println("[" + sensorId + "] Loi: " + e.getMessage());
        }
    }

    // Tham số: <centerIp> <soLuongCamBien> <prefixTen>
    // Ví dụ máy 1 chạy 10 cảm biến: java ... IoTSensor 100.111.11.19 10 SENSOR-A
    // Ví dụ máy 2 chạy 10 cảm biến: java ... IoTSensor 100.111.11.19 10 SENSOR-B
    public static void main(String[] args) {
        if (args.length < 1) {
            System.out.println("Su dung: java com.mycompany.btn07.bt04.IoTSensor <Center_IP> [SoLuong=1] [Prefix=SENSOR]");
            return;
        }
        String centerIp = args[0];
        int count = (args.length >= 2) ? Integer.parseInt(args[1]) : 1;
        String prefix = (args.length >= 3) ? args[2] : "SENSOR";

        for (int i = 1; i <= count; i++) {
            String id = String.format("%s-%02d", prefix, i);
            new Thread(new IoTSensor(id, centerIp, 500)).start();
        }
    }
}