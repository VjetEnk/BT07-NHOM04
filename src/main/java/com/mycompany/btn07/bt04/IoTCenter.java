package com.mycompany.btn07.bt04;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * @author Nguyen Viet Anh - MSSV: 2380614821 (Nhom 04)
 */
public class IoTCenter {
    static class SensorState {
        String sensorId;
        String udpEndpoint = "N/A";
        double temperature;
        double humidity;
        int lastSeq = 0;
        long receivedCount = 0;
        long lostCount = 0;
        long lastSeenMillis = System.currentTimeMillis();
        long lastArrivalNano = 0;
        double maxGapMs = 0.0;
        double maxTempThreshold = 40.0;
        double maxHumThreshold = 85.0;
        DataOutputStream tcpOut;
        Socket tcpSocket;

        synchronized void updateTelemetry(String endpoint, int seq, double temp, double hum) {
            long nowMs = System.currentTimeMillis();
            long nowNano = System.nanoTime();
            this.udpEndpoint = endpoint;

            if (lastArrivalNano > 0) {
                double gapMs = (nowNano - lastArrivalNano) / 1_000_000.0;
                if (gapMs > maxGapMs) {
                    maxGapMs = gapMs;
                }
            }
            this.lastArrivalNano = nowNano;

            if (lastSeq > 0 && seq > lastSeq + 1) {
                lostCount += (seq - lastSeq - 1);
            } else if (seq < lastSeq) {
                // Gói đến muộn hoặc cảm biến khởi động lại từ seq=1
                if (seq == 1) {
                    lastSeq = 0;
                    lostCount = 0;
                    maxGapMs = 0.0;
                }
            }
            if (seq > lastSeq) {
                lastSeq = seq;
            }
            receivedCount++;
            this.temperature = temp;
            this.humidity = hum;
            this.lastSeenMillis = nowMs;
        }

        boolean isOnline() {
            return (System.currentTimeMillis() - lastSeenMillis) <= 3000;
        }
    }

    private final ConcurrentHashMap<String, SensorState> sensors = new ConcurrentHashMap<>();
    private final CidrMatcher cidrMatcher = new CidrMatcher();
    private final ExecutorService tcpPool = Executors.newFixedThreadPool(60);
    private final AtomicLong totalUdpPackets = new AtomicLong(0);
    private volatile boolean autoPrintTable = true;

    public IoTCenter() throws UnknownHostException {
        // Mặc định cho phép dải Tailscale (100.64.0.0/10), Localhost và LAN nội bộ
        cidrMatcher.addCidr("100.64.0.0/10");
        cidrMatcher.addCidr("127.0.0.0/8");
        cidrMatcher.addCidr("192.168.0.0/16");
    }

    public void start() {
        new Thread(this::runUdpServer, "UDP-Receiver-6041").start();
        new Thread(this::runTcpServer, "TCP-Control-6040").start();
        new Thread(this::runDashboardPrinter, "Dashboard-Printer").start();
        runConsoleCommandLoop();
    }

    private void runUdpServer() {
        try (DatagramSocket udpSocket = new DatagramSocket(PacketProtocol.UDP_PORT)) {
            System.out.println("[CENTER] UDP Telemetry Server dang lang nghe cong " + PacketProtocol.UDP_PORT);
            byte[] buf = new byte[1024];
            while (true) {
                DatagramPacket pkt = new DatagramPacket(buf, buf.length);
                udpSocket.receive(pkt);

                // 1. Kiểm tra CIDR Allowlist
                if (!cidrMatcher.isAllowed(pkt.getAddress())) {
                    System.out.println("[SECURITY-LOG] Tu choi goi UDP tu IP ngoai CIDR cho phep: " + pkt.getAddress().getHostAddress());
                    continue;
                }

                // 2. Giải mã & kiểm tra 4 byte G041
                try {
                    PacketProtocol.TelemetryData td = PacketProtocol.parseUdpPacket(pkt.getData(), pkt.getLength());
                    if (td.type == PacketProtocol.UDP_TELEMETRY) {
                        totalUdpPackets.incrementAndGet();
                        String ep = pkt.getAddress().getHostAddress() + ":" + pkt.getPort();
                        SensorState state = sensors.computeIfAbsent(td.sensorId, id -> {
                            SensorState s = new SensorState();
                            s.sensorId = id;
                            return s;
                        });
                        state.updateTelemetry(ep, td.seq, td.temperature, td.humidity);

                        // Gửi ngay gói Echo để Client đo chính xác RTT bằng System.nanoTime()
                        byte[] echoBytes = PacketProtocol.packUdpEcho(td.sensorId, td.seq, td.sentNano);
                        DatagramPacket echoPkt = new DatagramPacket(echoBytes, echoBytes.length, pkt.getAddress(), pkt.getPort());
                        udpSocket.send(echoPkt);
                    }
                } catch (IllegalArgumentException ex) {
                    System.out.println("[PROTOCOL-LOG] Huy goi UDP loi tu " + pkt.getAddress().getHostAddress() + ": " + ex.getMessage());
                }
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void runTcpServer() {
        try (ServerSocket serverSocket = new ServerSocket(PacketProtocol.TCP_PORT)) {
            System.out.println("[CENTER] TCP Control Server dang lang nghe cong " + PacketProtocol.TCP_PORT);
            while (true) {
                Socket client = serverSocket.accept();
                if (!cidrMatcher.isAllowed(client.getInetAddress())) {
                    System.out.println("[SECURITY-LOG] Tu choi ket noi TCP tu IP ngoai CIDR: " + client.getInetAddress().getHostAddress());
                    client.close();
                    continue;
                }
                tcpPool.submit(() -> handleTcpClient(client));
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void handleTcpClient(Socket socket) {
        String registeredId = null;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {

            while (!socket.isClosed()) {
                PacketProtocol.TcpMessage msg = PacketProtocol.readTcpPacket(in);
                registeredId = msg.sensorId;

                if (msg.cmdType == PacketProtocol.TCP_REGISTER) {
                    SensorState state = sensors.computeIfAbsent(registeredId, id -> {
                        SensorState s = new SensorState();
                        s.sensorId = id;
                        return s;
                    });
                    state.tcpOut = out;
                    state.tcpSocket = socket;
                    System.out.println("[TCP-CONNECT] Cam bien " + registeredId + " da dang ky kenh dieu khien tu " + socket.getRemoteSocketAddress());
                } else if (msg.cmdType == PacketProtocol.TCP_CMD_ACK) {
                    String ackText = new String(msg.payload, StandardCharsets.UTF_8);
                    System.out.println("\n[TCP-ACK] Phan hoi tu " + registeredId + ": " + ackText);
                } else if (msg.cmdType == PacketProtocol.TCP_TELEMETRY_BENCH) {
                    // Phục vụ bài đo so sánh TCP vs UDP ở Yêu cầu 2
                    ByteBuffer bb = ByteBuffer.wrap(msg.payload);
                    int seq = bb.getInt();
                    long sentNano = bb.getLong();
                    double temp = bb.getDouble();
                    double hum = bb.getDouble();

                    String ep = socket.getInetAddress().getHostAddress() + ":" + socket.getPort();
                    SensorState state = sensors.computeIfAbsent(registeredId, id -> {
                        SensorState s = new SensorState();
                        s.sensorId = id;
                        return s;
                    });
                    state.updateTelemetry(ep, seq, temp, hum);

                    // Echo ACK qua TCP
                    ByteBuffer reply = ByteBuffer.allocate(12);
                    reply.putInt(seq);
                    reply.putLong(sentNano);
                    PacketProtocol.writeTcpPacket(out, PacketProtocol.TCP_CMD_ACK, registeredId, reply.array());
                }
            }
        } catch (EOFException ignored) {
            System.out.println("[TCP-DISCONNECT] Cam bien " + registeredId + " da ngat ket noi TCP.");
        } catch (IOException e) {
            System.out.println("[TCP-LOG] Loi ket noi TCP (" + registeredId + "): " + e.getMessage());
        }
    }

    private void runDashboardPrinter() {
        long prevTotal = 0;
        while (true) {
            try {
                Thread.sleep(2000);
                long currentTotal = totalUdpPackets.get();
                double pps = (currentTotal - prevTotal) / 2.0;
                prevTotal = currentTotal;

                if (!autoPrintTable || sensors.isEmpty()) continue;

                System.out.println("\n================ BANG GIAM SAT CAM BIEN IoT (NHOM 04 - UDP 6041 / TCP 6040) ================");
                System.out.printf("Tai he thong: %.1f goi/giay | Tong cam bien: %d | CIDR cho phep: %d rules%n",
                        pps, sensors.size(), cidrMatcher.getRules().size());
                System.out.printf("%-12s | %-21s | %-8s | %-8s | %-6s | %-9s | %-8s | %-10s%n",
                        "Cam bien", "IP:Cong", "Nhiet do", "Do am", "Mat", "MaxGap", "TrangThai", "CanhBao");
                System.out.println("--------------------------------------------------------------------------------------------------------");

                List<String> keys = new ArrayList<>(sensors.keySet());
                Collections.sort(keys);
                for (String k : keys) {
                    SensorState s = sensors.get(k);
                    String status = s.isOnline() ? "ONLINE" : "OFFLINE";
                    String alert = (s.temperature > s.maxTempThreshold || s.humidity > s.maxHumThreshold) ? "VUOT NGUONG!" : "Binh thuong";
                    System.out.printf("%-12s | %-21s | %6.2f C | %6.2f %% | %-6d | %6.1f ms | %-8s | %-10s%n",
                            s.sensorId, s.udpEndpoint, s.temperature, s.humidity, s.lostCount, s.maxGapMs, status, alert);
                }
                System.out.println("Lenh: [pause] tam dung in | [resume] tiep tuc | [interval ID ms] | [threshold ID T H] | [stop ID] | [cidr add/clear]");
            } catch (InterruptedException ignored) {}
        }
    }

    private void runConsoleCommandLoop() {
        Scanner sc = new Scanner(System.in);
        while (sc.hasNextLine()) {
            String line = sc.nextLine().trim();
            if (line.isEmpty()) continue;
            String[] parts = line.split("\\s+");
            try {
                switch (parts[0].toLowerCase()) {
                    case "pause":
                        autoPrintTable = false;
                        System.out.println("Da tam dung tu dong in bang (go 'resume' de bat lai).");
                        break;
                    case "resume":
                        autoPrintTable = true;
                        break;
                    case "interval": {
                        String id = parts[1];
                        int ms = Integer.parseInt(parts[2]);
                        SensorState s = sensors.get(id);
                        if (s != null && s.tcpOut != null) {
                            byte[] p = ByteBuffer.allocate(4).putInt(ms).array();
                            PacketProtocol.writeTcpPacket(s.tcpOut, PacketProtocol.TCP_SET_INTERVAL, id, p);
                            System.out.println("Da gui lenh TCP SET_INTERVAL=" + ms + "ms toi " + id);
                        } else System.out.println("Khong tim thay kenh TCP cua " + id);
                        break;
                    }
                    case "threshold": {
                        String id = parts[1];
                        double maxT = Double.parseDouble(parts[2]);
                        double maxH = Double.parseDouble(parts[3]);
                        SensorState s = sensors.get(id);
                        if (s != null && s.tcpOut != null) {
                            s.maxTempThreshold = maxT;
                            s.maxHumThreshold = maxH;
                            byte[] p = ByteBuffer.allocate(16).putDouble(maxT).putDouble(maxH).array();
                            PacketProtocol.writeTcpPacket(s.tcpOut, PacketProtocol.TCP_SET_THRESHOLD, id, p);
                            System.out.println("Da gui lenh TCP SET_THRESHOLD toi " + id);
                        } else System.out.println("Khong tim thay kenh TCP cua " + id);
                        break;
                    }
                    case "stop": {
                        String id = parts[1];
                        SensorState s = sensors.get(id);
                        if (s != null && s.tcpOut != null) {
                            PacketProtocol.writeTcpPacket(s.tcpOut, PacketProtocol.TCP_SHUTDOWN, id, new byte[0]);
                            System.out.println("Da gui lenh TCP SHUTDOWN toi " + id);
                        } else System.out.println("Khong tim thay kenh TCP cua " + id);
                        break;
                    }
                    case "cidr": {
                        if (parts[1].equalsIgnoreCase("add")) {
                            cidrMatcher.addCidr(parts[2]);
                            System.out.println("Da them CIDR: " + parts[2]);
                        } else if (parts[1].equalsIgnoreCase("clear")) {
                            cidrMatcher.clearAll();
                            System.out.println("Da xoa tat ca CIDR (moi IP deu bi chan).");
                        }
                        break;
                    }
                    default:
                        System.out.println("Cu phap: interval <ID> <ms> | threshold <ID> <T> <H> | stop <ID> | cidr add <subnet>");
                }
            } catch (Exception e) {
                System.out.println("Loi thuc thi lenh: " + e.getMessage());
            }
        }
    }

    public static void main(String[] args) throws UnknownHostException {
        new IoTCenter().start();
    }
}