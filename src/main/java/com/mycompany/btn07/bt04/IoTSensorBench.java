package com.mycompany.btn07.bt04;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.util.*;

/**
 * @author Nguyen Quoc Trung - MSSV: 2380602367 (Nhom 04)
 */
public class IoTSensorBench {
    static class Record {
        int seq;
        double oneWayLatencyMs;
        double interArrivalGapMs;
        boolean lost;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.out.println("Su dung: java com.mycompany.btn07.bt04.IoTSensorBench <Center_IP> <udp|tcp> <SoGoi=120> <FileCSV>");
            return;
        }
        String centerIp = args[0];
        String mode = args[1].toLowerCase();
        int totalPackets = Integer.parseInt(args[2]);
        String csvFile = args[3];
        String benchId = "BENCH-" + mode.toUpperCase();

        List<Record> records = new ArrayList<>();
        int receivedCount = 0;
        double sumLatency = 0, maxLatency = 0, maxGap = 0;
        long prevRecvNano = 0;

        if ("udp".equals(mode)) {
            try (DatagramSocket socket = new DatagramSocket()) {
                socket.setSoTimeout(1000); // Timeout chờ echo 1s
                InetAddress addr = InetAddress.getByName(centerIp);
                byte[] recvBuf = new byte[128];

                for (int seq = 1; seq <= totalPackets; seq++) {
                    long t0 = System.nanoTime();
                    byte[] pktBytes = PacketProtocol.packUdpTelemetry(benchId, seq, t0, 28.5, 65.0);
                    socket.send(new DatagramPacket(pktBytes, pktBytes.length, addr, PacketProtocol.UDP_PORT));

                    Record rec = new Record();
                    rec.seq = seq;
                    try {
                        while (true) {
                            DatagramPacket reply = new DatagramPacket(recvBuf, recvBuf.length);
                            socket.receive(reply);
                            PacketProtocol.TelemetryData td = PacketProtocol.parseUdpPacket(reply.getData(), reply.getLength());
                            if (td.type == PacketProtocol.UDP_ECHO_ACK && td.seq == seq) {
                                long nowNano = System.nanoTime();
                                // Độ trễ 1 chiều cảm biến -> trung tâm ước lượng = RTT / 2 (ms)
                                double latencyMs = ((nowNano - td.sentNano) / 1_000_000.0) / 2.0;
                                double gapMs = (prevRecvNano == 0) ? 500.0 : ((nowNano - prevRecvNano) / 1_000_000.0);
                                prevRecvNano = nowNano;

                                rec.lost = false;
                                rec.oneWayLatencyMs = latencyMs;
                                rec.interArrivalGapMs = gapMs;
                                receivedCount++;
                                sumLatency += latencyMs;
                                if (latencyMs > maxLatency) maxLatency = latencyMs;
                                if (gapMs > maxGap) maxGap = gapMs;
                                break;
                            }
                        }
                    } catch (SocketTimeoutException timeout) {
                        rec.lost = true;
                        rec.oneWayLatencyMs = -1;
                        rec.interArrivalGapMs = -1;
                    }
                    records.add(rec);

                    long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                    if (elapsedMs < 500) Thread.sleep(500 - elapsedMs);
                }
            }
        } else if ("tcp".equals(mode)) {
            try (Socket socket = new Socket(centerIp, PacketProtocol.TCP_PORT);
                 DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
                 DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()))) {

                for (int seq = 1; seq <= totalPackets; seq++) {
                    long t0 = System.nanoTime();
                    byte[] payload = ByteBuffer.allocate(28)
                            .putInt(seq).putLong(t0).putDouble(28.5).putDouble(65.0).array();
                    PacketProtocol.writeTcpPacket(out, PacketProtocol.TCP_TELEMETRY_BENCH, benchId, payload);

                    PacketProtocol.TcpMessage ack = PacketProtocol.readTcpPacket(in);
                    ByteBuffer rb = ByteBuffer.wrap(ack.payload);
                    int ackSeq = rb.getInt();
                    long sentNano = rb.getLong();

                    long nowNano = System.nanoTime();
                    double latencyMs = ((nowNano - sentNano) / 1_000_000.0) / 2.0;
                    double gapMs = (prevRecvNano == 0) ? 500.0 : ((nowNano - prevRecvNano) / 1_000_000.0);
                    prevRecvNano = nowNano;

                    Record rec = new Record();
                    rec.seq = ackSeq;
                    rec.lost = false;
                    rec.oneWayLatencyMs = latencyMs;
                    rec.interArrivalGapMs = gapMs;
                    records.add(rec);

                    receivedCount++;
                    sumLatency += latencyMs;
                    if (latencyMs > maxLatency) maxLatency = latencyMs;
                    if (gapMs > maxGap) maxGap = gapMs;

                    long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                    if (elapsedMs < 500) Thread.sleep(500 - elapsedMs);
                }
            }
        }

        double avgLatency = (receivedCount > 0) ? (sumLatency / receivedCount) : 0;
        double lossPct = 100.0 * (totalPackets - receivedCount) / totalPackets;

        try (PrintWriter pw = new PrintWriter(new FileWriter(csvFile))) {
            pw.println("seq,lost,latency_ms,gap_ms");
            for (Record r : records) {
                pw.printf(Locale.US, "%d,%b,%.3f,%.3f%n", r.seq, r.lost, r.oneWayLatencyMs, r.interArrivalGapMs);
            }
        }

        System.out.println("\n=== KET QUA DO (" + mode.toUpperCase() + ") -> LUU TAI " + csvFile + " ===");
        System.out.printf("Do tre trung binh : %.2f ms%n", avgLatency);
        System.out.printf("Do tre lon nhat   : %.2f ms%n", maxLatency);
        System.out.printf("Khoang trong Max  : %.2f ms%n", maxGap);
        System.out.printf("Ti le mat goi     : %.2f %% (%d/%d)%n", lossPct, (totalPackets - receivedCount), totalPackets);
    }
}