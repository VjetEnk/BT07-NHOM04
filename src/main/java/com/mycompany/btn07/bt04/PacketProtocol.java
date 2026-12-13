package com.mycompany.btn07.bt04;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * @author Ta Van Linh - MSSV: 2380604364 - Lop: 23DTHE5 (Nhom 04)
 */
public class PacketProtocol {
    public static final String MAGIC_STR = "G041";
    public static final byte[] MAGIC_BYTES = MAGIC_STR.getBytes(StandardCharsets.US_ASCII);
    public static final int TCP_PORT = 6040;
    public static final int UDP_PORT = 6041;
    public static final int SENSOR_ID_LEN = 16;

    // Loại gói UDP
    public static final byte UDP_TELEMETRY = 0x01; // 49 bytes
    public static final byte UDP_ECHO_ACK  = 0x02; // 33 bytes

    // Loại gói TCP
    public static final byte TCP_REGISTER      = 0x10;
    public static final byte TCP_SET_INTERVAL  = 0x11;
    public static final byte TCP_SET_THRESHOLD = 0x12;
    public static final byte TCP_SHUTDOWN      = 0x13;
    public static final byte TCP_CMD_ACK       = 0x14;
    public static final byte TCP_TELEMETRY_BENCH = 0x20;

    public static class TelemetryData {
        public byte type;
        public String sensorId;
        public int seq;
        public long sentNano;
        public double temperature;
        public double humidity;
    }

    public static class TcpMessage {
        public byte cmdType;
        public String sensorId;
        public byte[] payload;
    }

    public static byte[] encodeFixedId(String sensorId) {
        byte[] out = new byte[SENSOR_ID_LEN];
        byte[] raw = sensorId.getBytes(StandardCharsets.UTF_8);
        System.arraycopy(raw, 0, out, 0, Math.min(raw.length, SENSOR_ID_LEN));
        return out;
    }

    public static String decodeFixedId(byte[] buf) {
        int len = 0;
        while (len < buf.length && buf[len] != 0) len++;
        return new String(buf, 0, len, StandardCharsets.UTF_8).trim();
    }

    public static boolean checkMagic(byte[] data, int offset) {
        if (data == null || data.length - offset < 4) return false;
        for (int i = 0; i < 4; i++) {
            if (data[offset + i] != MAGIC_BYTES[i]) return false;
        }
        return true;
    }

    // Đóng gói UDP Telemetry (49 bytes): G041(4) + Type(1) + SensorID(16) + Seq(4) + Nano(8) + Temp(8) + Hum(8)
    public static byte[] packUdpTelemetry(String sensorId, int seq, long sentNano, double temp, double hum) {
        ByteBuffer bb = ByteBuffer.allocate(49);
        bb.put(MAGIC_BYTES);
        bb.put(UDP_TELEMETRY);
        bb.put(encodeFixedId(sensorId));
        bb.putInt(seq);
        bb.putLong(sentNano);
        bb.putDouble(temp);
        bb.putDouble(hum);
        return bb.array();
    }

    // Đóng gói UDP Echo phản hồi đo RTT (33 bytes)
    public static byte[] packUdpEcho(String sensorId, int seq, long sentNano) {
        ByteBuffer bb = ByteBuffer.allocate(33);
        bb.put(MAGIC_BYTES);
        bb.put(UDP_ECHO_ACK);
        bb.put(encodeFixedId(sensorId));
        bb.putInt(seq);
        bb.putLong(sentNano);
        return bb.array();
    }

    public static TelemetryData parseUdpPacket(byte[] data, int length) throws IllegalArgumentException {
        if (!checkMagic(data, 0)) {
            throw new IllegalArgumentException("Sai 4-byte dinh danh (yeu cau G041)");
        }
        if (length < 33) {
            throw new IllegalArgumentException("Goi UDP qua ngan: " + length + " bytes");
        }
        ByteBuffer bb = ByteBuffer.wrap(data, 4, length - 4);
        TelemetryData td = new TelemetryData();
        td.type = bb.get();
        byte[] idBytes = new byte[SENSOR_ID_LEN];
        bb.get(idBytes);
        td.sensorId = decodeFixedId(idBytes);
        td.seq = bb.getInt();
        td.sentNano = bb.getLong();
        if (td.type == UDP_TELEMETRY && length >= 49) {
            td.temperature = bb.getDouble();
            td.humidity = bb.getDouble();
        }
        return td;
    }

    // Gửi gói TCP có framing chuẩn: G041(4) + CmdType(1) + SensorID(16) + Len(2) + Payload(Len)
    public static synchronized void writeTcpPacket(DataOutputStream out, byte cmdType, String sensorId, byte[] payload) throws IOException {
        if (payload == null) payload = new byte[0];
        out.write(MAGIC_BYTES);
        out.writeByte(cmdType);
        out.write(encodeFixedId(sensorId));
        out.writeShort(payload.length);
        if (payload.length > 0) {
            out.write(payload);
        }
        out.flush();
    }

    // Đọc gói TCP từ luồng
    public static TcpMessage readTcpPacket(DataInputStream in) throws IOException {
        byte[] magic = new byte[4];
        in.readFully(magic);
        if (!Arrays.equals(magic, MAGIC_BYTES)) {
            throw new IOException("Sai 4-byte dinh danh TCP (khong phai G041)");
        }
        TcpMessage msg = new TcpMessage();
        msg.cmdType = in.readByte();
        byte[] idBytes = new byte[SENSOR_ID_LEN];
        in.readFully(idBytes);
        msg.sensorId = decodeFixedId(idBytes);
        int len = in.readUnsignedShort();
        msg.payload = new byte[len];
        if (len > 0) {
            in.readFully(msg.payload);
        }
        return msg;
    }
}