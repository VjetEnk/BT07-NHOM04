package com.mycompany.btn07.bt04;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * @author Nguyen Ngoc Gia Huy - MSSV: 2380600852 (Nhom 04)
 */
public class CidrMatcher {
    public static class CidrRule {
        public final String notation;
        public final byte[] networkBytes;
        public final int prefixLength;

        public CidrRule(String cidr) throws UnknownHostException {
            this.notation = cidr.trim();
            String[] parts = this.notation.split("/");
            if (parts.length != 2) {
                throw new IllegalArgumentException("Dinh dang CIDR khong hop le: " + cidr);
            }
            InetAddress addr = InetAddress.getByName(parts[0]);
            this.networkBytes = addr.getAddress();
            this.prefixLength = Integer.parseInt(parts[1]);
            int maxBits = this.networkBytes.length * 8;
            if (prefixLength < 0 || prefixLength > maxBits) {
                throw new IllegalArgumentException("Prefix length khong hop le: " + prefixLength);
            }
        }
    }

    private final List<CidrRule> allowedRules = new CopyOnWriteArrayList<>();

    public void addCidr(String cidr) throws UnknownHostException {
        allowedRules.add(new CidrRule(cidr));
    }

    public void clearAll() {
        allowedRules.clear();
    }

    public List<CidrRule> getRules() {
        return allowedRules;
    }

    public boolean isAllowed(InetAddress remoteAddr) {
        byte[] ipBytes = remoteAddr.getAddress();
        for (CidrRule rule : allowedRules) {
            if (matches(ipBytes, rule.networkBytes, rule.prefixLength)) {
                return true;
            }
        }
        return false;
    }

    // Tự viết thuật toán so khớp từng bit từ mảng byte[] của InetAddress
    private boolean matches(byte[] ip, byte[] net, int prefixLen) {
        if (ip.length != net.length) return false; // Không cùng IPv4 hoặc IPv6

        int fullBytes = prefixLen / 8;
        int remainingBits = prefixLen % 8;

        for (int i = 0; i < fullBytes; i++) {
            if (ip[i] != net[i]) return false;
        }

        if (remainingBits > 0) {
            int mask = (0xFF << (8 - remainingBits)) & 0xFF;
            if ((ip[fullBytes] & mask) != (net[fullBytes] & mask)) {
                return false;
            }
        }
        return true;
    }
}