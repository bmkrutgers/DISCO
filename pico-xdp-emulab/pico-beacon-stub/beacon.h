/* PICO IPv4 beacon, UDP/49103, on a single experiment interface.
 * The loader supplies four router IP bytes, four sink IP bytes, and the session.
 * All multibyte packet fields are in network byte order. */
typedef unsigned char byte;
typedef unsigned int u32p;
typedef unsigned long long nsec;

static inline unsigned int word(const byte *p)
{
    return ((unsigned int)p[0] << 8) | p[1];
}

static inline void swap_byte(byte *a, byte *b)
{
    byte tmp = *a;
    *a = *b;
    *b = tmp;
}

/* 0 passes the original frame; 1 transmits the modified frame on the RX NIC. */
static __attribute__((always_inline)) inline int
beacon_ip_offset(byte *eth, byte *end, unsigned int payload_bytes)
{
    const byte router_ip[4] = ROUTER_BYTES;
    const byte sink_ip[4] = SINK_BYTES;
    const byte session[16] = SESSION_BYTES;
    if (eth + 14 > end)
        return 0;
    unsigned int protocol = word(eth + 12);
    byte *ip = eth + 14;
    int offset = 14;
#pragma unroll
    for (int i = 0; i < 2; i++) {
        if (protocol == 0x8100 || protocol == 0x88a8) {
            if (ip + 4 > end)
                return 0;
            protocol = word(ip + 2);
            ip += 4;
            offset += 4;
        }
    }
    /* 20 IPv4 + 8 UDP + 28 PICO. Ignore options and fragments. */
    if (protocol != 0x0800 || ip + 28 + payload_bytes > end || ip[0] != 0x45 ||
        ip[9] != 17 || word(ip + 2) != 28 + payload_bytes || (word(ip + 6) & 0x3fff))
        return 0;
#pragma unroll
    for (int i = 0; i < 4; i++) {
        if (ip[12+i] != router_ip[i] || ip[16+i] != sink_ip[i])
            return 0;
    }
    byte *udp = ip + 20;
    if (word(udp + 2) != 49103 || word(udp + 4) != 8 + payload_bytes)
        return 0;
    byte *payload = udp + 8;
#pragma unroll
    for (int i = 0; i < 16; i++) {
        if (payload[i] != session[i])
            return 0;
    }
    return offset;
}

/* All packet pointers must be reloaded after XDP grows the frame. */
static __attribute__((always_inline)) inline int
expand_beacon(byte *eth, byte *end, int offset)
{
    if (offset != 14 && offset != 18 && offset != 22)
        return 0;
    byte *ip = eth + offset;
    if (ip + 56 > end)
        return 0;
    ip[3] = 56;
    ip[25] = 36;
    ip[10] = ip[11] = 0;
    u32p sum = 0;
#pragma unroll
    for (int i = 0; i < 20; i += 2)
        sum += word(ip+i);
    sum = (sum & 65535) + (sum >> 16);
    sum = ~(sum + (sum >> 16)) & 65535;
    ip[10] = sum >> 8;
    ip[11] = (byte)sum;
#pragma unroll
    for (int i = 48; i < 56; i++)
        ip[i] = 0;
    return 1;
}

static __attribute__((always_inline)) inline int
beacon_reply(byte *eth, byte *end, nsec ingress_ns)
{
    int offset = beacon_ip_offset(eth, end, 28);
    if (offset != 14 && offset != 18 && offset != 22)
        return 0;
    byte *ip = eth + offset;
    if (ip + 56 > end)
        return 0;
    byte *udp = ip + 20, *payload = udp + 8;
    /* An application batch uses the same 32-bit sequence as the data and
     * tags the request with "BATC" and its nonzero 32-bit coflow. */
    u32p tag = ((u32p)word(payload+20) << 16) | word(payload+22);
    u32p flow = ((u32p)word(payload+24) << 16) | word(payload+26);
    /* Scheduled requests carry an S prefix and the target application ID. */
    int scheduled = (tag >> 24) == 0x53 && (tag & 0xffffffU);
    if (flow ? (tag != 0x42415443U && !scheduled) : tag != 0)
        return 0;
#pragma unroll
    for (int i = 0; i < 8; i++)
        payload[20+i] = (byte)(ingress_ns >> (56 - 8*i));
#pragma unroll
    for (int i = 0; i < 6; i++)
        swap_byte(eth+i, eth+6+i);
#pragma unroll
    for (int i = 0; i < 4; i++)
        swap_byte(ip+12+i, ip+16+i);
    swap_byte(udp, udp+2);
    swap_byte(udp+1, udp+3);
    /* Swapping IPs preserves the IPv4 header checksum. Compute the UDP
     * checksum over the pseudo-header and the entire modified datagram. */
    udp[6] = udp[7] = 0;
    u32p sum = 17 + 36;
#pragma unroll
    for (int i = 12; i < 20; i += 2)
        sum += word(ip+i);
#pragma unroll
    for (int i = 0; i < 36; i += 2)
        sum += word(udp+i);
    sum = (sum & 65535) + (sum >> 16);
    sum = (sum & 65535) + (sum >> 16);
    unsigned int checksum = (~sum) & 65535;
    if (!checksum)
        checksum = 65535;
    udp[6] = checksum >> 8;
    udp[7] = (byte)checksum;
    return 1;
}
