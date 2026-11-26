/* beacon.h and the experiment configuration are prepended by stub.py. */
#include <uapi/linux/bpf.h>
int pico_ingress(struct xdp_md *ctx)
{
    nsec arrival = bpf_ktime_get_ns();
    byte *data = (byte *)(long)ctx->data;
    byte *end = (byte *)(long)ctx->data_end;
#ifdef PICO_COMPACT_REQUEST
    int offset = beacon_ip_offset(data, end, 20);
    if (!offset)
        return XDP_PASS;
    if (bpf_xdp_adjust_tail(ctx, 8))
        return XDP_DROP;
    data = (byte *)(long)ctx->data;
    end = (byte *)(long)ctx->data_end;
    if (!expand_beacon(data, end, offset))
        return XDP_DROP;
    return beacon_reply(data, end, arrival) ? XDP_TX : XDP_DROP;
#else
    return beacon_reply(data, end, arrival) ? XDP_TX : XDP_PASS;
#endif
}
