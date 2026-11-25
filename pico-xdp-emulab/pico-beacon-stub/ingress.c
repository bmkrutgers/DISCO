/* beacon.h and the experiment configuration are prepended by stub.py. */
#include <uapi/linux/bpf.h>
int pico_ingress(struct xdp_md *ctx)
{
    nsec arrival = bpf_ktime_get_ns();
    byte *data = (byte *)(long)ctx->data;
    byte *end = (byte *)(long)ctx->data_end;
    return beacon_reply(data, end, arrival) ? XDP_TX : XDP_PASS;
}
