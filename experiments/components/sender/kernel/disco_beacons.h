/* SPDX-License-Identifier: GPL-2.0-or-later */
/* PICO rounds share a sender egress qdisc. SO_PRIORITY carries the local
 * receiver slot. Requests use 20 or 28 payload bytes. Replies use 28. */
#define PICO_SLOT_BASE 0x50490000U
#define PICO_MAX_ROUNDS 16
static ushort disco_probe_receivers;
static bool disco_scheduled_probes;
static bool disco_compact_probes;
module_param(disco_compact_probes, bool, 0444);
module_param(disco_scheduled_probes, bool, 0444);
module_param(disco_probe_receivers, ushort, 0444);
MODULE_PARM_DESC(disco_probe_receivers, "Number of local PICO sockets in a priority round (0 disables)");

struct pico_key {
	u8 session[16];
	__be32 seq;
	/* Both zero for periodic probes. Paired probes reuse the reply's
	 * 8-byte timestamp space to carry a request tag and the data coflow. */
	__be32 tag, coflow;
};

struct pico_round {
	struct list_head node;
	struct pico_key key;
	__be32 source;
	u64 expiry, first_dequeue;
	unsigned int received, next;
	struct sk_buff *slots[DISCO_MAX_RECEIVERS];
};

struct pico_queue {
	struct sk_buff_head scheduled;
	struct list_head pending, ready;
	unsigned int rounds;
	struct {
		__be32 source, coflow, seq;
	} complete[DISCO_MAX_MESSAGES];
	unsigned int cursor;
};

static bool disco_batch_beacons;
module_param(disco_batch_beacons, bool, 0444);
MODULE_PARM_DESC(disco_batch_beacons, "Require a complete matching beacon round for application batches");

static bool pico_has_batch(const struct pico_queue *q, __be32 source,
			   __be32 coflow, __be64 message)
{
	u64 id = be64_to_cpu(message);
	unsigned int i;

	if (!coflow || id > U32_MAX)
		return false;
	for (i = 0; i < ARRAY_SIZE(q->complete); i++)
		if (q->complete[i].source == source && q->complete[i].coflow == coflow &&
		    q->complete[i].seq == cpu_to_be32((u32)id))
			return true;
	return false;
}

static int pico_enqueue(struct pico_queue *q, struct Qdisc *sch,
			struct sk_buff *skb, struct sk_buff **to_free)
{
	unsigned int slot = skb->priority - PICO_SLOT_BASE;
	int off = skb_network_offset(skb);
	struct {
		struct iphdr ip;
		struct udphdr udp;
		struct pico_key key;
	} __packed wire = {};
	unsigned int wire_len = sizeof(wire) - (disco_compact_probes ? 8 : 0);
	struct pico_round *r;
	u64 now = ktime_get_ns();

	if (slot >= disco_probe_receivers || !skb->sk || skb->protocol != htons(ETH_P_IP) ||
	    off < 0 || skb_is_gso(skb) || skb_copy_bits(skb, off, &wire, wire_len) ||
	    wire.ip.version != 4 || wire.ip.ihl != 5 || wire.ip.protocol != IPPROTO_UDP ||
	    wire.ip.frag_off & htons(IP_MF | IP_OFFSET) || wire.ip.tot_len != htons(wire_len) ||
	    wire.udp.dest != htons(49103) || wire.udp.len != htons(wire_len - sizeof(wire.ip)) ||
	    (disco_scheduled_probes && !disco_compact_probes && (!wire.key.coflow ||
	     (ntohl(wire.key.tag) >> 24) != 0x53 || !(ntohl(wire.key.tag) & 0xffffffU))) ||
	    (!disco_scheduled_probes &&
	     (wire.key.coflow ? wire.key.tag != cpu_to_be32(0x42415443) : !!wire.key.tag)) ||
	    sch->q.qlen >= sch->limit)
		return qdisc_drop(skb, sch, to_free);

	if (disco_scheduled_probes) {
		/* Userspace releases each slot at its own measured RTT offset. */
		__skb_queue_tail(&q->scheduled, skb);
		sch->q.qlen++;
		qdisc_qstats_backlog_inc(sch, skb);
		return NET_XMIT_SUCCESS;
	}

	list_for_each_entry(r, &q->pending, node) {
		if (r->source == wire.ip.saddr && !memcmp(&r->key, &wire.key, sizeof(r->key)))
			goto found;
	}
	list_for_each_entry(r, &q->ready, node) {
		if (r->source == wire.ip.saddr && !memcmp(&r->key, &wire.key, sizeof(r->key)))
			return qdisc_drop(skb, sch, to_free);
	}
	if (q->rounds >= PICO_MAX_ROUNDS)
		return qdisc_drop(skb, sch, to_free);
	r = kzalloc(sizeof(*r), GFP_ATOMIC);
	if (!r)
		return qdisc_drop(skb, sch, to_free);
	r->source = wire.ip.saddr;
	r->key = wire.key;
	r->expiry = now + (u64)disco_assembly_timeout_ms * NSEC_PER_MSEC;
	list_add_tail(&r->node, &q->pending);
	q->rounds++;
found:
	if (r->slots[slot] || now >= r->expiry)
		return qdisc_drop(skb, sch, to_free);
	r->slots[slot] = skb;
	skb->priority = 0;
	sch->q.qlen++;
	qdisc_qstats_backlog_inc(sch, skb);
	if (++r->received == disco_probe_receivers) {
		list_move_tail(&r->node, &q->ready);
		if (r->key.coflow) {
			unsigned int i = q->cursor++ % ARRAY_SIZE(q->complete);

			q->complete[i].source = r->source;
			q->complete[i].coflow = r->key.coflow;
			q->complete[i].seq = r->key.seq;
		}
	}
	return NET_XMIT_SUCCESS;
}

/* Only completed rounds are eligible. Stay at the head until the last slot. */
static struct sk_buff *pico_dequeue(struct pico_queue *q, struct Qdisc *sch, u64 now)
{
	struct pico_round *r;
	struct sk_buff *skb;

	skb = __skb_dequeue(&q->scheduled);
	if (skb) {
		struct pico_key key = {};
		int off = skb_network_offset(skb) + sizeof(struct iphdr) + sizeof(struct udphdr);

		if (disco_trace && !skb_copy_bits(skb, off, &key, sizeof(key) - (disco_compact_probes ? 8 : 0)))
			pr_info("disco dev=%s scheduled_probe=%u receiver=%u coflow_id=%u message=%u probe_ns=%llu\n",
				qdisc_dev(sch)->name, ntohl(key.seq), skb->priority - PICO_SLOT_BASE,
				ntohl(key.coflow), ntohl(key.tag) & 0xffffffU, now);
		skb->priority = 0;
		goto dequeued;
	}
	if (list_empty(&q->ready))
		return NULL;
	r = list_first_entry(&q->ready, struct pico_round, node);
	if (!r->next)
		r->first_dequeue = now;
	skb = r->slots[r->next];
	if (disco_trace && r->key.coflow)
		pr_info("disco dev=%s batch_beacon=%u message=%u receiver=%u probe_ns=%llu\n",
			qdisc_dev(sch)->name, ntohl(r->key.coflow), ntohl(r->key.seq), r->next, now);
	r->slots[r->next++] = NULL;
	if (r->next == disco_probe_receivers) {
		if (disco_trace && !r->key.coflow)
			pr_info("disco dev=%s probe_round=%u receivers=%u first_ns=%llu last_ns=%llu\n",
				qdisc_dev(sch)->name, ntohl(r->key.seq), r->received, r->first_dequeue, now);
		list_del(&r->node);
		kfree(r);
		q->rounds--;
	}
dequeued:
	sch->q.qlen--;
	skb_mark_not_on_list(skb);
	qdisc_qstats_backlog_dec(sch, skb);
	qdisc_bstats_update(sch, skb);
	return skb;
}

static void pico_discard(struct pico_queue *q, struct pico_round *r, struct Qdisc *sch)
{
	unsigned int slot, bytes = 0, packets = 0;

	for (slot = 0; slot < disco_probe_receivers; slot++) {
		struct sk_buff *skb = r->slots[slot];

		if (!skb)
			continue;
		if (sch) {
			bytes += qdisc_pkt_len(skb);
			packets++;
			qdisc_qstats_backlog_dec(sch, skb);
			qdisc_qstats_drop(sch);
		}
		kfree_skb(skb);
	}
	if (sch) {
		sch->q.qlen -= packets;
		qdisc_tree_reduce_backlog(sch, packets, bytes);
	}
	list_del(&r->node);
	kfree(r);
	q->rounds--;
}

static u64 pico_expire(struct pico_queue *q, struct Qdisc *sch, u64 now)
{
	while (!list_empty(&q->pending)) {
		struct pico_round *r = list_first_entry(&q->pending, struct pico_round, node);

		if (now < r->expiry)
			return r->expiry;
		pico_discard(q, r, sch);
	}
	return U64_MAX;
}

static void pico_reset(struct pico_queue *q)
{
	struct pico_round *r, *tmp;

	skb_queue_purge(&q->scheduled);
	list_splice_tail_init(&q->ready, &q->pending);
	list_for_each_entry_safe(r, tmp, &q->pending, node)
		pico_discard(q, r, NULL);
	memset(q->complete, 0, sizeof(q->complete));
}
