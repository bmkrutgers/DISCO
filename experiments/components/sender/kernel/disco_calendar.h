/* SPDX-License-Identifier: GPL-2.0-or-later */
#ifndef DISCO_CALENDAR_H
#define DISCO_CALENDAR_H

#include <linux/ip.h>
#include <linux/math64.h>
#include <linux/udp.h>
#include <net/ip.h>

#define DISCO_MAGIC 0x44495332 /* DIS2 */
#define DISCO_VERSION 1
#define DISCO_BATCH_PLAN_ATTR 0x3000
static bool disco_require_plan;
module_param(disco_require_plan, bool, 0444);
MODULE_PARM_DESC(disco_require_plan, "Require a complete locally committed plan before batch enqueue");
#define DISCO_MAX_RECEIVERS 16
#define DISCO_MAX_PACKETS 64
#define DISCO_MAX_MESSAGES 128
#define DISCO_PACKET_LIMIT 2048
#define DISCO_MAX_HOLD_US 500000

static ushort disco_port;
module_param(disco_port, ushort, 0444);
MODULE_PARM_DESC(disco_port, "Trusted IPv4 UDP destination port (0 = plain FQ)");

static uint disco_bucket_us = 1000;
module_param(disco_bucket_us, uint, 0444);
MODULE_PARM_DESC(disco_bucket_us, "Calendar bucket width in microseconds");

static uint disco_assembly_timeout_ms = 100;
module_param(disco_assembly_timeout_ms, uint, 0444);
MODULE_PARM_DESC(disco_assembly_timeout_ms, "Incomplete message lifetime in milliseconds");

static uint disco_reference_delay_us;
module_param(disco_reference_delay_us, uint, 0444);
MODULE_PARM_DESC(disco_reference_delay_us, "Test-only delay before reference dequeue");

static bool disco_trace;
module_param(disco_trace, bool, 0444);
MODULE_PARM_DESC(disco_trace, "Log appointments and dequeue timestamps for smoke tests");

/* Payload header in network byte order. The sender routes each copy normally. */
struct disco_wire {
	__be32 magic;
	__be32 coflow;
	__be64 message;
	__be32 hold_us;
	__be16 index;
	__be16 count;
	u8 receiver;
	u8 receivers;
	u8 reference;
	u8 version;
} __packed;

struct disco_message;

struct disco_group {
	struct rb_node node;
	struct disco_message *message;
	u64 eligible_ns;
	u32 hold_us;
	u16 received;
	u16 next;
	u8 receiver;
};

struct disco_message {
	struct list_head active;
	struct list_head assembly;
	__be32 source;
	u32 coflow;
	u64 id;
	u64 expiry_ns;
	u64 ready_ns;
	u64 reference_eligible_ns;
	u64 reference_dequeue_ns;
	u16 queued;
	u16 count;
	u8 receivers;
	u8 reference;
	struct disco_group groups[DISCO_MAX_RECEIVERS];
	struct sk_buff *packets[];
};

struct disco_state {
	struct list_head messages;
	struct list_head assembling;
	/* Sparse calendar: exact eligibility orders groups by bucket, then by
	 * time inside that bucket. Equal appointments keep insertion order.
	 */
	struct rb_root_cached calendar;
	u32 active;
	u32 queued;
};

static void disco_state_init(struct disco_state *state)
{
	INIT_LIST_HEAD(&state->messages);
	INIT_LIST_HEAD(&state->assembling);
	state->calendar = RB_ROOT_CACHED;
	state->active = 0;
	state->queued = 0;
}

static int disco_parse(const struct sk_buff *skb, struct disco_wire *wire,
		       __be32 *source)
{
	const struct iphdr *ip;
	const struct udphdr *udp;
	struct iphdr ip_buf;
	struct udphdr udp_buf;
	const struct disco_wire *header;
	int offset = skb_network_offset(skb);
	unsigned int ip_bytes, udp_bytes;

	if (!disco_port || skb->protocol != htons(ETH_P_IP) || offset < 0)
		return 0;
	ip = skb_header_pointer(skb, offset, sizeof(ip_buf), &ip_buf);
	if (!ip || ip->version != 4 || ip->ihl < 5 ||
	    ip->protocol != IPPROTO_UDP || (ip->frag_off & htons(IP_OFFSET)))
		return 0;
	ip_bytes = ip->ihl * 4;
	udp = skb_header_pointer(skb, offset + ip_bytes, sizeof(udp_buf), &udp_buf);
	if (!udp || udp->dest != htons(disco_port))
		return 0;

	udp_bytes = ntohs(udp->len);
	if ((ip->frag_off & htons(IP_MF)) || skb_is_gso(skb) ||
	    udp_bytes < sizeof(*udp) + sizeof(*wire) ||
	    ip_bytes + udp_bytes > ntohs(ip->tot_len) ||
	    offset + ip_bytes + udp_bytes > skb->len)
		return -EINVAL;
	header = skb_header_pointer(skb, offset + ip_bytes + sizeof(*udp),
				    sizeof(*wire), wire);
	if (!header)
		return -EINVAL;
	if (header != wire)
		memcpy(wire, header, sizeof(*wire));
	*source = ip->saddr;
	return 1;
}

static void disco_appoint(struct disco_state *state, struct disco_group *group,
			  u64 eligible_ns)
{
	struct rb_node **link = &state->calendar.rb_root.rb_node;
	struct rb_node *parent = NULL;
	bool leftmost = true;

	group->eligible_ns = eligible_ns;
	while (*link) {
		struct disco_group *other;

		parent = *link;
		other = rb_entry(parent, struct disco_group, node);
		if (eligible_ns < other->eligible_ns) {
			link = &parent->rb_left;
		} else {
			link = &parent->rb_right;
			leftmost = false;
		}
	}
	rb_link_node(&group->node, parent, link);
	rb_insert_color_cached(&group->node, &state->calendar, leftmost);
}

static struct disco_message *disco_find(struct disco_state *state, __be32 source,
					u32 coflow, u64 id)
{
	struct disco_message *message;

	list_for_each_entry(message, &state->messages, active)
		if (message->source == source && message->coflow == coflow &&
		    message->id == id)
			return message;
	return NULL;
}

/* Packed network byte order for the private RTM_NEWQDISC option. */
struct disco_batch_plan {
	__be32 source, coflow;
	__be64 message, valid_until_ns;
	__be16 packets;
	u8 receivers, reference;
	__be32 hold_us[DISCO_MAX_RECEIVERS];
} __packed;

/* Caller holds the qdisc tree lock. ACK confirms the entire plan is bound. */
static int disco_commit_plan(struct disco_state *state,
			     const struct disco_batch_plan *p)
{
	struct disco_message *m;
	u16 count = be16_to_cpu(p->packets);
	u64 now = ktime_get_ns();
	u8 i;

	if (!disco_require_plan || !disco_port || p->receivers < 2 ||
	    p->receivers > DISCO_MAX_RECEIVERS || p->reference >= p->receivers ||
	    !count || count > DISCO_MAX_PACKETS || p->hold_us[p->reference])
		return -EINVAL;
	if (now > be64_to_cpu(p->valid_until_ns))
		return -ETIME;
	for (i = 0; i < p->receivers; i++) {
		u32 hold = be32_to_cpu(p->hold_us[i]);

		if (hold > DISCO_MAX_HOLD_US || hold % disco_bucket_us)
			return -EINVAL;
	}
	if (disco_find(state, p->source, be32_to_cpu(p->coflow), be64_to_cpu(p->message)))
		return -EEXIST;
	if (state->active >= DISCO_MAX_MESSAGES)
		return -ENOSPC;
	m = kzalloc(struct_size(m, packets, p->receivers * count), GFP_ATOMIC);
	if (!m)
		return -ENOMEM;
	m->source = p->source;
	m->coflow = be32_to_cpu(p->coflow);
	m->id = be64_to_cpu(p->message);
	m->count = count;
	m->receivers = p->receivers;
	m->reference = p->reference;
	m->expiry_ns = now + (u64)disco_assembly_timeout_ms * NSEC_PER_MSEC;
	for (i = 0; i < p->receivers; i++)
		m->groups[i].hold_us = be32_to_cpu(p->hold_us[i]);
	list_add_tail(&m->active, &state->messages);
	list_add_tail(&m->assembly, &state->assembling);
	state->active++;
	return 0;
}

static int disco_store(struct disco_state *state, struct Qdisc *sch,
		       struct sk_buff *skb, const struct disco_wire *wire, __be32 source,
		       struct sk_buff **to_free)
{
	u16 count = be16_to_cpu(wire->count), index = be16_to_cpu(wire->index);
	u32 coflow = be32_to_cpu(wire->coflow), hold = be32_to_cpu(wire->hold_us);
	u64 id = be64_to_cpu(wire->message);
	struct disco_message *message;
	struct disco_group *group;
	unsigned int slot;
	u64 bucket_ns, now;

	if (wire->magic != cpu_to_be32(DISCO_MAGIC) || wire->version != DISCO_VERSION ||
	    wire->receivers < 2 || wire->receivers > DISCO_MAX_RECEIVERS ||
	    wire->receiver >= wire->receivers || wire->reference >= wire->receivers ||
	    !count || count > DISCO_MAX_PACKETS || index >= count ||
	    hold > DISCO_MAX_HOLD_US || hold % disco_bucket_us ||
	    (wire->receiver == wire->reference && hold) ||
	    sch->q.qlen >= sch->limit || state->queued >= DISCO_PACKET_LIMIT)
		return qdisc_drop(skb, sch, to_free);

	message = disco_find(state, source, coflow, id);
	if (!message) {
		if (disco_require_plan || state->active >= DISCO_MAX_MESSAGES)
			return qdisc_drop(skb, sch, to_free);
		message = kzalloc(struct_size(message, packets, wire->receivers * count),
				  GFP_ATOMIC);
		if (!message)
			return qdisc_drop(skb, sch, to_free);
		message->source = source;
		message->coflow = coflow;
		message->id = id;
		message->count = count;
		message->receivers = wire->receivers;
		message->reference = wire->reference;
		message->expiry_ns = ktime_get_ns() + (u64)disco_assembly_timeout_ms * NSEC_PER_MSEC;
		list_add_tail(&message->active, &state->messages);
		list_add_tail(&message->assembly, &state->assembling);
		state->active++;
	} else if (list_empty(&message->assembly) || message->count != count ||
		   message->receivers != wire->receivers || message->reference != wire->reference ||
		   ktime_get_ns() >= message->expiry_ns) {
		return qdisc_drop(skb, sch, to_free);
	}

	group = &message->groups[wire->receiver];
	slot = wire->receiver * count + index;
	if (message->packets[slot] ||
	    ((disco_require_plan || group->received) && group->hold_us != hold))
		return qdisc_drop(skb, sch, to_free);
	group->receiver = wire->receiver;
	group->message = message;
	group->hold_us = hold;
	group->received++;
	message->packets[slot] = skb;
	message->queued++;
	state->queued++;
	sch->q.qlen++;
	qdisc_qstats_backlog_inc(sch, skb);

	if (message->queued == message->receivers * count) {
		list_del_init(&message->assembly);
		now = ktime_get_ns();
		bucket_ns = (u64)disco_bucket_us * NSEC_PER_USEC;
		message->ready_ns = now;
		message->reference_eligible_ns = (div64_u64(now, bucket_ns) + 1) * bucket_ns;
		disco_appoint(state, &message->groups[message->reference],
			      message->reference_eligible_ns +
			      (u64)disco_reference_delay_us * NSEC_PER_USEC);
	}
	return NET_XMIT_SUCCESS;
}

static void disco_expire(struct disco_state *state, struct Qdisc *sch, u64 now)
{
	int packets = 0, bytes = 0;

	while (!list_empty(&state->assembling)) {
		struct disco_message *message;
		unsigned int slot;

		message = list_first_entry(&state->assembling, struct disco_message, assembly);
		if (now < message->expiry_ns)
			break;
		for (slot = 0; slot < message->receivers * message->count; slot++) {
			struct sk_buff *skb = message->packets[slot];

			if (!skb)
				continue;
			packets++;
			bytes += qdisc_pkt_len(skb);
			qdisc_qstats_backlog_dec(sch, skb);
			qdisc_qstats_drop(sch);
			kfree_skb(skb);
		}
		list_del(&message->assembly);
		list_del(&message->active);
		state->active--;
		kfree(message);
	}
	if (packets) {
		state->queued -= packets;
		sch->q.qlen -= packets;
		qdisc_tree_reduce_backlog(sch, packets, bytes);
	}
}

static u64 disco_next_event(const struct disco_state *state)
{
	const struct rb_node *first = rb_first_cached(&state->calendar);
	u64 when = U64_MAX;

	if (first)
		when = rb_entry(first, struct disco_group, node)->eligible_ns;
	if (!list_empty(&state->assembling)) {
		const struct disco_message *message;

		message = list_first_entry(&state->assembling, struct disco_message, assembly);
		when = min(when, message->expiry_ns);
	}
	return when;
}

static struct sk_buff *disco_dequeue_due(struct disco_state *state, struct Qdisc *sch,
					 u64 now)
{
	struct rb_node *first = rb_first_cached(&state->calendar);
	struct disco_message *message;
	struct disco_group *group;
	struct sk_buff *skb;
	unsigned int slot;
	u16 index;
	u8 i;

	if (!first)
		return NULL;
	group = rb_entry(first, struct disco_group, node);
	if (now < group->eligible_ns)
		return NULL;
	message = group->message;
	index = group->next++;
	slot = group->receiver * message->count + index;
	skb = message->packets[slot];
	message->packets[slot] = NULL;
	if (group->next == message->count)
		rb_erase_cached(&group->node, &state->calendar);

	/* This observation is qdisc selection, before driver/NIC transmission. */
	if (index == 0 && group->receiver == message->reference) {
		message->reference_dequeue_ns = now;
		for (i = 0; i < message->receivers; i++) {
			struct disco_group *other = &message->groups[i];

			if (i != message->reference)
				disco_appoint(state, other, now + (u64)other->hold_us * NSEC_PER_USEC);
		}
	}
	if (disco_trace)
		pr_info("disco dev=%s coflow=%u message=%llu receiver=%u index=%u hold_us=%u ready_ns=%llu ref_eligible_ns=%llu ref_dequeue_ns=%llu eligible_ns=%llu dequeue_ns=%llu\n",
			qdisc_dev(sch)->name, message->coflow, (unsigned long long)message->id,
			group->receiver, index, group->hold_us, (unsigned long long)message->ready_ns,
			(unsigned long long)message->reference_eligible_ns,
			(unsigned long long)message->reference_dequeue_ns,
			(unsigned long long)group->eligible_ns, (unsigned long long)now);

	if (--message->queued == 0) {
		list_del(&message->active);
		state->active--;
		kfree(message);
	}
	state->queued--;
	sch->q.qlen--;
	skb_mark_not_on_list(skb);
	qdisc_qstats_backlog_dec(sch, skb);
	qdisc_bstats_update(sch, skb);
	return skb;
}

static void disco_state_reset(struct disco_state *state)
{
	struct disco_message *message, *next;

	list_for_each_entry_safe(message, next, &state->messages, active) {
		unsigned int slot;

		for (slot = 0; slot < message->receivers * message->count; slot++)
			kfree_skb(message->packets[slot]);
		list_del(&message->active);
		kfree(message);
	}
	disco_state_init(state);
}

#endif
