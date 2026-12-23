/* What only a C compiler gets right without a copy of the headers: the structs
 * of verbs and rdma_cm, and the calls that are static inline functions there.
 * It decides nothing; verbs.rs, its only caller, declares the same small
 * structs. Unless said otherwise a function returns 0 or an errno value. */
#include <errno.h>
#include <stdint.h>
#include <string.h>

#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

/* Work requests handed to the device with one call */
#define XR_BATCH 64

/* How often the device repeats a message that isn't confirmed. Not 7, which
 * software RDMA takes as "without end". */
#define XR_RETRIES 6

/* The values verbs.rs knows by number */
_Static_assert(IBV_WC_SUCCESS == 0 && IBV_WC_LOC_LEN_ERR == 1 && IBV_WC_WR_FLUSH_ERR == 5, "");
_Static_assert(IBV_WC_LOC_QP_OP_ERR == 2, "");
_Static_assert(IBV_WC_REM_INV_REQ_ERR == 9 && IBV_WC_REM_ACCESS_ERR == 10, "");
_Static_assert(IBV_WC_REM_OP_ERR == 11 && IBV_WC_RETRY_EXC_ERR == 12, "");
_Static_assert(IBV_WC_RNR_RETRY_EXC_ERR == 13, "");
_Static_assert(IBV_QPS_INIT == 1 && IBV_QPS_RTR == 2 && IBV_QPS_RTS == 3, "");
_Static_assert(IBV_ACCESS_LOCAL_WRITE == 1, "");
_Static_assert(RDMA_PS_TCP == 0x0106, "");
_Static_assert(RDMA_CM_EVENT_ADDR_RESOLVED == 0 && RDMA_CM_EVENT_ADDR_ERROR == 1, "");
_Static_assert(RDMA_CM_EVENT_ROUTE_RESOLVED == 2 && RDMA_CM_EVENT_ROUTE_ERROR == 3, "");
_Static_assert(RDMA_CM_EVENT_CONNECT_REQUEST == 4 && RDMA_CM_EVENT_CONNECT_RESPONSE == 5, "");
_Static_assert(RDMA_CM_EVENT_CONNECT_ERROR == 6 && RDMA_CM_EVENT_UNREACHABLE == 7, "");
_Static_assert(RDMA_CM_EVENT_REJECTED == 8 && RDMA_CM_EVENT_ESTABLISHED == 9, "");
_Static_assert(RDMA_CM_EVENT_DISCONNECTED == 10 && RDMA_CM_EVENT_DEVICE_REMOVAL == 11, "");
_Static_assert(IBV_EVENT_CQ_ERR == 0 && IBV_EVENT_QP_FATAL == 1 && IBV_EVENT_QP_REQ_ERR == 2, "");
_Static_assert(IBV_EVENT_QP_ACCESS_ERR == 3 && IBV_EVENT_DEVICE_FATAL == 8, "");
_Static_assert(IBV_EVENT_SRQ_ERR == 14 && IBV_EVENT_QP_LAST_WQE_REACHED == 16, "");

/* ---- The device and its queues ---- */

struct xr_limits {
	uint64_t max_mr_size;
	uint32_t max_qp, max_qp_wr, max_cqe, max_srq_wr;
};

int xr_query_device(struct ibv_context *context, struct xr_limits *limits)
{
	struct ibv_device_attr attr;
	int error = ibv_query_device(context, &attr);

	if (error)
		return error;
	*limits = (struct xr_limits){
		.max_mr_size = attr.max_mr_size,
		.max_qp = (uint32_t)attr.max_qp,
		.max_qp_wr = (uint32_t)attr.max_qp_wr,
		.max_cqe = (uint32_t)attr.max_cqe,
		.max_srq_wr = (uint32_t)attr.max_srq_wr,
	};
	return 0;
}

int xr_async_fd(const struct ibv_context *context)
{
	return context->async_fd;
}

int xr_notification_fd(const struct ibv_comp_channel *channel)
{
	return channel->fd;
}

/* NULL and errno on failure */
struct ibv_mr *xr_register(struct ibv_pd *pd, void *memory, size_t bytes, int access, uint32_t *key)
{
	struct ibv_mr *mr = ibv_reg_mr(pd, memory, bytes, access);

	if (mr)
		*key = mr->lkey;
	return mr;
}

/* NULL and errno on failure */
struct ibv_srq *xr_create_srq(struct ibv_pd *pd, uint32_t buffers)
{
	struct ibv_srq_init_attr attr = { .attr = { .max_wr = buffers, .max_sge = 1 } };

	return ibv_create_srq(pd, &attr);
}

/* NULL and errno on failure */
struct ibv_qp *xr_create_qp(struct ibv_pd *pd, struct ibv_cq *cq, struct ibv_srq *srq,
			    uint32_t sends, uint32_t inline_bytes, uint32_t *number)
{
	struct ibv_qp_init_attr attr = {
		.send_cq = cq,
		.recv_cq = cq,
		.srq = srq,
		.cap = { .max_send_wr = sends, .max_send_sge = 1, .max_inline_data = inline_bytes },
		.qp_type = IBV_QPT_RC,
		.sq_sig_all = 1,
	};
	struct ibv_qp *qp = ibv_create_qp(pd, &attr);

	if (qp)
		*number = qp->qp_num;
	return qp;
}

/* Bring the queue pair to INIT, RTR or RTS, with the values the connection
 * manager has negotiated for the connection */
int xr_move_qp(struct rdma_cm_id *id, struct ibv_qp *qp, int state)
{
	struct ibv_qp_attr attr = { .qp_state = (enum ibv_qp_state)state };
	int mask;

	if (rdma_init_qp_attr(id, &attr, &mask))
		return errno;
	if (state == IBV_QPS_RTR) {
		struct ibv_port_attr port;
		int error = ibv_query_port(qp->context, id->port_num, &port);

		if (error)
			return error;
		/* As librdmacm does: the kernel sets bits for Ethernet here */
		if (port.link_layer == IBV_LINK_LAYER_INFINIBAND)
			mask &= ~0xe00000;
	}
	if (state == IBV_QPS_RTS) {
		/* The format's rule, whatever the peer asked for: a message
		 * without a buffer breaks the connection at once */
		attr.rnr_retry = 0;
		/* Each side's own choice, but the kernel gives the accepting
		 * side the connecting one's */
		attr.retry_cnt = XR_RETRIES;
	}
	return ibv_modify_qp(qp, &attr, mask);
}

int xr_stop_qp(struct ibv_qp *qp)
{
	struct ibv_qp_attr attr = { .qp_state = IBV_QPS_ERR };

	return ibv_modify_qp(qp, &attr, IBV_QP_STATE);
}

/* ---- The data path ---- */

struct xr_completion {
	uint64_t work;
	uint32_t status, bytes, qp, vendor_error;
	/* Whether the message came with immediate data */
	uint32_t immediate, unused;
};

/* Returns how many there were, at most `count`: fewer only if the queue was
 * found empty. Negative on failure. */
int xr_poll(struct ibv_cq *cq, struct xr_completion *out, int count)
{
	struct ibv_wc wc[XR_BATCH];
	int done = 0;

	while (done < count) {
		int asked = count - done < XR_BATCH ? count - done : XR_BATCH;
		int got = ibv_poll_cq(cq, asked, wc);

		if (got < 0)
			return got;
		for (int i = 0; i < got; i++)
			out[done + i] = (struct xr_completion){
				.work = wc[i].wr_id,
				.status = wc[i].status,
				/* Undefined after a failure */
				.bytes = wc[i].status == IBV_WC_SUCCESS ? wc[i].byte_len : 0,
				.qp = wc[i].qp_num,
				.vendor_error = wc[i].vendor_err,
				.immediate = wc[i].status == IBV_WC_SUCCESS &&
					     (wc[i].wc_flags & IBV_WC_WITH_IMM),
			};
		done += got;
		if (got < asked)
			break;
	}
	return done;
}

int xr_request_notification(struct ibv_cq *cq)
{
	return ibv_req_notify_cq(cq, 0);
}

/* Post the buffers number `index[0..count]` of `bytes` each, `stride` apart.
 * Returns how many were posted: all, unless *error is set. */
uint32_t xr_post_recv(struct ibv_srq *srq, uint8_t *base, uint64_t stride, uint32_t bytes,
		      uint32_t key, const uint32_t *index, uint32_t count, int *error)
{
	struct ibv_recv_wr wr[XR_BATCH], *bad = wr;
	struct ibv_sge sge[XR_BATCH];
	uint32_t done = 0;

	*error = 0;
	while (done < count) {
		uint32_t n = count - done < XR_BATCH ? count - done : XR_BATCH;

		for (uint32_t i = 0; i < n; i++) {
			sge[i] = (struct ibv_sge){
				.addr = (uintptr_t)(base + index[done + i] * stride),
				.length = bytes,
				.lkey = key,
			};
			wr[i] = (struct ibv_recv_wr){
				.wr_id = index[done + i],
				.next = i + 1 < n ? &wr[i + 1] : NULL,
				.sg_list = &sge[i],
				.num_sge = 1,
			};
		}
		*error = ibv_post_srq_recv(srq, wr, &bad);
		if (*error)
			return done + (uint32_t)(bad - wr);
		done += n;
	}
	return done;
}

struct xr_send {
	uint64_t work;
	/* The message in registered memory, or NULL for the 8 bytes of `control` */
	const uint8_t *message;
	uint32_t bytes;
	/* Copy the message into the work request: only with NULL or few bytes */
	uint32_t copy;
	uint8_t control[8];
};

/* Returns how many were posted: all, unless *error is set */
uint32_t xr_post_send(struct ibv_qp *qp, uint32_t key, const struct xr_send *sends, uint32_t count,
		      int *error)
{
	struct ibv_send_wr wr[XR_BATCH], *bad = wr;
	struct ibv_sge sge[XR_BATCH];
	uint32_t done = 0;

	*error = 0;
	while (done < count) {
		uint32_t n = count - done < XR_BATCH ? count - done : XR_BATCH;

		for (uint32_t i = 0; i < n; i++) {
			const struct xr_send *send = &sends[done + i];

			sge[i] = (struct ibv_sge){
				.addr = (uintptr_t)(send->message ? send->message : send->control),
				.length = send->bytes,
				.lkey = send->message ? key : 0,
			};
			wr[i] = (struct ibv_send_wr){
				.wr_id = send->work,
				.next = i + 1 < n ? &wr[i + 1] : NULL,
				.sg_list = &sge[i],
				.num_sge = 1,
				.opcode = IBV_WR_SEND,
				.send_flags = send->copy ? IBV_SEND_INLINE : 0,
			};
		}
		*error = ibv_post_send(qp, wr, &bad);
		if (*error)
			return done + (uint32_t)(bad - wr);
		done += n;
	}
	return done;
}

/* ---- Events of the device ---- */

/* EAGAIN if there is none. *qp is 0 for an event of no queue pair. */
int xr_next_async(struct ibv_context *context, uint32_t *kind, uint32_t *qp)
{
	struct ibv_async_event event;

	if (ibv_get_async_event(context, &event))
		return errno;
	*kind = event.event_type;
	switch (event.event_type) {
	case IBV_EVENT_QP_FATAL:
	case IBV_EVENT_QP_REQ_ERR:
	case IBV_EVENT_QP_ACCESS_ERR:
	case IBV_EVENT_COMM_EST:
	case IBV_EVENT_SQ_DRAINED:
	case IBV_EVENT_PATH_MIG:
	case IBV_EVENT_PATH_MIG_ERR:
	case IBV_EVENT_QP_LAST_WQE_REACHED:
		*qp = event.element.qp->qp_num;
		break;
	default:
		*qp = 0;
	}
	/* Destroying a queue pair waits for this */
	ibv_ack_async_event(&event);
	return 0;
}

/* ---- The connection manager ---- */

int xr_channel_fd(const struct rdma_event_channel *channel)
{
	return channel->fd;
}

struct xr_cm_event {
	/* The new one for a request, else the one the event is about */
	struct rdma_cm_id *id;
	uint64_t key;
	uint32_t kind;
	int32_t status;
	/* Of a request: how often the peer asks to repeat a message that finds
	 * no buffer */
	uint32_t rnr_retries;
	/* The first bytes of the peer's private data, and how many it has */
	uint32_t data_bytes;
	uint8_t data[16];
};

/* EAGAIN if there is none */
int xr_next_cm(struct rdma_event_channel *channel, struct xr_cm_event *out)
{
	struct rdma_cm_event *event;

	if (rdma_get_cm_event(channel, &event))
		return errno;
	*out = (struct xr_cm_event){
		.id = event->id,
		.key = (uintptr_t)event->id->context,
		.kind = event->event,
		.status = event->status,
	};
	if (event->event == RDMA_CM_EVENT_CONNECT_REQUEST)
		out->rnr_retries = event->param.conn.rnr_retry_count;
	if (event->param.conn.private_data) {
		out->data_bytes = event->param.conn.private_data_len;
		memcpy(out->data, event->param.conn.private_data,
		       out->data_bytes < sizeof out->data ? out->data_bytes : sizeof out->data);
	}
	/* At once: destroying and migrating an ID wait for this */
	rdma_ack_cm_event(event);
	return 0;
}

void xr_set_key(struct rdma_cm_id *id, uint64_t key)
{
	id->context = (void *)(uintptr_t)key;
}

/* The name of the ID's device; NULL while it has none */
const char *xr_id_device(const struct rdma_cm_id *id)
{
	return id->verbs ? ibv_get_device_name(id->verbs->device) : NULL;
}

void xr_id_addresses(struct rdma_cm_id *id, struct sockaddr_storage *local,
		     struct sockaddr_storage *peer)
{
	*local = id->route.addr.src_storage;
	*peer = id->route.addr.dst_storage;
}

static struct rdma_conn_param parameters(const uint8_t *hello, uint8_t bytes, uint32_t qp)
{
	return (struct rdma_conn_param){
		.private_data = hello,
		.private_data_len = bytes,
		.retry_count = XR_RETRIES,
		.rnr_retry_count = 0,
		.srq = 1,
		.qp_num = qp,
	};
}

int xr_connect(struct rdma_cm_id *id, const uint8_t *hello, uint8_t bytes, uint32_t qp)
{
	struct rdma_conn_param param = parameters(hello, bytes, qp);

	return rdma_connect(id, &param) ? errno : 0;
}

int xr_accept(struct rdma_cm_id *id, const uint8_t *hello, uint8_t bytes, uint32_t qp)
{
	struct rdma_conn_param param = parameters(hello, bytes, qp);

	return rdma_accept(id, &param) ? errno : 0;
}
