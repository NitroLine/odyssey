/*
 * machinarium.
 *
 * cooperative multitasking engine.
 */

#include <errno.h>
#include <liburing.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>

#include <machinarium/bio.h>
#include <machinarium/memory.h>
#include <machinarium/uring_loop.h>

typedef struct mm_uring_socket mm_uring_socket_t;

typedef struct {
	mm_uring_op_t op;
	mm_list_t link; /* on owner->deferred until the loop prepares its SQE */
	enum { OP_IDLE, OP_DEFERRED, OP_IN_FLIGHT } state;
} mm_bio_request_t;

enum { MM_BIO_SEND_CAPACITY = 16 * 1024 };

typedef struct {
	mm_bio_request_t req;
	char *buf; /* staged bytes remain valid through the SEND CQE */
	size_t len; /* unconfirmed bytes, including the active SEND */
	size_t submitted; /* immutable prefix from prepare through CQE */
	size_t writer_accepted; /* input consumed by the parked message writer */
	bool retry_if_unsent; /* a timed-out message had no earlier progress */
} mm_bio_send_t;

struct mm_uring_socket {
	mm_bio_uring_t *owner;
	mm_list_t socket_link;
	mm_bio_request_t read_req;
	mm_bio_request_t cancel_req;
	mm_bio_send_t send;
	mm_bio_request_t poll_req;
	mm_bio_request_t poll_cancel_req;
	bool poll_cancelling;
	bool write_ready; /* SEND made progress since the last blocked write/flush */
	mm_list_t waiters;
	mm_io_t *io;
	int closing_fd; /* owned only after mm_io_close with pending operations */
	enum { CANCEL_NONE, CANCEL_REQUESTED, CANCEL_SUCCEEDED } cancel;
	bool ready;
	int result;
	int offset;
	char buf[4096];
};

void mm_bio_uring_init(mm_bio_uring_t *owner, struct io_uring *ring)
{
	owner->ring = ring;
	mm_list_init(&owner->deferred);
	mm_list_init(&owner->sockets);
	owner->outstanding = 0;
}

void mm_bio_uring_prepare(mm_bio_uring_t *owner)
{
	while (!mm_list_empty(&owner->deferred)) {
		struct io_uring_sqe *sqe = io_uring_get_sqe(owner->ring);
		if (sqe == NULL) {
			return;
		}
		mm_bio_request_t *req = mm_container_of(
			mm_list_pop(&owner->deferred), mm_bio_request_t, link);
		assert(req->state == OP_DEFERRED);
		mm_uring_socket_t *socket = req->op.owner.socket;
		switch (req->op.kind) {
		case MM_URING_RECV:
			io_uring_prep_recv(sqe, socket->io->fd, socket->buf,
					   sizeof(socket->buf), 0);
			break;
		case MM_URING_RECV_CANCEL:
			io_uring_prep_cancel(sqe, &socket->read_req.op, 0);
			break;
		case MM_URING_SEND:
			socket->send.submitted = socket->send.len;
			io_uring_prep_send(sqe, socket->io->fd,
					   socket->send.buf, socket->send.len,
					   MSG_NOSIGNAL | MSG_DONTWAIT);
			break;
		case MM_URING_WRITE_POLL:
			io_uring_prep_poll_add(sqe, socket->io->fd, POLLOUT);
			break;
		case MM_URING_WRITE_POLL_CANCEL:
			io_uring_prep_cancel(sqe, &socket->poll_req.op, 0);
			break;
		default:
			abort();
		}
		/* The prepared SQE holds a reference through its own CQE. */
		req->state = OP_IN_FLIGHT;
		owner->outstanding++;
		io_uring_sqe_set_data(sqe, &req->op);
	}
}

static void mm_bio_request_queue(mm_bio_request_t *req)
{
	assert(req->state == OP_IDLE);
	mm_bio_uring_t *owner = req->op.owner.socket->owner;
	req->state = OP_DEFERRED;
	mm_list_append(&owner->deferred, &req->link);
}

static void mm_bio_request_unqueue(mm_bio_request_t *req)
{
	if (req->state == OP_DEFERRED) {
		mm_list_unlink(&req->link);
		req->state = OP_IDLE;
	}
}

static void mm_bio_recv_cancel(mm_uring_socket_t *recv)
{
	mm_bio_request_unqueue(&recv->read_req);
	if (recv->read_req.state == OP_IN_FLIGHT &&
	    recv->cancel == CANCEL_NONE) {
		recv->cancel = CANCEL_REQUESTED;
		mm_bio_request_queue(&recv->cancel_req);
	}
}

static bool mm_bio_write_poll_busy(const mm_uring_socket_t *socket)
{
	return socket->poll_req.state != OP_IDLE ||
	       socket->poll_cancel_req.state != OP_IDLE;
}

static void mm_bio_write_poll_cancel(mm_uring_socket_t *socket)
{
	mm_bio_request_unqueue(&socket->poll_req);
	if (socket->poll_req.state == OP_IN_FLIGHT &&
	    !socket->poll_cancelling) {
		socket->poll_cancelling = true;
		mm_bio_request_queue(&socket->poll_cancel_req);
	}
}

typedef struct {
	mm_list_t link;
	mm_call_t call;
	int events;
	bool closed;
} mm_bio_waiter_t;

enum { MM_BIO_WAIT_CLOSED = -2 };

static int mm_bio_socket_wait(mm_uring_socket_t *socket, uint32_t timeout,
			      int events)
{
	if (machine_cancelled()) {
		mm_errno_set(ECANCELED);
		return MM_COND_WAIT_FAIL;
	}
	if (!(events & MM_W) || !socket->write_ready) {
		mm_bio_waiter_t waiter = { .events = events };
		mm_list_append(&socket->waiters, &waiter.link);
		mm_call(&waiter.call, MM_CALL_COND, timeout);
		if (waiter.closed) {
			/* Close already unlinked us and may have freed io. */
			mm_errno_set(ECANCELED);
			return MM_BIO_WAIT_CLOSED;
		}
		mm_list_unlink(&waiter.link);
		if (waiter.call.status) {
			mm_errno_set(waiter.call.status);
			return MM_COND_WAIT_FAIL;
		}
	}
	if (events & MM_W) {
		socket->write_ready = false;
	}
	mm_errno_set(0);
	return MM_COND_WAIT_OK;
}

int mm_bio_socket_uring_wait(mm_io_t *io, uint32_t timeout, int events)
{
	int rc = mm_bio_socket_wait(io->bio_slots[MM_BIO_SOCKET].state, timeout,
				    events);
	return rc == MM_BIO_WAIT_CLOSED ? MM_COND_WAIT_FAIL : rc;
}

static void mm_bio_socket_wakeup(mm_uring_socket_t *socket, int event)
{
	if (!socket->io->recv_machine) {
		/* A standalone BIO can use the native condition without a loop. */
		if (event != MM_CLOSE) {
			mm_cond_signal(&socket->io->cond);
		}
		return;
	}
	mm_list_t *i, *next;
	mm_list_foreach_safe (&socket->waiters, i, next) {
		mm_bio_waiter_t *w = mm_container_of(i, mm_bio_waiter_t, link);
		if (event == MM_CLOSE) {
			w->closed = true;
			mm_list_unlink(i);
		} else if (!(w->events & event)) {
			continue;
		}
		mm_scheduler_wakeup(&mm_self->scheduler, w->call.coroutine);
	}
}

static int mm_bio_recv_pending(mm_bio_t *bio)
{
	if (mm_io_check_owner(bio->io) == -1) {
		return -1;
	}
	mm_uring_socket_t *recv = bio->state;
	return recv->ready && recv->result > 0 ? recv->result - recv->offset :
						 0;
}

static ssize_t mm_bio_recv_read(mm_bio_t *bio, void *buf, size_t size)
{
	if (mm_io_check_owner(bio->io) == -1) {
		return -1;
	}
	mm_uring_socket_t *recv = bio->state;
	mm_io_t *io = bio->io;
	mm_errno_set(0);
	if (size == 0) {
		return 0;
	}
	/* Buffered bytes can be read while CANCEL still references the RECV operation. */
	if (recv->cancel != CANCEL_NONE && !mm_bio_recv_pending(bio)) {
		io->read_ready = 0;
		mm_errno_set(EWOULDBLOCK);
		return -1;
	}
	if (recv->ready) {
		if (recv->result <= 0) {
			int error =
				recv->result < 0 ? -recv->result : io->error;
			io->connected = 0;
			io->read_ready = 0;
			mm_errno_set(error);
			return error ? -1 : 0;
		}
		size_t left = recv->result - recv->offset;
		if (size > left) {
			size = left;
		}
		memcpy(buf, recv->buf + recv->offset, size);
		recv->offset += size;
		if (recv->offset == recv->result) {
			/* The socket may still contain more than this RECV read. */
			recv->ready = false;
		}
		return size;
	}
	if (io->error) {
		mm_errno_set(io->error);
		return -1;
	}
	if (recv->read_req.state == OP_IDLE) {
		mm_bio_request_queue(&recv->read_req);
	}
	io->read_ready = 0;
	mm_errno_set(EWOULDBLOCK);
	return -1;
}

static bool mm_bio_recv_has_outstanding_ops(const mm_uring_socket_t *recv)
{
	return recv->read_req.state != OP_IDLE ||
	       recv->cancel_req.state != OP_IDLE;
}

static bool mm_bio_socket_busy(const mm_uring_socket_t *socket)
{
	return mm_bio_recv_has_outstanding_ops(socket) ||
	       mm_bio_write_poll_busy(socket) ||
	       socket->send.req.state != OP_IDLE;
}

static void mm_bio_uring_socket_destroy(mm_uring_socket_t *socket)
{
	assert(!mm_bio_socket_busy(socket));
	mm_free(socket->send.buf);
	if (socket->closing_fd != -1) {
		close(socket->closing_fd);
	}
	mm_free(socket);
}

static void mm_bio_recv_wakeup(mm_uring_socket_t *recv)
{
	recv->io->read_ready = 1;
	mm_bio_socket_wakeup(recv, MM_R);
}

static void mm_bio_recv_complete_read(mm_uring_socket_t *recv, int result)
{
	/* If CANCEL hasn't got an SQE yet, its target is already gone. */
	mm_bio_request_unqueue(&recv->cancel_req);
	recv->result = result;
	recv->offset = 0;
	recv->ready = !machine_errno_retryable(-result);

	/* The last CQE wakes waiters. Deliver bytes now if CANCEL is pending. */
	if (result > 0 && recv->io && recv->cancel_req.state == OP_IN_FLIGHT) {
		mm_bio_recv_wakeup(recv);
	}
}

static void mm_bio_recv_complete_cancel(mm_uring_socket_t *recv, int result)
{
	if (result == 0) {
		recv->cancel = CANCEL_SUCCEEDED;
	} else if (recv->read_req.state == OP_IN_FLIGHT && result < 0 &&
		   result != -ENOENT && result != -EALREADY) {
		/* The rejected cancel did not wake the original RECV. */
		mm_bio_request_queue(&recv->cancel_req);
	}
}

static void mm_bio_recv_finish(mm_uring_socket_t *recv)
{
	if (!recv->io || mm_bio_recv_has_outstanding_ops(recv)) {
		return;
	}
	if (recv->cancel == CANCEL_SUCCEEDED && recv->result == -ECANCELED) {
		recv->ready = false;
	}
	recv->cancel = CANCEL_NONE;
	mm_bio_recv_wakeup(recv);
}

/* The poll only retries a SEND that returned EAGAIN. Space becomes
 * available to writers when that SEND actually consumes buffered bytes. */
static void mm_bio_send_queue(mm_uring_socket_t *socket)
{
	if (socket->send.len && socket->send.req.state == OP_IDLE &&
	    !mm_bio_write_poll_busy(socket)) {
		mm_bio_request_queue(&socket->send.req);
	}
}

static void mm_bio_send_fail(mm_uring_socket_t *socket, int error)
{
	socket->io->uring_write_error = error;
	socket->send.len = 0;
	socket->io->connected = 0;
	socket->write_ready = true;
	mm_bio_socket_wakeup(socket, MM_W);
}

static void mm_bio_send_complete(mm_uring_socket_t *socket, int result)
{
	mm_bio_send_t *send = &socket->send;
	assert(result <= (int)send->submitted);
	send->submitted = 0;
	if (!socket->io) {
		return;
	}
	/* A timed-out message can leave a prepared prefix in the kernel.
	 * len then describes only the earlier raw bytes we still owe. */
	if (send->retry_if_unsent) {
		if (result <= (int)send->len) {
			socket->io->uring_write_error = 0;
		}
		send->retry_if_unsent = false;
	}
	if (result > 0) {
		size_t consumed =
			(size_t)result < send->len ? (size_t)result : send->len;
		send->len -= consumed;
		if (send->len) {
			memmove(send->buf, send->buf + consumed, send->len);
		}
		mm_bio_send_queue(socket);
		socket->write_ready = true;
		mm_bio_socket_wakeup(socket, MM_W);
	} else if (result == -EAGAIN) {
		if (send->len) {
			mm_bio_request_queue(&socket->poll_req);
		}
	} else if (result == -EINTR) {
		mm_bio_send_queue(socket);
	} else {
		mm_bio_send_fail(socket, result ? -result : EPIPE);
	}
}

static void mm_bio_write_poll_complete(mm_uring_socket_t *socket, int result)
{
	mm_bio_request_unqueue(&socket->poll_cancel_req);
	if (socket->poll_cancelling || !socket->io) {
		return;
	}
	if (result < 0 && !machine_errno_retryable(-result)) {
		mm_bio_send_fail(socket, -result);
	} else {
		mm_bio_send_queue(socket);
	}
}

void mm_bio_socket_uring_complete(const struct io_uring_cqe *cqe)
{
	mm_uring_op_t *op = io_uring_cqe_get_data(cqe);
	mm_bio_request_t *req = mm_container_of(op, mm_bio_request_t, op);
	mm_uring_socket_t *socket = op->owner.socket;
	assert(req->state == OP_IN_FLIGHT);
	req->state = OP_IDLE;
	socket->owner->outstanding--;
	switch (op->kind) {
	case MM_URING_RECV:
		mm_bio_recv_complete_read(socket, cqe->res);
		mm_bio_recv_finish(socket);
		break;
	case MM_URING_RECV_CANCEL:
		mm_bio_recv_complete_cancel(socket, cqe->res);
		mm_bio_recv_finish(socket);
		break;
	case MM_URING_SEND:
		mm_bio_send_complete(socket, cqe->res);
		break;
	case MM_URING_WRITE_POLL:
		mm_bio_write_poll_complete(socket, cqe->res);
		break;
	case MM_URING_WRITE_POLL_CANCEL:
		if (socket->poll_req.state == OP_IN_FLIGHT && cqe->res < 0 &&
		    cqe->res != -ENOENT && cqe->res != -EALREADY) {
			mm_bio_request_queue(req);
		}
		break;
	default:
		abort();
	}
	if (socket->poll_cancelling && !mm_bio_write_poll_busy(socket)) {
		socket->poll_cancelling = false;
		if (socket->io) {
			mm_bio_send_queue(socket);
		}
	}
	if (!socket->io && !mm_bio_socket_busy(socket)) {
		mm_bio_uring_socket_destroy(socket);
	}
}

static void mm_bio_uring_socket_unbind(mm_bio_t *bio)
{
	mm_uring_socket_t *socket = bio->state;
	mm_list_unlink(&socket->socket_link);
	socket->io = NULL;
	if (bio->io->attached == MM_IO_ATTACHED_RECV) {
		bio->io->attached = MM_IO_DETACHED;
		bio->io->recv_machine = NULL;
	}
	mm_bio_init(bio, &mm_bio_socket_methods, bio->io, NULL);
}

/* A whole-message caller cannot report a partial count. On timeout remove
 * only its own suffix. Earlier raw writes retain their delivery contract. */
static void mm_bio_message_abandon(mm_uring_socket_t *socket)
{
	mm_bio_send_t *send = &socket->send;
	size_t accepted = send->writer_accepted;
	if (mm_bio_first_write_layer(socket->io) !=
	    &socket->io->bio_slots[MM_BIO_SOCKET]) {
		/* Input consumed by an encoder cannot be rolled back by trimming
		 * a corresponding number of bytes from its encoded output. */
		if (accepted || socket->io->tls) {
			socket->io->uring_write_error = ECANCELED;
		}
		return;
	}
	bool sent_prefix = accepted > send->len;
	send->len = sent_prefix ? 0 : send->len - accepted;
	if (sent_prefix || send->submitted > send->len) {
		socket->io->uring_write_error = ECANCELED;
		send->retry_if_unsent = !sent_prefix;
	}
	if (!send->len) {
		mm_bio_request_unqueue(&send->req);
		mm_bio_write_poll_cancel(socket);
	}
}

static void mm_bio_uring_socket_release(mm_bio_t *bio, bool closing)
{
	mm_uring_socket_t *socket = bio->state;
	mm_bio_socket_wakeup(socket, MM_CLOSE);
	if (socket->io->uring_writer_waiting &&
	    !socket->io->uring_write_error) {
		mm_bio_message_abandon(socket);
	}
	mm_bio_request_unqueue(&socket->send.req);
	if ((socket->send.len || socket->send.submitted) &&
	    !socket->io->uring_write_error) {
		socket->io->uring_write_error = ECANCELED;
	}
	socket->io->uring_writer_waiting = false;
	mm_bio_recv_cancel(socket);
	mm_bio_write_poll_cancel(socket);
	mm_bio_uring_socket_unbind(bio);
	if (!mm_bio_socket_busy(socket)) {
		mm_bio_uring_socket_destroy(socket);
		return;
	}
	if (closing) {
		socket->closing_fd = bio->io->fd;
		bio->io->fd = -1;
	}
}

static void mm_bio_uring_socket_free(mm_bio_t *bio)
{
	mm_bio_uring_socket_release(bio, false);
}

int mm_bio_socket_uring_detach(mm_io_t *io)
{
	mm_bio_t *bio = &io->bio_slots[MM_BIO_SOCKET];
	mm_uring_socket_t *socket = bio->state;
	if (!mm_list_empty(&socket->waiters) || mm_io_read_pending(io) > 0 ||
	    mm_io_write_pending(io) > 0) {
		mm_errno_set(EBUSY);
		return -1;
	}
	mm_bio_recv_cancel(socket);
	mm_bio_write_poll_cancel(socket);
	if (mm_bio_socket_busy(socket)) {
		mm_errno_set(EBUSY);
		return -1;
	}
	/* The native BIO must still report a terminal RECV result. */
	if (socket->ready) {
		io->connected = 0;
		io->read_ready = 0;
		if (socket->result < 0) {
			io->error = -socket->result;
		}
	}
	mm_bio_uring_socket_unbind(bio);
	mm_bio_uring_socket_destroy(socket);
	return 0;
}

int mm_bio_socket_uring_wait_writer(mm_io_t *io, uint32_t timeout, int events,
				    size_t accepted)
{
	mm_uring_socket_t *socket = io->bio_slots[MM_BIO_SOCKET].state;
	socket->send.writer_accepted = accepted;
	io->uring_writer_waiting = true;
	int rc;
	if (!timeout) {
		mm_errno_set(ETIMEDOUT);
		rc = -1;
	} else {
		rc = mm_bio_socket_wait(socket, timeout, events);
		if (rc == MM_BIO_WAIT_CLOSED) {
			return -1; /* close released the waiter and may have freed io */
		}
	}
	io->uring_writer_waiting = false;
	if (rc < 0 && !io->uring_write_error) {
		mm_bio_message_abandon(socket);
	}
	return rc;
}

static ssize_t mm_bio_uring_socket_writev(mm_bio_t *bio,
					  const struct iovec *iov, int count,
					  size_t *processed)
{
	if (processed) {
		*processed = 0;
	}
	if (mm_bio_check_write(bio, processed) == -1) {
		return -1;
	}
	if (count < 0) {
		mm_errno_set(EINVAL);
		return -1;
	}
	mm_errno_set(0);
	mm_uring_socket_t *socket = bio->state;
	mm_bio_send_t *send = &socket->send;
	size_t accepted = 0;
	for (int i = 0; i < count; i++) {
		size_t n = iov[i].iov_len;
		if (!n) {
			continue;
		}
		size_t space = MM_BIO_SEND_CAPACITY - send->len;
		if (!space) {
			if (!accepted) {
				socket->write_ready = false;
				mm_errno_set(EAGAIN);
				return -1;
			}
			break;
		}
		if (!send->buf) {
			send->buf = mm_malloc(MM_BIO_SEND_CAPACITY);
			if (!send->buf) {
				mm_errno_set(ENOMEM);
				return -1;
			}
		}
		if (n > space) {
			n = space;
		}
		memcpy(send->buf + send->len, iov[i].iov_base, n);
		send->len += n;
		accepted += n;
	}
	mm_bio_send_queue(socket);
	return accepted;
}

static ssize_t mm_bio_uring_socket_write(mm_bio_t *bio, const void *buf,
					 size_t size, size_t *processed)
{
	struct iovec iov = { .iov_base = (void *)buf, .iov_len = size };
	return mm_bio_uring_socket_writev(bio, &iov, 1, processed);
}

static int mm_bio_uring_socket_write_pending(mm_bio_t *bio)
{
	if (mm_io_check_owner(bio->io) == -1) {
		return -1;
	}
	mm_bio_send_t *send = &((mm_uring_socket_t *)bio->state)->send;
	return send->len > send->submitted ? send->len : send->submitted;
}

static int mm_bio_uring_socket_flush(mm_bio_t *bio)
{
	int pending = mm_bio_uring_socket_write_pending(bio);
	if (pending < 0) {
		return -1;
	}
	if (bio->io->uring_write_error) {
		mm_errno_set(bio->io->uring_write_error);
		return -1;
	}
	if (pending) {
		mm_uring_socket_t *socket = bio->state;
		socket->write_ready = false;
		mm_errno_set(EAGAIN);
		return -1;
	}
	return 0;
}

static int mm_bio_uring_socket_shutdown(mm_bio_t *bio, uint32_t timeout)
{
	return mm_bio_socket_methods.shutdown(bio, timeout);
}

static int mm_bio_uring_socket_want(mm_bio_t *bio)
{
	return mm_bio_socket_methods.want(bio);
}

static const char *mm_bio_uring_socket_error(mm_bio_t *bio)
{
	return mm_bio_socket_methods.error(bio);
}

static const mm_bio_methods_t mm_bio_uring_socket_methods = {
	.name = "uring socket",
	.read = mm_bio_recv_read,
	.write = mm_bio_uring_socket_write,
	.writev = mm_bio_uring_socket_writev,
	.read_pending = mm_bio_recv_pending,
	.write_pending = mm_bio_uring_socket_write_pending,
	.flush = mm_bio_uring_socket_flush,
	.shutdown = mm_bio_uring_socket_shutdown,
	.want = mm_bio_uring_socket_want,
	.error = mm_bio_uring_socket_error,
	.free = mm_bio_uring_socket_free,
};

void mm_bio_socket_uring_close(mm_bio_t *bio)
{
	if (bio->methods == &mm_bio_uring_socket_methods) {
		mm_bio_uring_socket_release(bio, true);
	} else {
		mm_bio_free(bio);
	}
}

int mm_bio_socket_uring_attach(mm_io_t *io, mm_bio_uring_t *owner)
{
	mm_bio_t *bio = &io->bio_slots[MM_BIO_SOCKET];
	if (bio->methods != &mm_bio_socket_methods) {
		mm_errno_set(EINPROGRESS);
		return -1;
	}
	if (io->fd < 0) {
		mm_errno_set(EBADF);
		return -1;
	}
	mm_uring_socket_t *socket = mm_calloc(1, sizeof(*socket));
	if (socket == NULL) {
		return -1;
	}
	socket->closing_fd = -1;
	mm_list_init(&socket->waiters);
	socket->poll_req.op = (mm_uring_op_t){ .kind = MM_URING_WRITE_POLL,
					       .owner.socket = socket };
	socket->poll_cancel_req.op =
		(mm_uring_op_t){ .kind = MM_URING_WRITE_POLL_CANCEL,
				 .owner.socket = socket };
	socket->io = io;
	socket->owner = owner;
	socket->read_req.op = (mm_uring_op_t){ .kind = MM_URING_RECV,
					       .owner.socket = socket };
	socket->send.req.op = (mm_uring_op_t){ .kind = MM_URING_SEND,
					       .owner.socket = socket };
	socket->cancel_req.op = (mm_uring_op_t){ .kind = MM_URING_RECV_CANCEL,
						 .owner.socket = socket };
	mm_list_append(&owner->sockets, &socket->socket_link);
	mm_bio_init(bio, &mm_bio_uring_socket_methods, io, socket);
	return 0;
}

void mm_bio_uring_shutdown(mm_bio_uring_t *owner)
{
	/* Unlink before draining so a late CQE cannot wake a stopped coroutine.
	 * The caller can reclaim a live handle and its fd after joining the worker. */
	while (!mm_list_empty(&owner->sockets)) {
		mm_uring_socket_t *socket = mm_container_of(
			owner->sockets.next, mm_uring_socket_t, socket_link);
		mm_io_t *io = socket->io;
		if (!io->error) {
			io->error = ECANCELED;
		}
		io->connected = 0;
		io->read_ready = 0;
		mm_list_init(&socket->waiters);
		mm_bio_free(&io->bio_slots[MM_BIO_SOCKET]);
	}
}
