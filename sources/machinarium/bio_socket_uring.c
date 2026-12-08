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

typedef struct {
	mm_bio_request_t req;
	char *buf; /* staged bytes remain valid through the SEND CQE */
	size_t len;
	size_t sent; /* confirmed prefix of the current message */
	int result;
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
	int poll_result; /* one-shot readiness or negative errno, until retry */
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
			/* Backpressure is handled by the existing one-shot POLLOUT. */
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

/* SEND completion is private to the coroutine writing the message. */
enum { MM_BIO_SENT = MM_CLOSE << 1, MM_BIO_WAIT_CLOSED = -2 };

static int mm_bio_socket_wait(mm_uring_socket_t *socket, uint32_t timeout,
			      int events)
{
	if (machine_cancelled()) {
		mm_errno_set(ECANCELED);
		return MM_COND_WAIT_FAIL;
	}
	if (!(events & MM_W) || !socket->poll_result) {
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
		int result = socket->poll_result;
		socket->poll_result = 0;
		if (result < 0) {
			mm_errno_set(-result);
			return MM_COND_WAIT_FAIL;
		}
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

static void mm_bio_write_poll_complete(mm_uring_socket_t *socket, int result)
{
	mm_bio_request_unqueue(&socket->poll_cancel_req);
	if (socket->poll_cancelling || !socket->io) {
		return;
	}
	/* A readiness notification may arrive before the writer starts waiting. */
	socket->poll_result = result < 0 && !machine_errno_retryable(-result) ?
				      result :
				      POLLOUT;
	mm_bio_socket_wakeup(socket, MM_W);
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
		if (socket->io && socket->io->uring_write == MM_WRITE_MESSAGE) {
			socket->send.result = cqe->res;
			if (cqe->res > 0) {
				socket->send.sent += cqe->res;
			}
			mm_bio_socket_wakeup(socket, MM_BIO_SENT);
		} else {
			/* An abandoned first SEND that confirmed zero progress can
			 * no longer duplicate bytes on a subsequent write. */
			if (socket->io && !socket->send.sent && cqe->res <= 0) {
				socket->io->uring_write = MM_WRITE_IDLE;
			}
			mm_free(socket->send.buf);
			socket->send.buf = NULL;
		}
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
			/* A writer may have hit EAGAIN after detach returned EBUSY.
			 * Both CQEs are in; its next attempt can arm a fresh poll. */
			socket->poll_result = POLLOUT;
			mm_bio_socket_wakeup(socket, MM_W);
		}
	}
	if (!socket->io && !mm_bio_socket_busy(socket)) {
		mm_bio_uring_socket_destroy(socket);
	}
}

static void mm_bio_send_finish(mm_uring_socket_t *socket, bool success)
{
	mm_bio_send_t *send = &socket->send;
	mm_bio_request_unqueue(&send->req);
	/* A deferred first chunk can be dropped without any wire progress.
	 * Once the writer has lost its position, replay on this fd is unsafe. */
	if (!success && (send->sent || send->req.state == OP_IN_FLIGHT)) {
		socket->io->uring_write = MM_WRITE_INCOMPLETE;
	} else {
		socket->io->uring_write = MM_WRITE_IDLE;
	}
	if (send->req.state == OP_IDLE) {
		mm_free(send->buf);
		send->buf = NULL;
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

static void mm_bio_uring_socket_release(mm_bio_t *bio, bool closing)
{
	mm_uring_socket_t *socket = bio->state;
	mm_bio_socket_wakeup(socket, MM_CLOSE);
	if (socket->io->uring_write == MM_WRITE_MESSAGE) {
		mm_bio_send_finish(socket, false);
	}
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
	if (!mm_list_empty(&socket->waiters) || mm_io_read_pending(io) > 0) {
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

/* With no time to wait for a CQE, preserve the immediate socket attempt. */
static int mm_bio_write_msg_now(mm_io_t *io, const char *data, size_t size)
{
	size_t sent = 0;
	while (sent < size) {
		ssize_t n = send(io->fd, data + sent, size - sent,
				 MSG_DONTWAIT | MSG_NOSIGNAL);
		if (n > 0) {
			sent += n;
			continue;
		}
		int error = n < 0 ? errno : EPIPE;
		if (sent) {
			io->uring_write = MM_WRITE_INCOMPLETE;
		}
		if (machine_errno_retryable(error)) {
			error = ETIMEDOUT;
		} else {
			io->connected = 0;
		}
		mm_errno_set(error);
		return -1;
	}
	return 0;
}

int mm_bio_socket_uring_write_msg(mm_io_t *io, machine_msg_t *msg,
				  uint32_t timeout)
{
	if (mm_bio_check_write(io->bio, NULL) == -1) {
		return -1;
	}
	size_t size = machine_msg_size(msg);
	if (size == 0) {
		return 0;
	}
	const char *data = machine_msg_data(msg);
	if (timeout == 0) {
		return mm_bio_write_msg_now(io, data, size);
	}
	mm_uring_socket_t *socket = io->bio->state;
	mm_bio_send_t *send = &socket->send;
	const size_t cap = size < 16 * 1024 ? size : 16 * 1024;
	send->buf = mm_malloc(cap);
	if (!send->buf) {
		mm_errno_set(ENOMEM);
		return -1;
	}
	io->uring_write = MM_WRITE_MESSAGE;
	send->sent = 0;
	uint64_t start = machine_time_ms();
	int events = MM_BIO_SENT;
	while (send->sent < size) {
		uint32_t left = timeout;
		if (timeout != UINT32_MAX) {
			uint64_t elapsed = machine_time_ms() - start;
			if (elapsed >= timeout) {
				mm_errno_set(ETIMEDOUT);
				break;
			}
			left -= elapsed;
		}
		if (events == MM_BIO_SENT) {
			size_t remaining = size - send->sent;
			send->len = remaining < cap ? remaining : cap;
			memcpy(send->buf, data + send->sent, send->len);
			mm_bio_request_queue(&send->req);
		} else if (!mm_bio_write_poll_busy(socket)) {
			socket->poll_result = 0;
			mm_bio_request_queue(&socket->poll_req);
		}
		int rc = mm_bio_socket_wait(socket, left, events);
		if (rc == MM_BIO_WAIT_CLOSED) {
			return -1; /* close released the writer and may have freed io */
		}
		if (rc < 0 || send->sent == size) {
			break;
		}
		if (events == MM_W) {
			events = MM_BIO_SENT;
		} else if (send->result == -EAGAIN) {
			events = MM_W;
		} else if (send->result <= 0 && send->result != -EINTR) {
			mm_errno_set(send->result ? -send->result : EPIPE);
			io->connected = 0;
			break;
		}
	}
	bool success = send->sent == size;
	mm_bio_send_finish(socket, success);
	if (success) {
		mm_errno_set(0);
	}
	return success ? 0 : -1;
}

static int mm_bio_write_check(mm_bio_t *bio, size_t *processed)
{
	if (processed) {
		*processed = 0;
	}
	return mm_io_check_owner(bio->io);
}

static ssize_t mm_bio_write_result(mm_bio_t *bio, ssize_t rc)
{
	mm_uring_socket_t *socket = bio->state;
	socket->poll_result = 0;
	if (rc == -1 && machine_errno_retryable(mm_errno_get()) &&
	    !mm_bio_write_poll_busy(socket)) {
		mm_bio_request_queue(&socket->poll_req);
	}
	return rc;
}

static ssize_t mm_bio_uring_socket_write(mm_bio_t *bio, const void *buf,
					 size_t size, size_t *processed)
{
	if (mm_bio_write_check(bio, processed) == -1) {
		return -1;
	}
	return mm_bio_write_result(
		bio, mm_bio_socket_methods.write(bio, buf, size, processed));
}

static ssize_t mm_bio_uring_socket_writev(mm_bio_t *bio,
					  const struct iovec *iov, int count,
					  size_t *processed)
{
	if (mm_bio_write_check(bio, processed) == -1) {
		return -1;
	}
	return mm_bio_write_result(
		bio, mm_bio_socket_methods.writev(bio, iov, count, processed));
}

static int mm_bio_uring_socket_write_pending(mm_bio_t *bio)
{
	return mm_bio_socket_methods.write_pending(bio);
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
