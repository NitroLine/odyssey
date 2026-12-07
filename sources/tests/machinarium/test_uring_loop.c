#include <liburing.h>
#include <machinarium/bio.h>
#include <machinarium/eventfd.h>
#include <machinarium/machine.h>
#include <machinarium/uring_loop.h>
#include <tests/odyssey_test.h>

static mm_io_t *attach_reader(int fd)
{
	mm_io_t *io = mm_io_create();
	test(io != NULL);
	io->is_unix_socket = 1;
	test(mm_io_socket_set(io, fd) == 0);
	io->connected = 1;
	test(mm_io_attach_uring(io) == 0);
	return io;
}

static void timed_reader(void *arg)
{
	mm_io_t *io = arg;
	test(mm_io_read_msg(io, 1, 10) == NULL);
	test(machine_errno() == ETIMEDOUT);
}

static void foreign_reader(void *arg)
{
	mm_io_t *io = arg;
	char byte;
	test(mm_io_read(io, &byte, 1) == -1);
	test(machine_errno() == EXDEV);
	test(mm_io_wait(io, 0) == MM_COND_WAIT_FAIL);
	test(machine_errno() == EXDEV);
	test(mm_io_detach(io) == -1 && machine_errno() == EXDEV);
	test(mm_io_close(io) == -1);
	test(machine_errno() == EXDEV);
	mm_errno_set(0);
	mm_io_free(io);
	test(machine_errno() == EXDEV);
}

struct writer {
	int fd;
	mm_eventfd_t ready;
};

static void wake_writer(void *arg)
{
	struct writer *writer = arg;
	test(mm_eventfd_write(&writer->ready, 2000) == 0);
}

static void send_bytes(void *arg)
{
	struct writer *writer = arg;
	test(machine_coroutine_create(wake_writer, writer) >= 0);
	test(mm_eventfd_read(&writer->ready, 2000) == 0);
	test(write(writer->fd, "ab", 2) == 2);
}

static void read_after_timeout(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	int64_t first = machine_coroutine_create(timed_reader, io);
	test(first >= 0);
	test(machine_join(first) == 0);
	int64_t foreign = machine_create("foreign", foreign_reader, io);
	test(foreign >= 0);
	/* Keep the owner loop idle so a stray CANCEL stays visible. */
	test(machine_wait(foreign) == 0);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	test(owner->outstanding == 1 && mm_list_empty(&owner->deferred));

	/* The second reader parks before the other coroutines get to run.
	 * An eventfd wakes the writer; its socket write completes the RECV. */
	struct writer writer = { .fd = fd[1] };
	test(mm_eventfd_init(&writer.ready) == 0);
	test(mm_eventfd_attach(&writer.ready) == 0);
	test(machine_coroutine_create(send_bytes, &writer) >= 0);
	for (char expected = 'a'; expected <= 'b'; expected++) {
		machine_msg_t *msg = mm_io_read_msg(io, 1, 2000);
		test(msg != NULL);
		test(*(char *)machine_msg_data(msg) == expected);
		machine_msg_free(msg);
	}
	mm_eventfd_destroy(&writer.ready);
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void foreign_refill(void *arg)
{
	mm_io_t *io = arg;
	mm_bio_t *socket = &io->bio_slots[MM_BIO_SOCKET];
	struct iovec iov = { "x", 1 };
	size_t processed = 1;
	test(mm_bio_write(socket, "x", 1, &processed) == -1 &&
	     machine_errno() == EXDEV && processed == 0);
	test(mm_bio_writev(socket, &iov, 1, &processed) == -1 &&
	     machine_errno() == EXDEV && processed == 0);
	test(mm_io_buf_disable(io) == -1 && machine_errno() == EXDEV);
	test(mm_io_buf_below_pending(io) == -1 && machine_errno() == EXDEV);
	test(mm_io_buf_try_refill(io) == -1);
	test(machine_errno() == EXDEV);

	mm_io_t *local = mm_io_create();
	test(local != NULL);
	/* A RECV completion must never signal a waiter on this machine. */
	mm_io_set_peer(local, io);
	test(machine_errno() == EXDEV && !io->cond.propagate);
	mm_io_remove_peer(local, io);
	mm_io_free(local);
}

static void foreign_read_msg(void *arg)
{
	test(mm_io_read_msg(arg, 3, 2000) == NULL && machine_errno() == EXDEV);
}

static void buffered_read_owner(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	test(mm_io_buf_enable(io, 0, 8) == 0);
	/* A condition with no stable owner cannot receive loop completions. */
	mm_io_t *unbound = mm_io_create();
	test(unbound != NULL);
	mm_io_set_peer(unbound, io);
	test(machine_errno() == ENOTSUP && !io->cond.propagate);
	mm_io_free(unbound);

	int64_t foreign = machine_create("foreign refill", foreign_refill, io);
	test(foreign >= 0);
	/* Keep this ring idle during the foreign probe. */
	test(machine_wait(foreign) == 0);
	test(io->bio == &io->bio_slots[MM_BIO_BUF]);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	test(owner->outstanding == 0 && mm_list_empty(&owner->deferred));
	test(write(fd[1], "abc", 3) == 3);
	machine_msg_t *msg = mm_io_read_msg(io, 1, 2000);
	test(msg != NULL && *(char *)machine_msg_data(msg) == 'a');
	machine_msg_free(msg);
	test(mm_io_buf_peek(io).iov_len == 2);
	/* B asks for one byte more than the buffered "bc". */
	foreign = machine_create("foreign read", foreign_read_msg, io);
	test(foreign >= 0 && machine_wait(foreign) == 0);
	test(mm_io_buf_peek(io).iov_len == 2);
	test(mm_io_detach(io) == -1 && machine_errno() == EBUSY);
	msg = mm_io_read_msg(io, 2, 2000);
	test(msg != NULL && memcmp(machine_msg_data(msg), "bc", 2) == 0);
	machine_msg_free(msg);
	test(mm_io_buf_disable(io) == 0);
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void read_deferred(void *arg)
{
	/* Queue more requests than the 32-entry SQ can fit in one batch.
	 * These peers stay silent until the last reader receives its byte. */
	enum { SILENT_SOCKETS = 32 };
	mm_io_t *silent[SILENT_SOCKETS];
	int peers[SILENT_SOCKETS];
	char byte;
	for (int i = 0; i < SILENT_SOCKETS; i++) {
		int pair[2];
		test(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0,
				pair) == 0);
		silent[i] = attach_reader(pair[0]);
		peers[i] = pair[1];
		test(mm_io_read(silent[i], &byte, 1) == -1);
		test(machine_errno() == EWOULDBLOCK);
	}

	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	test(mm_io_buf_enable(io, 0, 8) == 0);
	test(mm_io_read(io, &byte, 1) == -1);
	test(machine_errno() == EWOULDBLOCK);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	test(owner->outstanding == 0 && !mm_list_empty(&owner->deferred));
	/* A due timer makes the loop poll with zero timeout before resuming
	 * this coroutine. Space from the first submit must be used now. */
	machine_sleep(0);
	test(owner->outstanding == SILENT_SOCKETS + 1 &&
	     mm_list_empty(&owner->deferred));
	test(write(fd[1], "xy", 2) == 2);
	/* The loop has not delivered the RECV completion yet. */
	test(mm_io_read_pending(io) == 0);
	machine_msg_t *msg = mm_io_read_msg(io, 1, 500);
	test(msg != NULL && *(char *)machine_msg_data(msg) == 'x');
	machine_msg_free(msg);
	test(mm_io_buf_peek(io).iov_len == 1);

	/* Queue a full batch of cancellations ahead of the next RECV. */
	for (int i = 0; i < SILENT_SOCKETS; i++) {
		test(mm_io_close(silent[i]) == 0);
		mm_io_free(silent[i]);
		test(close(peers[i]) == 0);
	}
	test(mm_io_buf_try_refill(io) == -1 && machine_errno() == EWOULDBLOCK);
	test(!mm_list_empty(&owner->deferred));
	test(mm_io_detach(io) == -1 && machine_errno() == EBUSY);
	/* 'y' is buffered. The deferred RECV must still wake us for 'z'. */
	test(write(fd[1], "z", 1) == 1);
	test(mm_io_wait(io, 500) == MM_COND_WAIT_OK);
	msg = mm_io_read_msg(io, 2, 500);
	test(msg != NULL && memcmp(machine_msg_data(msg), "yz", 2) == 0);
	machine_msg_free(msg);
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void detach_before_step(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	unsigned tail = owner->ring->sq.sqe_tail;
	test(io_uring_sq_space_left(owner->ring) > 0);
	char byte;
	for (int i = 0; i < 2; i++) {
		test(mm_io_read(io, &byte, 1) == -1 &&
		     machine_errno() == EWOULDBLOCK);
	}
	test(!mm_list_empty(&owner->deferred) &&
	     owner->deferred.next == owner->deferred.prev);
	test(owner->ring->sq.sqe_tail == tail && owner->outstanding == 0);
	test(mm_io_detach(io) == 0);
	test(mm_list_empty(&owner->deferred) &&
	     owner->ring->sq.sqe_tail == tail);

	test(write(fd[1], "x", 1) == 1);
	machine_sleep(0);
	test(mm_io_read(io, &byte, 1) == 1 && byte == 'x');
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void close_pending(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	timed_reader(io);
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void detach_with_waiter(void *arg)
{
	mm_io_t *io = arg;
	test(mm_io_detach(io) == -1 && machine_errno() == EBUSY);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	/* The waiter keeps its RECV queued until the loop runs. */
	test(owner->outstanding == 0 && !mm_list_empty(&owner->deferred));
}

static void detach_after_timeout(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	/* The helper runs once this reader parks in mm_io_read_msg(). */
	test(machine_coroutine_create(detach_with_waiter, io) >= 0);
	timed_reader(io);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	test(owner->outstanding == 1 && io_uring_sq_ready(owner->ring) == 0);
	test(mm_io_detach(io) == -1 && machine_errno() == EBUSY);

	uint64_t deadline = machine_time_ms() + 2000;
	do {
		machine_sleep(0);
		if (mm_io_detach(io) == 0) {
			break;
		}
		test(machine_errno() == EBUSY);
		test(machine_time_ms() < deadline);
	} while (1);

	test(owner->outstanding == 0 && mm_io_connected(io));
	char byte;
	test(write(fd[1], "x", 1) == 1);
	test(mm_io_read(io, &byte, 1) == 1 && byte == 'x');
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

struct open_socket {
	int fd;
	mm_io_t *io;
};

static void stop_with_open_socket(void *arg)
{
	struct open_socket *socket = arg;
	socket->io = attach_reader(socket->fd);
	timed_reader(socket->io);
}

static void reclaim_after_stop(void *arg)
{
	int *fd = arg;
	struct open_socket socket = { .fd = fd[0] };
	int64_t id = mm_machine_create_uring("stopping", stop_with_open_socket,
					     &socket);
	test(id >= 0);
	test(machine_wait_nb(id) == 0);
	char byte;
	test(mm_io_read(socket.io, &byte, 1) == -1);
	test(machine_errno() == ECANCELED);
	test(mm_io_close(socket.io) == 0);
	mm_io_free(socket.io);
}

static size_t fill_socket(int fd)
{
	int size = 4096;
	test(setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0);
	char buf[512] = { 0 };
	size_t total = 0;
	ssize_t n;
	while ((n = write(fd, buf, sizeof(buf))) > 0) {
		total += (size_t)n;
	}
	test(errno == EAGAIN && total > 0);
	return total;
}

struct drain_socket {
	int fd;
	size_t padding;
};

static void drain_socket(void *arg)
{
	struct drain_socket *d = arg;
	char buf[512];
	size_t total = 0;
	while (total < d->padding) {
		size_t left = d->padding - total;
		ssize_t n = read(d->fd, buf,
				 left < sizeof(buf) ? left : sizeof(buf));
		test(n > 0);
		total += (size_t)n;
	}
}

static void abandon_raw_write(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	struct drain_socket d = { fd[1], fill_socket(fd[0]) };
	struct iovec iov[] = { { "a", 1 }, { "bc", 2 } };
	size_t processed = 0;
	mm_io_set_deadline(io, 0);
	test(mm_io_writev(io, iov, 2, &processed) == -1 &&
	     machine_errno() == EAGAIN && processed == 0);
	test(mm_io_wait_deadline(io) == -1 && machine_errno() == ETIMEDOUT);

	/* Let the loop submit while the socket is still full. The caller
	 * has abandoned "abc" and will never retry that operation. */
	machine_sleep(0);
	drain_socket(&d);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	uint64_t deadline = machine_time_ms() + 2000;
	while (owner->outstanding || !mm_list_empty(&owner->deferred)) {
		test(machine_time_ms() < deadline);
		machine_sleep(0);
	}
	char buf[6];
	test(read(fd[1], buf, sizeof(buf)) == -1 && errno == EAGAIN);
	/* These are two new messages with identical bytes. */
	test(mm_io_writev(io, iov, 2, &processed) == 3 && processed == 0);
	test(mm_io_write(io, "abc", 3, NULL) == 3);
	test(read(fd[1], buf, sizeof(buf)) == sizeof(buf));
	test(memcmp(buf, "abcabc", sizeof(buf)) == 0);

	/* A short write ends inside the second iovec. Only the caller
	 * can send its suffix on a later attempt. */
	static char payload[64 * 1024];
	struct iovec large[] = { { "h", 1 }, { payload, sizeof(payload) } };
	ssize_t n = mm_io_writev(io, large, 2, &processed);
	test(n > 1 && (size_t)n < 1 + sizeof(payload) && processed == 0);
	test(read(fd[1], buf, 1) == 1 && buf[0] == 'h');
	d.padding = (size_t)n - 1;
	drain_socket(&d);
	test(owner->outstanding == 0 && mm_list_empty(&owner->deferred));
	test(read(fd[1], buf, 1) == -1 && errno == EAGAIN);
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

enum { TRAFFIC_ROUNDS = 16 };

struct socket_traffic {
	mm_io_t *io;
	int peer;
	unsigned completed;
	mm_cond_t started;
};

static int write_byte(mm_io_t *io, uint32_t timeout)
{
	machine_msg_t *msg = machine_msg_create(1);
	test(msg != NULL);
	*(char *)machine_msg_data(msg) = 'x';
	return mm_io_write_msg(io, msg, timeout);
}

static void traffic_advanced(struct socket_traffic *t)
{
	if (++t->completed == 1) {
		mm_cond_signal(&t->started);
	}
	machine_sleep(10);
}

static void write_after_drain(void *arg)
{
	struct socket_traffic *t = arg;
	while (t->completed < TRAFFIC_ROUNDS) {
		struct drain_socket d = { t->peer, fill_socket(t->io->fd) };
		test(mm_io_write(t->io, "x", 1, NULL) == -1 &&
		     machine_errno() == EAGAIN);
		/* The peer runs once the writer has parked. It sends nothing. */
		test(machine_coroutine_create(drain_socket, &d) >= 0);
		test(mm_io_wait(t->io, 2000) == MM_COND_WAIT_OK);
		test(mm_io_write(t->io, "x", 1, NULL) == 1);
		char byte;
		test(read(t->peer, &byte, 1) == 1 && byte == 'x');
		traffic_advanced(t);
	}
}

static void receive_from_peer(void *arg)
{
	struct socket_traffic *t = arg;
	while (t->completed < TRAFFIC_ROUNDS) {
		test(write(t->peer, "r", 1) == 1);
		machine_msg_t *msg = mm_io_read_msg(t->io, 1, 2000);
		test(msg != NULL && *(char *)machine_msg_data(msg) == 'r');
		machine_msg_free(msg);
		traffic_advanced(t);
	}
}

static void directional_timeouts(void *arg)
{
	int *fd = arg;
	struct socket_traffic t = { .io = attach_reader(fd[0]), .peer = fd[1] };
	mm_cond_init(&t.started);
	int64_t writer = machine_coroutine_create(write_after_drain, &t);
	test(writer >= 0 && mm_cond_wait(&t.started, 2000) == MM_COND_WAIT_OK);
	test(mm_io_read_msg(t.io, 1, 50) == NULL &&
	     machine_errno() == ETIMEDOUT);
	test(t.completed > 0 && t.completed < TRAFFIC_ROUNDS);
	test(machine_join(writer) == 0);

	fill_socket(fd[0]);
	t.completed = 0;
	int64_t reader = machine_coroutine_create(receive_from_peer, &t);
	test(reader >= 0 && mm_cond_wait(&t.started, 2000) == MM_COND_WAIT_OK);
	test(write_byte(t.io, 50) == -1 && machine_errno() == ETIMEDOUT);
	test(t.completed > 0 && t.completed < TRAFFIC_ROUNDS);
	test(machine_join(reader) == 0);
	test(mm_io_close(t.io) == 0);
	mm_io_free(t.io);
}

static void close_parked_io(void *arg)
{
	mm_io_t *io = arg;
	machine_sleep(0);
	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	test(owner->outstanding == 2 && mm_list_empty(&owner->deferred));
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void writer_until_close(void *arg)
{
	test(machine_coroutine_create(close_parked_io, arg) >= 0);
	test(write_byte(arg, 2000) == -1 && machine_errno() == ECANCELED);
}

static void close_with_parked_waiters(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	fill_socket(fd[0]);
	test(machine_coroutine_create(writer_until_close, io) >= 0);
	test(mm_io_read_msg(io, 1, 2000) == NULL &&
	     machine_errno() == ECANCELED);
}

static void notify_duplex_writer(void *arg)
{
	int fd = *(int *)arg;
	test(write(fd, "r", 1) == 1);
}

static void detach_blocked_raw_writer(void *arg)
{
	int *fd = arg;
	mm_io_t *io = attach_reader(fd[0]);
	struct drain_socket d = { fd[1], fill_socket(fd[0]) };
	test(mm_io_write(io, "x", 1, NULL) == -1 && machine_errno() == EAGAIN);
	char byte;
	test(mm_io_read(io, &byte, 1) == -1 && machine_errno() == EAGAIN);
	test(machine_coroutine_create(notify_duplex_writer, &fd[1]) >= 0);
	/* A general wait can receive the incoming byte with POLLOUT still pending. */
	test(mm_io_wait(io, 2000) == MM_COND_WAIT_OK);
	test(mm_io_read(io, &byte, 1) == 1 && byte == 'r');

	mm_bio_uring_t *owner = mm_uring_poll_owner(mm_self->loop.poll);
	test(owner->outstanding == 1 && mm_list_empty(&owner->deferred));
	test(mm_io_detach(io) == -1 && machine_errno() == EBUSY);
	/* A new writer can park before the poll cancellation completes. */
	test(mm_io_write(io, "x", 1, NULL) == -1 && machine_errno() == EAGAIN);
	test(mm_io_wait(io, 2000) == MM_COND_WAIT_OK);
	uint64_t deadline = machine_time_ms() + 2000;
	do {
		machine_sleep(0);
		if (mm_io_detach(io) == 0) {
			break;
		}
		test(machine_errno() == EBUSY && machine_time_ms() < deadline);
	} while (1);
	test(owner->outstanding == 0 && mm_list_empty(&owner->deferred));
	/* Detach did not require the peer to drain the send buffer. */
	drain_socket(&d);
	test(mm_io_write(io, "y", 1, NULL) == 1);
	test(read(fd[1], &byte, 1) == 1 && byte == 'y');
	test(mm_io_close(io) == 0);
	mm_io_free(io);
}

static void run_machine(machine_coroutine_t entry)
{
	int fd[2];
	test(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd) == 0);
	int64_t id = mm_machine_create_uring("uring-loop", entry, fd);
	test(id >= 0);
	/* Bound teardown too. A stalled cancellation cannot rely on peer EOF. */
	alarm(10);
	test(machine_wait(id) == 0);
	alarm(0);
	test(close(fd[1]) == 0);
}

void machinarium_test_uring_loop(void)
{
	test(machinarium_init() == 0);
	run_machine(abandon_raw_write);
	run_machine(directional_timeouts);
	run_machine(close_with_parked_waiters);
	run_machine(detach_blocked_raw_writer);
	run_machine(read_after_timeout);
	run_machine(detach_before_step);
	run_machine(buffered_read_owner);
	run_machine(close_pending);
	run_machine(detach_after_timeout);
	run_machine(reclaim_after_stop);
	run_machine(read_deferred);
	machinarium_free();
}
