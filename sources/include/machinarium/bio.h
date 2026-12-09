#pragma once

/*
 * machinarium.
 *
 * cooperative multitasking engine.
 */

#include <limits.h>
#include <stddef.h>
#include <sys/uio.h>

#include <machinarium/machinarium.h>
#include <machinarium/build.h>
#include <machinarium/io.h>

struct mm_bio_methods {
	const char *name;
	ssize_t (*read)(mm_bio_t *, void *, size_t);
	/*
	 * write/writev return the number of input bytes accepted by this
	 * layer. On a partial-progress error (rc <= 0) it may report the input
	 * bytes it already consumed via *processed; those bytes must
	 * not be resent on retry. errno is meaningful only when the
	 * call returns -1.
	 */
	ssize_t (*write)(mm_bio_t *, const void *, size_t, size_t *processed);
	ssize_t (*writev)(mm_bio_t *, const struct iovec *, int,
			  size_t *processed);
	/*
	 * Attempt to push the data a layer holds internally downstream
	 * without waiting, then propagate the flush to the lower
	 * layers. Returns 0 when the layer and everything below it is
	 * drained, -1 with EAGAIN on a stall. Layers with no internal
	 * buffering set this to NULL.
	 */
	int (*flush)(mm_bio_t *);
	int (*read_pending)(mm_bio_t *);
	int (*write_pending)(mm_bio_t *);
	int (*shutdown)(mm_bio_t *, uint32_t);
	int (*want)(mm_bio_t *);
	const char *(*error)(mm_bio_t *);
	void (*free)(mm_bio_t *);
};

extern const mm_bio_methods_t mm_bio_socket_methods;
extern const mm_bio_methods_t mm_bio_tls_methods;
extern const mm_bio_methods_t mm_bio_zpq_methods;
extern const mm_bio_methods_t mm_bio_buf_methods;

/* An attached transport may still have SQEs that name the current fd,
 * including after EOF has cleared io->connected. */
static inline int mm_bio_socket_transport_attached(const mm_io_t *io)
{
	return io->bio_slots[MM_BIO_SOCKET].methods != &mm_bio_socket_methods;
}

#ifdef HAVE_IO_URING
#include <machinarium/list.h>

struct io_uring;
struct io_uring_cqe;
typedef struct {
	struct io_uring *ring;
	mm_list_t deferred;
	mm_list_t sockets;
	unsigned outstanding; /* prepared SQEs whose CQEs still own references */
} mm_bio_uring_t;
/* BIO calls only enqueue requests. The owning loop prepares SQEs before
 * each submit and dispatches their completions, including after close. */
void mm_bio_uring_init(mm_bio_uring_t *, struct io_uring *);
void mm_bio_uring_prepare(mm_bio_uring_t *);
void mm_bio_uring_shutdown(mm_bio_uring_t *);
int mm_bio_socket_uring_attach(mm_io_t *, mm_bio_uring_t *);
int mm_bio_socket_uring_detach(mm_io_t *);
void mm_bio_socket_uring_close(mm_bio_t *);
int mm_bio_socket_uring_wait(mm_io_t *, uint32_t, int events);
int mm_bio_socket_uring_wait_writer(mm_io_t *, uint32_t, int events,
				    size_t accepted);
mm_bio_t *mm_bio_first_write_layer(const mm_io_t *);
void mm_bio_socket_uring_complete(const struct io_uring_cqe *);
#endif

/* attach the buf layer on top of the stack */
int mm_bio_buf_attach(mm_io_t *, size_t write_size, size_t read_size);

/* attach the zpq compression layer on top of the stack */
int mm_bio_zpq_attach(mm_io_t *, char algorithm);

void mm_bio_init(mm_bio_t *, const mm_bio_methods_t *, mm_io_t *, void *state);
void mm_bio_push(mm_bio_t **top, mm_bio_t *layer);
/* release the state of a single layer (methods->free) */
void mm_bio_free(mm_bio_t *);
void mm_bio_free_chain(mm_bio_t *);

static inline ssize_t mm_bio_read(mm_bio_t *bio, void *buf, size_t size)
{
	return bio->methods->read(bio, buf, size);
}

static inline int mm_bio_check_write(mm_bio_t *bio, size_t *processed)
{
#ifdef HAVE_IO_URING
	/* Applies to the same connection even after replacing its socket BIO. */
	if (mm_io_check_owner(bio->io) == 0) {
		if (mm_likely(!bio->io->uring_write_error &&
			      !bio->io->uring_writer_waiting)) {
			return 0;
		}
		mm_errno_set(bio->io->uring_write_error ?
				     bio->io->uring_write_error :
				     EBUSY);
	}
	if (processed) {
		*processed = 0;
	}
	return -1;
#else
	(void)bio;
	(void)processed;
	return 0;
#endif
}

static inline ssize_t mm_bio_write(mm_bio_t *bio, const void *buf, size_t size,
				   size_t *processed)
{
	if (mm_bio_check_write(bio, processed) == -1) {
		return -1;
	}
	return bio->methods->write(bio, buf, size, processed);
}

static inline ssize_t mm_bio_writev(mm_bio_t *bio, const struct iovec *iov,
				    int iovcnt, size_t *processed)
{
	if (mm_bio_check_write(bio, processed) == -1) {
		return -1;
	}
	return bio->methods->writev(bio, iov, iovcnt, processed);
}

static inline int mm_bio_read_pending(mm_bio_t *bio)
{
	return bio->methods->read_pending(bio);
}

static inline int mm_bio_write_pending(mm_bio_t *bio)
{
	return bio->methods->write_pending(bio);
}

static inline int mm_bio_total_write_pending(mm_bio_t *bio, size_t buffered)
{
	int lower = mm_bio_write_pending(bio->next);
	if (lower < 0) {
		return lower;
	}
	if (buffered > (size_t)(INT_MAX - lower)) {
		return INT_MAX;
	}
	return lower + (int)buffered;
}

static inline int mm_bio_shutdown(mm_bio_t *bio, uint32_t timeout)
{
	return bio->methods->shutdown(bio, timeout);
}

static inline int mm_bio_flush(mm_bio_t *bio)
{
	while (bio && bio->methods->flush == NULL) {
		bio = bio->next;
	}
	return bio ? bio->methods->flush(bio) : 0;
}

static inline int mm_bio_want(mm_bio_t *bio)
{
	return bio->methods->want(bio);
}

static inline const char *mm_bio_error(mm_bio_t *bio)
{
	return bio->methods->error(bio);
}
