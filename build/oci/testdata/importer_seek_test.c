#define _GNU_SOURCE
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

// Fault injection for the native integration tests, never shipped to nodes.
off_t lseek(int fd, off_t offset, int whence) {
    const char *mode = getenv("FSB_TEST_SEEK_DATA");
    if (mode && whence == SEEK_DATA) {
        if (!strcmp(mode, "unsupported") || !strcmp(mode, "notsup")) {
            errno = !strcmp(mode, "unsupported") ? EINVAL : ENOTSUP;
            return -1;
        }
        if (!strcmp(mode, "error")) {
            errno = EIO;
            return -1;
        }
        if (!strcmp(mode, "interrupted")) {
            static int interrupted;
            if (!interrupted++) {
                errno = EINTR;
                return -1;
            }
        }
    }
    return syscall(SYS_lseek, fd, offset, whence);
}
