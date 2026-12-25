#define _GNU_SOURCE
#include <dlfcn.h>
#include <unistd.h>
/* Temporary: a slow disk, and time between the exit handlers and the end of the process. */
int fdatasync(int fd) { usleep(100000); return ((int (*)(int)) dlsym(RTLD_NEXT, "fdatasync"))(fd); }
int fsync(int fd) { usleep(100000); return ((int (*)(int)) dlsym(RTLD_NEXT, "fsync"))(fd); }
__attribute__((destructor)) static void slow(void) { usleep(1500000); }
