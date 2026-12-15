#ifndef RADOXV_EDGE_DEMO_TCP_WIN_POLL_H
#define RADOXV_EDGE_DEMO_TCP_WIN_POLL_H

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>

static inline int edge_demo_win_poll_sock(unsigned long long sock, int writable, int timeout_ms) {
	fd_set fds;
	FD_ZERO(&fds);
	FD_SET((SOCKET)sock, &fds);
	struct timeval tv;
	if (timeout_ms < 0) {
		timeout_ms = 0;
	}
	tv.tv_sec = timeout_ms / 1000;
	tv.tv_usec = (timeout_ms % 1000) * 1000;
	if (writable) {
		return select(0, NULL, &fds, NULL, &tv);
	}
	return select(0, &fds, NULL, NULL, &tv);
}
#endif

#endif
