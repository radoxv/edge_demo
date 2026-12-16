#ifndef RADOXV_EDGE_DEMO_TCP_WIN_POLL_H
#define RADOXV_EDGE_DEMO_TCP_WIN_POLL_H

#ifdef _WIN32
#include <stdint.h>
#include <stdlib.h>
#include <winsock2.h>
#include <ws2tcpip.h>

static volatile LONG edge_demo_wsa_state = 0;

static void edge_demo_win_sock_cleanup(void) {
	(void)WSACleanup();
}

static inline int edge_demo_win_sock_init(void) {
	for (;;) {
		LONG st = InterlockedCompareExchange(&edge_demo_wsa_state, 0, 0);
		if (st == 2) {
			return 0;
		}
		if (st == 3) {
			return -1;
		}
		if (st == 0 && InterlockedCompareExchange(&edge_demo_wsa_state, 1, 0) == 0) {
			WSADATA wsa;
			if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
				InterlockedExchange(&edge_demo_wsa_state, 3);
				return -1;
			}
			if (atexit(edge_demo_win_sock_cleanup) != 0) {
				(void)WSACleanup();
				InterlockedExchange(&edge_demo_wsa_state, 3);
				return -1;
			}
			InterlockedExchange(&edge_demo_wsa_state, 2);
			return 0;
		}
		Sleep(0);
	}
}

static inline int edge_demo_win_is_invalid_sock(uint64_t sock) {
	if (sock > (uint64_t)UINTPTR_MAX) {
		return 1;
	}
	return ((SOCKET)(uintptr_t)sock == INVALID_SOCKET) ? 1 : 0;
}

static inline int edge_demo_win_set_nonblocking(uint64_t sock) {
	if (edge_demo_win_is_invalid_sock(sock)) {
		return -1;
	}
	u_long mode = 1;
	return ioctlsocket((SOCKET)(uintptr_t)sock, (long)FIONBIO, &mode) == 0 ? 0 : -1;
}

static inline int edge_demo_win_would_block(void) {
	int e = WSAGetLastError();
	return (e == WSAEWOULDBLOCK || e == WSAEINTR) ? 1 : 0;
}

static inline int edge_demo_win_poll_sock(uint64_t sock, int writable, int timeout_ms) {
	if (edge_demo_win_is_invalid_sock(sock)) {
		return -1;
	}
	SOCKET s = (SOCKET)(uintptr_t)sock;
	fd_set fds;
	FD_ZERO(&fds);
	FD_SET(s, &fds);
	struct timeval tv;
	int clamped_ms = timeout_ms < 0 ? 0 : timeout_ms;
	tv.tv_sec = (long)(clamped_ms / 1000);
	tv.tv_usec = (long)((clamped_ms % 1000) * 1000);
	int rc = writable ? select(0, NULL, &fds, NULL, &tv) : select(0, &fds, NULL, NULL, &tv);
	return rc == SOCKET_ERROR ? -1 : rc;
}
#endif

#endif
